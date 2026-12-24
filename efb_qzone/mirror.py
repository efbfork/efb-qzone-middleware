"""Read the QQ Zone friend feed into ETM's database and post it, oldest first, in one forum topic per poster."""

from __future__ import annotations

import asyncio
import datetime
import hashlib
import json
import logging
import os
import re
import shutil
import threading
import time
import urllib.request
from base64 import b64encode
from concurrent.futures import Future, ThreadPoolExecutor
from contextlib import ExitStack, suppress
from dataclasses import dataclass
from functools import partial
from http.client import HTTPResponse
from io import BytesIO
from pathlib import Path
from tempfile import TemporaryFile
from typing import BinaryIO
from urllib.error import HTTPError

from efb_telegram_master.bot_manager import QueuedDbLogContext
from efb_telegram_master.db import ChatAssoc, MsgLog, SlaveChatInfo, TopicAssoc, database
from efb_telegram_master.db_runtime import connection_scope
from efb_telegram_master.message import ETMMsg
from efb_telegram_master.outbound import RICH_MEDIA_KEY, DeliveryUncertainError, QueueRequest
from ehforwarderbot import MsgType, coordinator
from ehforwarderbot.chat import GroupChat
from peewee import fn
from PIL import Image
from telegram import InputFile, InputMedia, InputMediaAnimation, InputMediaDocument, InputMediaPhoto, InputMediaVideo
from telegram.error import BadRequest

from .models import QzoneAuthor, QzoneFetch, QzonePost, create_tables
from .render import Media, render, render_intro

log = logging.getLogger(__name__)

QQ_CHANNEL = "milkice.qq"
SOURCE = "qzone.mirror"  # with a QQ number, the chat that ETM records a poster's posts under
START_DELAY = 60  # let ETM and the QQ client finish starting
PAGE_DELAY = 10  # seconds between the pages of one pass; the feed is read with the user's own QQ login
FETCHES = 4  # saved files of one post fetched at the same time
LATE = 3600  # seconds; a post sent later than this after it was posted starts with its time
IDLE_DELAY = 30
ERROR_DELAY = 60
TOPIC_GAP = 10  # seconds between making a topic and its first message; a bot that sends sooner may be refused for good
FEED_TIMEOUT = 90
STOP_WAIT = 300  # seconds; EFB's stop waits at most this long for the post that is being handed over
CALL_TIMEOUT = 120  # seconds; ETM adds the time that an upload takes
MAX_REFUSALS = 5  # refused or failed reads of one saved page in a row before it is given up
MAX_DOWNLOAD = 50 * 1024 * 1024  # bytes; larger pictures or videos are not downloaded, as they are kept in memory
MAX_PHOTO = 10 * 1024 * 1024  # bytes; Telegram takes a larger picture only as a document
MIN_GIF = 10 * 1024  # bytes; Telegram refuses a message that shows a smaller GIF as an animation
MAX_GIFS = 10  # animations in one message; Telegram takes no more uploaded GIFs from a bot in 5 minutes
TOPIC_NAME_LIMIT = 128
EXTENSIONS = {"photo": "jpg", "video": "mp4"}


def download(item: Media) -> bytes | None:
    """The picture or video from its link, or None. urllib rather than httpx, which logs every URL it fetches."""
    try:
        request = urllib.request.Request(item.url, headers={"User-Agent": "Mozilla/5.0"})
        with urllib.request.urlopen(request, timeout=60) as response:
            data = response.read(MAX_DOWNLOAD + 1)
            if response.status != 200 or response.length or not 0 < len(data) <= MAX_DOWNLOAD:
                raise ValueError("not a whole file")  # length: announced, but not read
            if item.still and response.headers.get_content_maintype() != "video":
                raise ValueError("not a video")
            return data
    except Exception as error:  # noqa: BLE001 - a missing file becomes a note in the message
        log.info("QQ Zone media could not be downloaded (%s)", type(error).__name__)
        return None


def document_type(file: bytes | BinaryIO) -> str | None:
    """The type, e.g. "gif", of a picture that Telegram takes only as a document: one of more than 10 MB, of more than
    10000 pixels in width and height together, or more than 20 times as long as wide. None for any other file."""
    data = BytesIO(file) if isinstance(file, bytes) else file
    size = data.seek(0, os.SEEK_END)
    try:
        image = Image.open(data)  # reads only its start
    except Exception:  # noqa: BLE001 - not a picture: Telegram's answer to it decides
        return None
    finally:
        data.seek(0)
    short, long = sorted(image.size)
    return image.format.lower() if size > MAX_PHOTO or short + long > 10000 or long > 20 * short else None


def moves(file: bytes | BinaryIO) -> bool:
    """Whether the file is a GIF with more than one frame that Telegram takes as an animation."""
    data = BytesIO(file) if isinstance(file, bytes) else file
    size = data.seek(0, os.SEEK_END)
    try:
        image = Image.open(data)
        return size >= MIN_GIF and image.format == "GIF" and image.is_animated and not document_type(file)
    except Exception:  # noqa: BLE001 - not a picture: Telegram's answer to it decides
        return False
    finally:
        data.seek(0)


def file_size(file: bytes | BinaryIO) -> int:
    return len(file) if isinstance(file, bytes) else os.fstat(file.fileno()).st_size


def upload(item: Media, file: bytes | BinaryIO, moving: bool) -> InputMedia:
    """The file in the form in which Telegram takes it; with ``moving``, a GIF that moves is an animation."""
    animation = moving and item.kind == "photo" and moves(file)
    document = document_type(file) if item.kind == "photo" else None
    name = f"{item.id}.{'gif' if animation else document or EXTENSIONS[item.kind]}"
    content = InputFile(file, filename=name, read_file_handle=False)
    if item.kind == "video":  # Telegram shows a large one as a square if it is not told the shape
        width, height = item.size
        return InputMediaVideo(content, width=width or None, height=height or None, duration=item.duration or None)
    return (InputMediaAnimation if animation else InputMediaDocument if document else InputMediaPhoto)(content)


@dataclass(frozen=True)
class Saved:
    """The folder of saved pictures and videos on a WebDAV server, and the login for it."""

    url: str
    user: str = ""
    password_file: str = ""  # holds the password, or a line QQIMG_WEBDAV_PASSWORD=<password>

    def open(self, name: str) -> HTTPResponse | None:
        """The server's answer with the file, or None if it has the folder but no such file. If it does not answer, or
        answers with anything else, the error goes up."""
        try:
            return self.request("GET", f"{name[:2]}/{name}")
        except HTTPError as error:
            if error.code != 404:
                raise
        self.request("HEAD", "").close()  # a server whose disk is not mounted has no folder either: 404 again
        return None

    def request(self, method: str, path: str) -> HTTPResponse:
        request = urllib.request.Request(f"{self.url.rstrip('/')}/{path}", method=method)
        if self.user:
            password = Path(self.password_file).expanduser().read_text("utf-8").strip()
            if line := re.search(r"^QQIMG_WEBDAV_PASSWORD=(.*)$", password, re.MULTILINE):
                password = line[1].strip().strip("'\"")
            login = b64encode(f"{self.user}:{password}".encode()).decode()
            request.add_unredirected_header("Authorization", f"Basic {login}")
        return urllib.request.urlopen(request, timeout=30)


def topic_name(nickname: str | None, uin: int) -> str:
    name = (nickname or "").strip() or str(uin)
    return name if len(name) <= TOPIC_NAME_LIMIT else name[: TOPIC_NAME_LIMIT - 1] + "…"


class Mirror:
    def __init__(self, chat: int, poll_interval: int, bot_manager=None, qq=None, saved: Saved | None = None):
        self.chat, self.poll_interval = chat, poll_interval
        self.saved = saved
        self.bot_manager, self._qq = bot_manager or coordinator.master.bot_manager, qq
        self.main = self.bot_manager.me.id
        self.handing_over = threading.Lock()  # held from the choice of a post until it is marked
        self.stopped = threading.Event()
        self.refusals = 0

    @property
    def qq(self):
        return self._qq or coordinator.slaves[QQ_CHANNEL].QQClient

    @property
    def max_upload(self) -> int:
        """The bytes a message may upload: a local Bot API server takes 2000 MB, Telegram's own takes 50 MB."""
        return (2000 if self.bot_manager._local_mode else 50) * 1024 * 1024

    def run(self) -> None:
        if self.stopped.wait(START_DELAY):
            return
        try:
            with connection_scope(database):
                create_tables()
        except Exception:
            log.exception("QQ Zone mirror could not prepare its tables; staying idle")
            return
        threading.Thread(target=self.send_loop, name="qzone mirror posts", daemon=True).start()
        self.fetch_loop()

    def stop(self) -> None:
        """Hand nothing more over to ETM, after the post under way has been marked as handed over."""
        if not self.stopped.is_set():
            self.stopped.set()
            self.handing_over.acquire(timeout=STOP_WAIT)

    # Reading the feed

    def fetch_loop(self) -> None:
        while True:
            try:
                more = self.fetch_page()
            except Exception:  # the QQ client is offline or restarting: try again later
                log.warning("QQ Zone feed could not be read", exc_info=True)
                more = False
            if self.stopped.wait(PAGE_DELAY if more else self.poll_interval):
                return

    def feed(self, cursor: str) -> dict:
        """The QQ client's answer for one page. A read that fails in the client comes back as a failed answer, so
        that it counts like a refusal; a client that is not logged in does not try, and raises."""
        query = self.qq.coolq_api_query("get_qzone_feeds", attach_info=cursor)
        try:
            answer = asyncio.run_coroutine_threadsafe(query, self.qq.loop).result(FEED_TIMEOUT)
        except Exception as error:  # e.g. go-cqhttp's Failed on an HTTP error from QQ Zone
            log.debug("The QQ client failed to read a QQ Zone feed page", exc_info=True)
            return {"code": type(error).__name__, "message": str(error)}
        if answer is None:
            raise RuntimeError("the QQ client is not logged in")
        return answer

    def fetch_page(self) -> bool:
        """Read and store one page; True while the pass under way has more pages to read.

        The first pass reads back to the end of the feed. Every later pass starts at the newest post and ends at
        the page that reaches the newest post stored before it began. The cursor is saved with each page, so a
        restart goes on from the page it stopped at.
        """
        with connection_scope(database):
            state = QzoneFetch.get_by_id(1)
            if state.cursor is None:
                state.cursor = ""
                state.stop_at = QzonePost.select(fn.MAX(QzonePost.time)).scalar() if state.backfilled else None
        answer = self.feed(state.cursor)
        data = answer.get("data") if answer.get("code") == 0 else None
        if not isinstance(data, dict):
            self.refused(state, answer)
            return False
        self.refusals = 0
        rows, cursor = data.get("vFeeds") or [], data.get("attachinfo") or ""
        ended = None
        if not rows:
            ended = "no posts"
        elif not data.get("hasmore"):
            ended = "hasmore is off"
        elif not cursor:
            ended = "no cursor"
        elif state.stop_at is not None and min(row["comm"]["time"] for row in rows) <= state.stop_at:
            ended = "reached stored posts"
        with connection_scope(database), database.atomic():
            self.store(rows)
            if ended and not state.backfilled:
                self.log_backfill(ended)
                state.backfilled = True
            state.cursor, state.stop_at = (None, None) if ended else (cursor, state.stop_at)
            state.save()
        return ended is None

    def refused(self, state: QzoneFetch, answer: dict) -> None:
        """Give up a saved page refused or failed MAX_REFUSALS times in a row: the first pass ends there, a later pass
        reads again from the newest post down to the same stored post."""
        self.refusals += 1
        log.warning("QQ Zone feed page could not be read (%s: %s)", answer.get("code"), answer.get("message"))
        if not state.cursor or self.refusals < MAX_REFUSALS:
            return
        self.refusals = 0
        with connection_scope(database):
            if state.backfilled:
                log.info("A saved QQ Zone feed page keeps failing; reading again from the newest post")
                state.cursor = ""
            else:
                self.log_backfill(f"{MAX_REFUSALS} failed reads in a row")
                state.backfilled, state.cursor = True, None
            state.save()

    @staticmethod
    def store(rows: list[dict]) -> None:
        records = []
        for row in rows:
            key = row["comm"].get("ugckey") or row["comm"].get("feedskey")
            uin = ((row.get("userinfo") or {}).get("user") or {}).get("uin")
            if key and uin:
                raw = json.dumps(row, ensure_ascii=False)
                records.append({"key": key, "uin": uin, "time": row["comm"]["time"], "raw": raw})
        if records:
            QzonePost.insert_many(records).on_conflict_ignore().execute()

    @staticmethod
    def log_backfill(reason: str) -> None:
        oldest = QzonePost.select(fn.MIN(QzonePost.time)).scalar()
        log.info(
            "QQ Zone backfill finished (%s): %d posts stored, the oldest from %s",
            reason,
            QzonePost.select().count(),
            datetime.datetime.fromtimestamp(oldest, datetime.timezone.utc).isoformat() if oldest else "none",
        )

    # Posting

    def send_loop(self) -> None:
        delay = 0
        while not self.stopped.wait(delay):
            with self.handing_over:
                try:
                    delay = 0 if self.send_next() else IDLE_DELAY
                except Exception:  # e.g. the server of saved files does not answer: try the same post again later
                    log.warning("QQ Zone post could not be sent; trying again later", exc_info=True)
                    delay = ERROR_DELAY

    def send_next(self) -> bool:
        """Hand the oldest post over to ETM, which does all the rest; False if there is none, or if it has to wait.

        Nothing is sent before the first full read of the feed ends, nor while a later read is under way: a read
        stores the newest page first, and the older posts of its later pages must go out before those of the first.
        """
        idle = QzoneFetch.select().where(QzoneFetch.id == 1, QzoneFetch.backfilled, QzoneFetch.cursor.is_null())
        with connection_scope(database):
            post = (
                QzonePost.select()
                .where(QzonePost.message_id.is_null(), QzonePost.error.is_null(), fn.EXISTS(idle))
                .order_by(QzonePost.time, QzonePost.id.desc())  # a page lists newest first
                .first()
            )
        if post is None:
            return False
        faces, late = self.qq.qq_face_map(), time.time() - post.time > LATE
        try:
            row = json.loads(post.raw)
            build = partial(render, row, faces, late)
            build()
            name = topic_name(row["userinfo"]["user"].get("nickname"), post.uin)
        except Exception as error:  # noqa: BLE001 - it would fail each time, and the others would wait for ever
            return self.leave_out(post, repr(error))
        try:
            author = self.topic(post.uin, name)
        except BadRequest as error:
            return self.leave_out(post, str(error))
        bot_id = self.choose_bot(author)
        if bot_id is None:
            return False
        self.hand_over(author, bot_id, build, post, message_thread_id=author.thread_id)
        post.message_id, post.dated = 0, late
        with connection_scope(database):
            post.save(only=[QzonePost.message_id, QzonePost.dated])
        return True

    @staticmethod
    def leave_out(post: QzonePost, reason: str) -> bool:
        log.warning("QQ Zone post %s cannot be sent, going on without it: %s", post.id, reason)
        post.error = reason
        with connection_scope(database):
            post.save(only=[QzonePost.error])
        return True

    def choose_bot(self, author: QzoneAuthor) -> int | None:
        """The bot that sends for the poster. None: one is still to be chosen, once ETM knows which are in the group.

        A poster keeps their bot; whether it can send is for ETM to find out. One without a bot gets the one whose
        posters have the fewest posts; for a poster with GIFs, the two bots that ETM tries first for its own messages
        are left out if there are at least two others.
        """
        if author.bot_id is not None:
            return author.bot_id
        pool = self.bot_manager.bot_pool
        usable = {self.main: True} | {
            bot.bot_id: not bot.disabled and bot.check_membership_tri(self.chat) for bot in (pool.bots if pool else [])
        }
        if None in usable.values():
            return None
        free = [bot_id for bot_id in usable if usable[bot_id]]
        # ETM tries the main bot first, then the others in the order of their IDs as text
        others = sorted((bot_id for bot_id in free if bot_id != self.main), key=str)[1:]
        with connection_scope(database):
            if len(others) >= 2 and self.has_gifs(author.uin):
                free = others
            posts = QzonePost.select(QzoneAuthor.bot_id, fn.COUNT(QzonePost.id)).group_by(QzoneAuthor.bot_id)
            load = dict(posts.join(QzoneAuthor, on=QzonePost.uin == QzoneAuthor.uin).tuples())
            author.bot_id = min(free, key=lambda bot_id: load.get(bot_id, 0))
            author.save()
        return author.bot_id

    @staticmethod
    def has_gifs(uin: int) -> bool:
        """Whether the feed marks a picture in one of the poster's stored posts as a GIF."""
        posts = QzonePost.select(QzonePost.raw).where(QzonePost.uin == uin).tuples()
        # '"type": 2' is in every post with a marked GIF; most posts do not have it and need not be read
        for (raw,) in posts:
            with suppress(Exception):  # a post that cannot be rendered is left out when its turn comes
                if '"type": 2' in raw and any(item.gif for item in render(json.loads(raw), {})[1]):
                    return True
        return False

    def topic(self, uin: int, name: str) -> QzoneAuthor:
        """The poster with their topic and its pinned first message, made now if they are missing. When they rename, the
        topic and that message take the new name. The main bot does all this, as it has the rights for it."""
        with connection_scope(database):
            author = QzoneAuthor.get_or_none(QzoneAuthor.uin == uin)
        if author is None:
            author = self.create_topic(uin, name)
        elif name not in (author.name, author.refused):
            self.rename(author, name)
        if author.intro_id is None:
            try:
                sent = self.hand_over_intro(author, author.name, message_thread_id=author.thread_id).result()
                author.intro_id = sent.message_id
            except DeliveryUncertainError as error:  # it may be there: the posts go on, and it is not sent again
                log.warning("QQ Zone first message of topic %s: %s", author.thread_id, error)
                author.intro_id, author.pinned = 0, True
            with connection_scope(database):
                author.save()
        if not author.pinned:  # a timeout or network error goes up: the post waits and the pin is tried again
            try:
                self.bot_manager.pin_chat_message(
                    chat_id=self.chat, message_id=author.intro_id, disable_notification=True
                )
            except BadRequest as error:  # Telegram will not pin it: the posts go on without a pinned message
                text = "QQ Zone topic %s: its first message %s could not be pinned: %s"
                log.warning(text, author.thread_id, author.intro_id, error)
            author.pinned = True
            with connection_scope(database):
                author.save()
        return author

    def create_topic(self, uin: int, name: str, refused: str | None = None) -> QzoneAuthor:
        """Create the poster's topic, named by their QQ number if Telegram refuses ``name``. ETM's own method gives up
        after 5 minutes, but its row stays and would make a topic that nobody knows of: so this waits for the answer."""
        request = {"chat_id": self.chat, "name": name, "_send_mode": "blocking", "_required_sender_bot_id": "__main__"}
        try:
            topic = self.bot_manager._enqueue_requests([QueueRequest("create_forum_topic", (), request)])[1].result()
        except BadRequest as error:
            if name == str(uin):
                raise
            log.warning("QQ Zone topic for %s could not have their nickname as its name: %s", uin, error)
            return self.create_topic(uin, str(uin), refused=name)
        with connection_scope(database):
            author = QzoneAuthor.create(uin=uin, name=name, refused=refused, thread_id=topic.message_thread_id)
        time.sleep(TOPIC_GAP)
        return author

    def rename(self, author: QzoneAuthor, name: str, refused: str | None = None) -> None:
        """Rename the poster's topic, to their QQ number if Telegram refuses ``name``, and edit its first message."""
        try:
            self.bot_manager.edit_forum_topic(chat_id=self.chat, message_thread_id=author.thread_id, name=name)
        except BadRequest as error:  # a timeout or network error goes up: the post waits and the rename is tried again
            if "Topic_not_modified" not in str(error):
                log.warning("QQ Zone topic %s could not be renamed: %s", author.thread_id, error)
                if name != str(author.uin):
                    self.rename(author, str(author.uin), refused=name)
                return
        if author.intro_id:
            self.hand_over_intro(author, name, message_id=author.intro_id)
        author.name, author.refused = name, refused
        with connection_scope(database):
            author.save()

    def hand_over_intro(self, author: QzoneAuthor, name: str, **place: int) -> Future:
        return self.hand_over(
            author, self.main, partial(render_intro, author.uin, name, self.chat_link(author.uin)), **place
        )

    @staticmethod
    def chat_link(uin: int) -> tuple[str, str] | None:
        """A link to the bridged chat with this QQ friend and its name, the way ETM routes the chat."""
        slave = f"{QQ_CHANNEL} private_{uin}"
        with connection_scope(database):
            info = SlaveChatInfo.get_or_none(
                SlaveChatInfo.slave_channel_id == QQ_CHANNEL,
                SlaveChatInfo.slave_chat_uid == f"private_{uin}",
                SlaveChatInfo.slave_chat_group_id.is_null(),
            )
            linked = ChatAssoc.select().where(ChatAssoc.slave_uid == slave).order_by(ChatAssoc.id).first()
            chat = linked.master_uid.split(" ")[1] if linked else None
            topics = TopicAssoc.select().where(TopicAssoc.slave_uid == slave)
            topic = topics.where(TopicAssoc.topic_chat_id == chat) if chat else topics
            topic = topic.order_by(TopicAssoc.id.desc()).first()
            message = None
            if not topic and chat and chat.startswith("-100"):  # a linked group: t.me/c links need a message in it
                message = (
                    MsgLog.select()
                    .where(MsgLog.slave_origin_uid == slave, MsgLog.master_msg_id.startswith(f"{chat}."))
                    .order_by(MsgLog.time.desc(nulls="LAST"), MsgLog.master_msg_id.desc())
                    .first()
                )
        name = (info.slave_chat_alias or info.slave_chat_name) if info else "聊天"
        if topic and topic.topic_chat_id.startswith("-100"):
            return f"https://t.me/c/{topic.topic_chat_id[4:]}/{topic.message_thread_id}", name
        if message:  # their newest message there
            return f"https://t.me/c/{chat[4:]}/{message.master_msg_id.split('.', 1)[1]}", name
        return None

    def saved_files(self, copies: ExitStack, post: QzonePost | None, media: list[Media]) -> dict[str, BinaryIO]:
        """Copies of the post's saved pictures and videos, by media id. A file is named ``<sha256 of the post's
        key>-<media id>``, with the ending .jpg for a picture of any type and .mp4 for a video, and lies in a folder
        named by the first two characters. If the server does not answer, the error goes up and the post waits."""
        if not (self.saved and post):
            return {}
        name = hashlib.sha256(post.key.encode()).hexdigest()
        with ThreadPoolExecutor(FETCHES) as pool:
            files = pool.map(lambda item: self.copy(copies, f"{name}-{item.id}.{EXTENSIONS[item.kind]}"), media)
            return {item.id: file for item, file in zip(media, files) if file}

    def copy(self, copies: ExitStack, name: str) -> BinaryIO | None:
        """A copy of the saved file; None if there is none, or if it is too large to upload. It has no name on the disk,
        so that nothing is left of it once it is closed or the process is killed."""
        if (answer := self.saved.open(name)) is None:
            return None
        with answer:
            if (answer.length or 0) > self.max_upload:
                return None
            file = copies.enter_context(TemporaryFile())  # noqa: SIM115 - closed with the others
            shutil.copyfileobj(answer, file)
            if answer.length:  # announced, but not read
                raise ValueError("not a whole file")
        file.seek(0)
        return file

    def collect(
        self, name: str, build: partial, copies: ExitStack, post: QzonePost | None
    ) -> tuple[str, list[InputMedia]]:
        """The HTML and its files: the saved ones, or else from their links. A file that cannot be had, or that is too
        large together with the others, is left out; for a video from among the pictures its still picture is taken."""
        files: dict[str, InputMedia | None] = {}  # by media id; None if there is none to be had
        stills, room = frozenset(), self.max_upload
        while True:
            dropped = frozenset(key for key, file in files.items() if file is None)
            documents = frozenset(key for key, file in files.items() if isinstance(file, InputMediaDocument))
            html, media = build(dropped=dropped, stills=stills, documents=documents)
            missing = [item for item in media if item.id not in files]
            if not missing:
                break
            saved = self.saved_files(copies, post, missing)
            for item in missing:
                file = saved.get(item.id) or download(item)
                size = file_size(file) if file else 0
                if size > room:
                    file, size = None, 0
                if not file and item.still:
                    log.warning("QQ Zone %s: a video is sent as its still picture", name)
                    stills |= {item.id}  # so that the next round gets the picture
                    continue
                room -= size
                gifs = sum(isinstance(other, InputMediaAnimation) for other in files.values())
                files[item.id] = upload(item, file, moving=gifs < MAX_GIFS) if file else None
        if dropped:
            log.warning("QQ Zone %s is sent without %d of its %d media files", name, len(dropped), len(files))
        return html, [files[item.id] for item in media]

    def hand_over(
        self, author: QzoneAuthor, bot_id: int, build: partial, post: QzonePost | None = None, **place: int
    ) -> Future:
        """Put a post or the first message of a topic into ETM's queue, or an edit if ``place`` is a message. ETM sends
        the messages of a topic one after the other and holds one that Telegram refuses. The result is Telegram's
        answer; nobody waits for that to a post."""
        name = f"post {post.id}" if post else f"first message of topic {author.thread_id}"
        context = None
        if post:  # so that ETM records it in its message log
            chat, to = GroupChat(module_id=SOURCE, uid=str(author.uin), with_self=False), self.bot_manager.channel
            message = ETMMsg(uid=post.key, text="", chat=chat, author=chat, type=MsgType.Text, deliver_to=to)
            context = QueuedDbLogContext(message)
        with ExitStack() as copies:  # ETM makes its own copies of the files
            html, files = self.collect(name, build, copies, post)
            request = {
                "chat_id": self.chat,
                "text": html,
                RICH_MEDIA_KEY: files,  # also if there are none: only then does ETM hold a message that is refused
                "read_timeout": CALL_TIMEOUT,
                "write_timeout": CALL_TIMEOUT,
                "_send_mode": "eventual",
                "_slave_id": f"{SOURCE} {author.uin}",
                "_required_sender_bot_id": "__main__" if bot_id == self.main else str(bot_id),
            } | place
            call = QueueRequest("edit_message_text" if "message_id" in place else "send_message", (), request)
            return self.bot_manager._enqueue_requests([call], db_log_context=context)[1]
