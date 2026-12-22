"""Read the QQ Zone friend feed into ETM's database and post it, oldest first, in one forum topic per poster."""

from __future__ import annotations

import asyncio
import datetime
import hashlib
import json
import logging
import os
import re
import threading
import time
import urllib.request
from base64 import b64encode
from collections import Counter
from contextlib import ExitStack
from dataclasses import dataclass
from functools import partial
from http.client import HTTPResponse
from io import BytesIO
from pathlib import Path
from tempfile import TemporaryFile
from typing import BinaryIO
from urllib.error import HTTPError

from efb_telegram_master.db import ChatAssoc, MsgLog, SlaveChatInfo, TopicAssoc, database
from efb_telegram_master.db_runtime import connection_scope
from ehforwarderbot import coordinator
from peewee import fn
from PIL import Image
from telegram import InputFile
from telegram.error import BadRequest, NetworkError, RetryAfter

from .models import QzoneAuthor, QzoneFetch, QzonePost, create_tables
from .render import Media, render, render_intro

log = logging.getLogger(__name__)

QQ_CHANNEL = "milkice.qq"
START_DELAY = 60  # let ETM and the QQ client finish starting
PAGE_DELAY = 10  # seconds between the pages of one pass; the feed is read with the user's own QQ login
SEND_INTERVAL = 4  # seconds between messages; Telegram allows about 20 a minute in one group
LATE = 3600  # seconds; a post sent later than this after it was posted starts with its time
IDLE_DELAY = 30
ERROR_DELAY = 60
FEED_TIMEOUT = 90
STOP_WAIT = 300  # seconds; EFB's stop waits at most this long for the call to Telegram under way
MAX_REFUSALS = 5  # refused or failed reads of one saved page in a row before it is given up
MAX_TRIES = 3  # tries that fail while Telegram answers other calls; then a post goes without its saved videos
MAX_DOWNLOAD = 50 * 1024 * 1024  # bytes; larger pictures or videos are not downloaded, as they are kept in memory
TOPIC_NAME_LIMIT = 128
EXTENSIONS = {"photo": "jpg", "video": "mp4"}
MIME_TYPES = {"photo": "image/", "video": "video/"}


class Stopped(Exception):
    """EFB is stopping, so no more calls to Telegram may start."""


class Unconfirmed(Exception):
    """QQ may no longer give the picture or video from the feed."""


def fetch(url: str) -> tuple[bytes, str]:
    """The file and its type. urllib rather than httpx, which logs every URL it fetches."""
    request = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
    with urllib.request.urlopen(request, timeout=60) as response:
        data = response.read(MAX_DOWNLOAD + 1)
        if response.status != 200 or response.length or not 0 < len(data) <= MAX_DOWNLOAD:
            raise ValueError("not a whole file")  # length: announced, but not read
        return data, response.headers.get_content_type()


def download(url: str) -> bytes | None:
    try:
        return fetch(url)[0]
    except Exception as error:  # noqa: BLE001 - a missing file becomes a note in the message
        log.info("QQ Zone media could not be downloaded (%s)", type(error).__name__)
        return None


def confirmed(item: Media) -> bytes:
    """The picture or video, if QQ still gives the one from the feed: the answer has its type, and a picture with a
    signed m.qpic.cn URL its exact size in the feed. The feed's sizes of other pictures are not exact."""
    signed = "//m.qpic.cn/" in item.url and "dis_t=" in item.url
    try:
        data, mime = fetch(item.url)
        size = Image.open(BytesIO(data)).size if signed and all(item.size) else item.size
    except Exception as error:
        raise Unconfirmed(f"{item.kind} not readable ({getattr(error, 'code', type(error).__name__)})") from error
    if not mime.startswith(MIME_TYPES[item.kind]):
        raise Unconfirmed(f"{item.kind} is now {mime}")
    if size != item.size:
        raise Unconfirmed(f"{item.kind} has another size now")
    return data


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


def history_end():
    """The time of the first post stored. The first read starts at the newest post, so the posts it stores (the feed's
    history) are no newer than this; later reads store the posts that came after."""
    return QzonePost.select(QzonePost.time).order_by(QzonePost.id).limit(1)


def topic_name(nickname: str | None, uin: int) -> str:
    name = (nickname or "").strip() or str(uin)
    return name if len(name) <= TOPIC_NAME_LIMIT else name[: TOPIC_NAME_LIMIT - 1] + "…"


class Mirror:
    def __init__(self, chat: int, poll_interval: int, bot_manager=None, qq=None, saved: Saved | None = None):
        self.chat, self.poll_interval = chat, poll_interval
        self.saved = saved
        self.copies = ExitStack()  # the open copies of saved files, closed after each send
        self._bot_manager, self._qq = bot_manager, qq
        self.stopped = threading.Event()
        self.sending = threading.Lock()  # held while a post is sent, until the result is saved
        self.last_send = 0.0
        self.refusals = 0
        self.tries = Counter()  # failed tries by post id, without those during an outage

    @property
    def bot_manager(self):
        return self._bot_manager or coordinator.master.bot_manager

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
                # Reposts of pictures-only posts were refused as empty before their quote had text: send them again
                QzonePost.update(error=None).where(QzonePost.error == "Rich_message_content_required").execute()
        except Exception:
            log.exception("QQ Zone mirror could not prepare its tables; staying idle")
            return
        threading.Thread(target=self.send_loop, name="qzone mirror send", daemon=True).start()
        self.fetch_loop()

    def stop(self) -> None:
        """Let no more calls to Telegram start, and wait until the one under way is answered and its result saved."""
        if not self.stopped.is_set():
            self.stopped.set()
            if not self.sending.acquire(timeout=STOP_WAIT):
                log.warning("QQ Zone mirror stops without Telegram's answer; the post under way may be sent again")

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
        while True:
            try:
                with self.sending:
                    delay = 0 if self.send_next() or self.date_next() else IDLE_DELAY
            except Stopped:
                return
            except RetryAfter as error:
                retry = error.retry_after
                delay = retry.total_seconds() if isinstance(retry, datetime.timedelta) else float(retry)
            except Exception:  # no connection, topic not created: try the same post again later
                log.warning("QQ Zone post could not be sent; trying again later", exc_info=True)
                delay = ERROR_DELAY
            if self.stopped.wait(delay):
                return

    def send_next(self) -> bool:
        """Send the oldest post not yet sent; False when there is none.

        Nothing is sent before the first full read of the feed ends, nor while a later read is under way: a read
        stores the newest page first, and the older posts of its later pages must go out before those of the first.
        """
        idle = QzoneFetch.select().where(QzoneFetch.id == 1, QzoneFetch.backfilled, QzoneFetch.cursor.is_null())
        with connection_scope(database):
            post = (  # one query, so that the read cannot store a page between the check and the pick
                QzonePost.select()
                .where(QzonePost.message_id.is_null(), QzonePost.error.is_null(), fn.EXISTS(idle))
                .order_by(QzonePost.time, QzonePost.id.desc())  # a page lists newest first
                .first()
            )
        if post is None:
            return False
        post.dated = time.time() - post.time > LATE
        row = json.loads(post.raw)
        try:
            thread = self.topic(post.uin, row["userinfo"]["user"].get("nickname"))
            build = partial(render, row, self.qq.qq_face_map(), post.dated)
            with self.copies:
                post.message_id = self.send_post(post, thread, build)
        except NetworkError as error:  # BadRequest, Telegram's refusal, is one of them
            if not isinstance(error, BadRequest) and not self.out_of_tries(post.id):
                raise
            log.warning("QQ Zone post %s cannot be sent, going on without it: %s", post.key, error)
            post.error = str(error)
        with connection_scope(database):
            post.save(only=[QzonePost.message_id, QzonePost.error, QzonePost.dated])
        del self.tries[post.id]  # so that the post has all its tries again if its row is reset
        return True

    def send_post(self, post: QzonePost, thread_id: int, build) -> int:
        """Send a post and return its message's id. After MAX_TRIES failed tries it goes without its saved videos, and
        after one more as text only."""
        tries = self.tries[post.id]
        if tries < MAX_TRIES:
            return self.send_rich(thread_id, build, post=post)
        media = frozenset(item.id for item in build()[1])
        if tries == MAX_TRIES:
            log.warning("QQ Zone post %s: trying without its saved videos after %d failed tries", post.id, tries)
            return self.send_rich(thread_id, partial(build, stills=media), post=post)
        log.warning("QQ Zone post %s is sent without media or custom emoji after %d failed tries", post.id, tries)
        return self._send(thread_id, build(dropped=media, plain=True)[0], [], {}, None)

    def out_of_tries(self, post_id: int) -> bool:
        """Count a try of the post that failed without a refusal; True after the one as text only. In an outage the
        call made here fails too: its error goes up, the try is not counted and the post waits. The call is one that a
        local Bot API server passes on to Telegram (it answers getMe, for example, by itself)."""
        self.pace()
        self.bot_manager._bot.send_chat_action(chat_id=self.chat, action="typing")
        self.tries[post_id] += 1
        return self.tries[post_id] > MAX_TRIES + 1

    def date_next(self) -> bool:
        """Edit the oldest message of a post from the feed's history sent by a version that did not start it with the
        post's time, so that it does; False when there is none. Called only when no post can be sent: none is left, or
        a read is under way and the posts wait for its end.

        The edit sends the whole message again. If a picture or video is not confirmed to be the same still, or if
        Telegram refuses the edit, the message stays as it is and ``error`` says why.
        """
        with connection_scope(database):
            post = (
                QzonePost.select()
                .where(QzonePost.message_id.is_null(False), QzonePost.dated.is_null(), QzonePost.time <= history_end())
                .order_by(QzonePost.message_id)
                .first()
            )
        if post is None:
            return False
        build = partial(render, json.loads(post.raw), self.qq.qq_face_map(), True)
        try:  # a timeout or network error goes up: the edit is tried again
            with self.copies:
                self.send_rich(None, build, edit=post.message_id, post=post, whole=True)
            post.dated = True
        except (BadRequest, Unconfirmed) as error:
            log.warning("QQ Zone post %s: its message was not edited to show its time: %s", post.key, error)
            post.dated, post.error = False, f"Not edited: {error}"
        with connection_scope(database):
            post.save(only=[QzonePost.dated, QzonePost.error])
        return True

    def topic(self, uin: int, nickname: str | None) -> int:
        """The poster's topic: created with a pinned first message on their first post. When they rename, the topic
        and that message take the new name. The name is their QQ number if Telegram refuses the nickname."""
        name = topic_name(nickname, uin)
        with connection_scope(database):
            author = QzoneAuthor.get_or_none(QzoneAuthor.uin == uin)
        if author is None:
            author = self.create_topic(uin, name)
        elif name not in (author.name, author.refused):
            self.rename(author, name)
        if author.intro_id is None:
            build = partial(render_intro, uin, author.name, self.chat_link(uin))
            author.intro_id = self.send_rich(author.thread_id, build)
            with connection_scope(database):
                author.save()
        if not author.pinned:  # a timeout or network error goes up: the post waits and the pin is tried again
            self.pace()
            try:
                self.bot_manager.pin_chat_message(
                    chat_id=self.chat, message_id=author.intro_id, disable_notification=True
                )
            except BadRequest as error:  # Telegram will not pin it: the posts go on without a pinned message
                log.warning("QQ Zone topic %s: its first message could not be pinned: %s", author.thread_id, error)
            author.pinned = True
            with connection_scope(database):
                author.save()
        return author.thread_id

    def create_topic(self, uin: int, name: str, refused: str | None = None) -> QzoneAuthor:
        """Create the poster's topic, named by their QQ number if Telegram refuses ``name``."""
        self.pace()
        try:
            topic = self.bot_manager.create_forum_topic(chat_id=self.chat, name=name)
        except BadRequest as error:
            if name == str(uin):
                raise
            log.warning("QQ Zone topic for %s could not have their nickname as its name: %s", uin, error)
            return self.create_topic(uin, str(uin), refused=name)
        with connection_scope(database):
            return QzoneAuthor.create(uin=uin, name=name, refused=refused, thread_id=topic.message_thread_id)

    def rename(self, author: QzoneAuthor, name: str, refused: str | None = None) -> None:
        """Rename the poster's topic, to their QQ number if Telegram refuses ``name``, and edit its first message to
        show the new name."""
        try:
            self.pace()
            self.bot_manager.edit_forum_topic(chat_id=self.chat, message_thread_id=author.thread_id, name=name)
        except BadRequest as error:  # a timeout or network error goes up: the post waits and the rename is tried again
            if "Topic_not_modified" not in str(error):
                log.warning("QQ Zone topic %s could not be renamed: %s", author.thread_id, error)
                if name != str(author.uin):
                    self.rename(author, str(author.uin), refused=name)
                return
        if author.intro_id is not None:  # a timeout or network error goes up: the post waits and this is tried again
            build = partial(render_intro, author.uin, name, self.chat_link(author.uin))
            try:
                self.send_rich(author.thread_id, build, edit=author.intro_id)
            except BadRequest as error:  # Telegram will not edit it, e.g. it was deleted: only the topic is renamed
                log.warning("QQ Zone topic %s: its first message could not be edited: %s", author.thread_id, error)
        with connection_scope(database):
            author.name, author.refused = name, refused
            author.save()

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

    def saved_files(self, post: QzonePost | None, media: list[Media]) -> dict[str, bytes | BinaryIO]:
        """Copies of the post's saved pictures and videos, by media id. A file is named ``<sha256 of the post's
        key>-<media id>``, with the ending .jpg for a picture of any type and .mp4 for a video, and lies in a folder
        named by the first two characters. If the server does not answer, the error goes up: the post waits, and as it
        is no error of Telegram's, no try is counted."""
        files = {}
        for item in media if self.saved and post else []:
            if item.kind == "video" and self.tries[post.id] >= MAX_TRIES:  # its upload may be what fails
                continue
            name = hashlib.sha256(post.key.encode()).hexdigest()
            if answer := self.saved.open(f"{name}-{item.id}.{EXTENSIONS[item.kind]}"):
                with answer:
                    if (answer.length or 0) <= self.max_upload:
                        files[item.id] = self.copy(answer)
        return files

    def copy(self, answer: HTTPResponse) -> BinaryIO:
        """A copy of the file in the server's answer. It has no name on the disk, so that nothing is left of it once it
        is closed or the process is killed."""
        file = self.copies.enter_context(TemporaryFile())  # noqa: SIM115 - closed with self.copies
        while data := answer.read(1024 * 1024):
            if self.stopped.is_set():
                raise Stopped
            file.write(data)
        if answer.length:  # announced, but not read
            raise ValueError("not a whole file")
        file.seek(0)
        return file

    def send_rich(
        self, thread_id: int | None, build, edit: int | None = None, post: QzonePost | None = None, whole: bool = False
    ) -> int:
        """Send ``build()`` as a rich message, or put it in place of the message ``edit``, and return its id.

        Saved pictures and videos of ``post`` are uploaded. Videos from among its pictures are downloaded if they are
        not saved, or else replaced by their still pictures. Telegram fetches the other media from their URLs. If it
        cannot, they are downloaded and uploaded, leaving out those that cannot be downloaded. If Telegram still
        refuses, it gets the URLs of the saved files too, and then the message goes without media or custom emoji.
        With ``whole``, nothing is left out, and Telegram gets no URLs but the files confirmed here: ``Unconfirmed`` or
        Telegram's refusal is raised instead.
        """
        name = f"post {post.id}" if post else f"first message of topic {thread_id}"
        html, media = build()
        files = self.saved_files(post, media)
        stills = set()
        for item in media:
            if item.still and item.id not in files:  # Telegram gets no link: for a dead one it refuses the message
                try:
                    files[item.id] = confirmed(item)
                except Unconfirmed as error:
                    log.warning("QQ Zone %s: a video is sent as its still picture: %s", name, error)
                    stills.add(item.id)
        if stills:
            build = partial(build, stills=frozenset(stills))
            html, media = build()
            files |= self.saved_files(post, [item for item in media if item.id in stills])
        if whole:
            files |= {item.id: confirmed(item) for item in media if item.id not in files}
        try:
            return self._send(thread_id, html, media, files, edit)
        except BadRequest as error:
            if edit and "not modified" in str(error):  # the same edit went through before, e.g. before a timeout
                return edit
            if whole:
                raise
            refused = error
        if len(files) < len(media):
            files |= {item.id: data for item in media if item.id not in files and (data := download(item.url))}
            dropped = frozenset(item.id for item in media if item.id not in files)
            if dropped:
                log.warning("QQ Zone %s is sent without %d of its %d media files", name, len(dropped), len(media))
            html, _ = build(dropped=dropped)
            try:
                return self._send(thread_id, html, [item for item in media if item.id in files], files, edit)
            except BadRequest as error:
                if edit and "not modified" in str(error):
                    return edit
                refused = error
        downloaded = {key: file for key, file in files.items() if isinstance(file, bytes)}
        if len(downloaded) < len(files):  # Telegram takes some files only by URL, e.g. a GIF of more than 10 MB
            try:
                return self._send(thread_id, html, [item for item in media if item.id in files], downloaded, edit)
            except BadRequest as error:
                refused = error
        if any(item.still for item in media):  # their files may be at fault, e.g. too large together
            log.warning("QQ Zone %s: its videos are sent as their still pictures after: %s", name, refused)
            return self.send_rich(thread_id, partial(build, stills=frozenset(item.id for item in media)), edit, post)
        plain, _ = build(dropped=frozenset(item.id for item in media), plain=True)
        if not media and plain == html:
            raise refused
        log.warning("QQ Zone %s is sent without media or custom emoji after: %s", name, refused)
        return self._send(thread_id, plain, [], {}, edit)

    def _send(
        self, thread_id: int | None, html: str, media: list[Media], files: dict[str, bytes | BinaryIO], edit: int | None
    ) -> int:
        """One sendRichMessage call, or editMessageText for ``edit``. ETM queues no such call, so the main bot makes
        it directly, paced here. Media with a file in ``files`` are uploaded, the others go as URLs."""
        size = sum(len(file) if isinstance(file, bytes) else os.fstat(file.fileno()).st_size for file in files.values())
        if size > self.max_upload:  # Telegram's answer would look like a network error
            raise BadRequest("Files too large to upload")
        rich: dict = {"html": html}
        uploads = {}
        if media:
            rich["media"] = []
            for item in media:
                source = item.url
                if file := files.get(item.id):  # uploaded as a part of the request named after the media
                    name = f"{item.id}.{EXTENSIONS[item.kind]}"
                    uploads[item.id] = InputFile(file, filename=name, read_file_handle=False)
                    source = f"attach://{item.id}"
                rich["media"].append({"id": item.id, "media": {"type": item.kind, "media": source}})
        where = {"message_id": edit} if edit else {"message_thread_id": thread_id}
        timeout = self.bot_manager.file_transfer_timeout(120, size)
        self.pace()
        message = self.bot_manager._bot.do_api_request(
            "editMessageText" if edit else "sendRichMessage",
            api_kwargs={"chat_id": self.chat, **where, "rich_message": rich, **uploads},
            read_timeout=timeout,
            write_timeout=timeout,
        )
        return message["message_id"]

    def pace(self) -> None:
        """Space this plugin's calls into the group SEND_INTERVAL apart, and let none start once EFB is stopping."""
        if self.stopped.wait(max(0.0, self.last_send + SEND_INTERVAL - time.monotonic())):
            raise Stopped
        self.last_send = time.monotonic()
