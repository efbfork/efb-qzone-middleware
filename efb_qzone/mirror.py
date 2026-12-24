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
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from dataclasses import dataclass, field, replace
from functools import cache, partial
from http.client import HTTPResponse
from io import BytesIO
from pathlib import Path
from tempfile import TemporaryFile
from typing import BinaryIO
from urllib.error import HTTPError

from efb_telegram_master.bot_manager import QueuedDbLogContext
from efb_telegram_master.db import ChatAssoc, MsgLog, SlaveChatInfo, TopicAssoc, database
from efb_telegram_master.db_runtime import connection_scope
from efb_telegram_master.delivery_states import HELD_STATES, classify
from efb_telegram_master.message import ETMMsg
from efb_telegram_master.outbound import (
    RICH_MEDIA_KEY,
    DeliveryUncertainError,
    InvalidQueuedPayloadError,
    MissingQueuedExternalMediaError,
    QueueRequest,
    SchedulerStoppedError,
)
from efb_telegram_master.queued_log import decode
from ehforwarderbot import MsgType, coordinator
from ehforwarderbot.chat import GroupChat
from peewee import fn
from PIL import Image
from telegram import InputFile, InputMedia, InputMediaAnimation, InputMediaDocument, InputMediaPhoto, InputMediaVideo
from telegram.error import BadRequest, Forbidden

from .models import QzoneAuthor, QzoneFetch, QzonePost, create_tables
from .render import Media, render, render_intro

log = logging.getLogger(__name__)

QQ_CHANNEL = "milkice.qq"
SOURCE = "qzone.mirror"  # with a QQ number, the chat that ETM's queue and message log have a poster's messages under
UNDER_WAY = 2  # messages in ETM's queue at once; ETM sends 4 such rows at once, and its own of this kind need room too
START_DELAY = 60  # let ETM and the QQ client finish starting
PAGE_DELAY = 10  # seconds between the pages of one pass; the feed is read with the user's own QQ login
AHEAD = 100  # a bot sends only posts from among this many oldest ones, so that the bots stay close in time
FETCHES = 4  # saved files of one post fetched at the same time
LATE = 3600  # seconds; a post sent later than this after it was posted starts with its time
IDLE_DELAY = 30
ERROR_DELAY = 60
TOPIC_GAP = 10  # seconds between making a topic and its first message; a bot that sends sooner may be refused for good
NEW_TOPIC = 600  # seconds; a topic is new for so long, and a post waits for so long until Telegram knows its new topic
FEED_TIMEOUT = 90
STOP_WAIT = 300  # seconds; EFB's stop waits at most this long for the messages in ETM's queue
CALL_TIMEOUT = 120  # seconds; ETM adds the time that an upload takes
MAX_REFUSALS = 5  # refused or failed reads of one saved page in a row before it is given up
MAX_DOWNLOAD = 50 * 1024 * 1024  # bytes; larger pictures or videos are not downloaded, as they are kept in memory
MAX_PHOTO = 10 * 1024 * 1024  # bytes; Telegram takes a larger picture only as a document
MIN_GIF = 10 * 1024  # bytes; Telegram refuses a message that shows a smaller GIF as an animation
MAX_GIFS = 10  # animations in one message; Telegram takes no more uploaded GIFs from a bot in 5 minutes
TOPIC_NAME_LIMIT = 128
EXTENSIONS = {"photo": "jpg", "video": "mp4"}
MIME_TYPES = {"photo": "image/", "video": "video/"}


class Stopped(Exception):
    """EFB is stopping, so no more messages go into ETM's queue."""


class Marked(Exception):
    """Another program wrote an ``error`` for the post while it waited, so it is not to be sent."""


class Held(Exception):
    """ETM holds a message in its queue, as Telegram may have it already; the argument is the number of the row."""

    def __str__(self) -> str:
        return f"ETM holds it in its queue as row {self.args[0]}"


class UnknownTopic(Exception):
    """Telegram does not know a new topic yet; the arguments are the topic's thread ID, the ID of the bot that was
    refused and that of the other bot that the poster got for this, None if there is none."""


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


def confirmed(item: Media) -> bytes:
    """The picture or video, if QQ still gives the one from the feed: the answer has its type, and a picture with a
    signed m.qpic.cn URL its exact size in the feed. The feed's sizes of other pictures are not exact."""
    signed = item.kind == "photo" and "//m.qpic.cn/" in item.url and "dis_t=" in item.url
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


@dataclass
class Draft:
    """A post, or the first message of a topic, that is to be sent, or edited if it has a ``message_id``."""

    bot: Bot
    uin: int
    thread_id: int | None
    build: partial  # gives its HTML and media
    post: QzonePost | None = None
    message_id: int | None = None
    sent_at: float | None = None  # if an earlier run of EFB sent it
    files: dict[str, InputMedia | None] = field(default_factory=dict)  # by media id; None if there is none to be had
    refused: list[tuple[Media, InputMedia]] = field(default_factory=list)  # what ETM left out, as Telegram refused it
    stills: frozenset[str] = frozenset()  # videos that show as their still picture
    plain: bool = False  # without custom emoji

    @property
    def key(self) -> str:
        """Its message ID in ETM's queue and message log."""
        return self.post.key if self.post else f"intro {self.thread_id}"

    @property
    def name(self) -> str:
        return f"post {self.post.id}" if self.post else f"first message of topic {self.thread_id}"

    def content(self) -> tuple[str, list[Media]]:
        dropped = frozenset(key for key, file in self.files.items() if file is None)
        documents = frozenset(key for key, file in self.files.items() if isinstance(file, InputMediaDocument))
        return self.build(dropped=dropped, plain=self.plain, stills=self.stills, documents=documents)


class Bot:
    """One of the bots that send, one post at a time each."""

    def __init__(self, bot_id: int, auxiliary=None):
        self.id = bot_id
        self.auxiliary = auxiliary  # ETM's record of an auxiliary bot; None for the main bot
        self.sending = threading.Lock()  # held while a post is sent, until the result is saved
        self.uin: int | None = None  # the poster of the post under way
        self.copies = ExitStack()  # the open copies of saved files, closed after each send

    def usable(self, chat: int) -> bool | None:
        """Whether the bot can send in the group; None while ETM is still asking Telegram."""
        if self.auxiliary is None:
            return True
        return not self.auxiliary.disabled and self.auxiliary.check_membership_tri(chat)


class Mirror:
    def __init__(self, chat: int, poll_interval: int, bot_manager=None, qq=None, saved: Saved | None = None):
        self.chat, self.poll_interval = chat, poll_interval
        self.saved = saved
        self.bot_manager, self._qq = bot_manager or coordinator.master.bot_manager, qq
        self.main = Bot(self.bot_manager.me.id)
        pool = self.bot_manager.bot_pool
        self.bots = [self.main, *(Bot(each.bot_id, each) for each in (pool.bots if pool else []))]
        self.choosing = threading.Lock()  # held while a bot picks its next post
        self.has_gifs = cache(self.has_gifs)  # asked at every pick until the poster has a topic, and with it a bot
        self.handing_over = threading.Lock()  # held while a message waits for room in ETM's queue
        self.videos = threading.RLock()  # held while a post with videos is copied and sent: /tmp may be in memory
        self.stopped = threading.Event()
        self.refusals = 0
        self.made: dict[int, float] = {}  # when the topic of a poster was made, if it was since the start
        # Posters whose new topic Telegram does not know: when it first said so, and when their posts are tried again
        self.unknown: dict[int, tuple[float, float]] = {}
        self.barred: defaultdict[int, set[int]] = defaultdict(set)  # the bots it said so to before they got into it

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
        for bot in self.bots:
            threading.Thread(target=self.send_loop, args=(bot,), name=f"qzone mirror {bot.id}", daemon=True).start()
        self.fetch_loop()

    def stop(self) -> None:
        """Put no more messages into ETM's queue, and wait until those in it are answered and their results saved."""
        if not self.stopped.is_set():
            self.stopped.set()
            end = time.monotonic() + STOP_WAIT
            for bot in self.bots:
                bot.sending.acquire(timeout=max(0.0, end - time.monotonic()))
            while (waiting := self.waiting()) and time.monotonic() < end:
                time.sleep(0.1)
            log.info("QQ Zone mirror stopped; %d of its messages wait in ETM's queue for the next start", waiting)

    def queued(self) -> list[tuple[int, str, str | None, bool]]:
        """The mirror's rows in ETM's queue: number, chat, the message's key (None for an edit), whether ETM holds it."""
        queue = self.bot_manager._outbound_queue
        with queue._lock:
            rows = queue.connection.execute(
                "SELECT id, slave_id, log_context, delivery_state, delivery_hold FROM outbound_queue "
                "WHERE slave_id LIKE ? ORDER BY id",
                (f"{SOURCE} %",),
            ).fetchall()
        return [
            (number, chat, decode(context)[0].uid if context else None, classify(state, hold) in HELD_STATES)
            for number, chat, context, state, hold in rows
        ]

    def waiting(self) -> int:
        """How many of the mirror's messages and edits ETM is still going to send."""
        return sum(not held for *_, held in self.queued())

    def sent_before(self, draft: Draft) -> bool:
        """Whether ETM has sent the message already, for example just before a kill; waits while it still has to. The
        queue is asked first, as ETM deletes a row only after it has recorded the message."""
        chat = f"{SOURCE} {draft.uin}"
        while rows := [row for row in self.queued() if row[1:3] == (chat, draft.key)]:
            if rows[0][3]:
                raise Held(rows[0][0])
            if self.stopped.wait(1):
                raise Stopped
        with connection_scope(database):
            sent = MsgLog.get_or_none(MsgLog.slave_origin_uid == chat, MsgLog.slave_message_id == draft.key)
        if sent:
            draft.message_id, draft.sent_at = int(sent.master_msg_id.split(".")[1]), sent.time.timestamp()
        return sent is not None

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

    def send_loop(self, bot: Bot) -> None:
        while True:
            try:
                with bot.sending:
                    delay = 0 if self.send_next(bot) or (bot is self.main and self.date_next()) else IDLE_DELAY
            except (Stopped, SchedulerStoppedError):
                return
            except Exception:  # e.g. the bot is gone, or a saved file is not to be had: try the same post again later
                log.warning("QQ Zone post could not be sent; trying again later", exc_info=True)
                delay = ERROR_DELAY
            finally:
                bot.uin = None
            if self.stopped.wait(delay):
                return

    def choose(self, bot: Bot) -> QzonePost | None:
        """The oldest post for this bot among the AHEAD oldest ones not yet sent; None when there is none.

        A poster keeps their bot. One without a bot gets the one whose posters have the fewest posts; for a poster with
        GIFs, the two bots that ETM tries first for its own messages are left out if there are at least two others.
        While a bot is gone, the main bot sends for its posters, or they get another one if Telegram does not know their
        topic for the main bot; while it is not known whether it is gone, their posts wait. Nobody picks a post of a
        poster who has one under way with another bot: their posts go out one by one, in order. The posts of a poster
        whose topic was made less than TOPIC_GAP seconds ago, or which Telegram does not know yet, are left out.

        Nothing is sent before the first full read of the feed ends, nor while a later read is under way: a read
        stores the newest page first, and the older posts of its later pages must go out before those of the first.
        """
        idle = QzoneFetch.select().where(QzoneFetch.id == 1, QzoneFetch.backfilled, QzoneFetch.cursor.is_null())
        with self.choosing, connection_scope(database):
            busy = {other.uin for other in self.bots if other is not bot}  # first: the query may see their posts unsent
            unknown = [uin for uin, (_, again) in list(self.unknown.items()) if again > time.monotonic()]
            unknown += [uin for uin, made in list(self.made.items()) if made + TOPIC_GAP > time.monotonic()]
            waiting = list(  # one query, so that the read cannot store a page between the check and the pick
                QzonePost.select(QzonePost.id, QzonePost.uin)
                .where(QzonePost.message_id.is_null(), QzonePost.error.is_null(), fn.EXISTS(idle))
                .where(QzonePost.uin.not_in(unknown))
                .order_by(QzonePost.time, QzonePost.id.desc())  # a page lists newest first
                .limit(AHEAD)
            )
            usable = {each.id: each.usable(self.chat) for each in self.bots}
            owners = dict(QzoneAuthor.select(QzoneAuthor.uin, QzoneAuthor.bot_id).tuples())
            for post in waiting:
                owner = owners.get(post.uin)
                if usable.get(owner, False) is False:  # disabled, not in the group, or no longer in ETM's configuration
                    new = owner is None or self.main.id in self.barred[post.uin]
                    owner = self.assign(post.uin, usable, owners) if new else self.main.id
                if owner == bot.id and usable[owner] and post.uin not in busy:
                    bot.uin = post.uin
                    return QzonePost.get_by_id(post.id)
        return None

    def assign(self, uin: int, usable: dict[int, bool | None], owners: dict[int, int | None]) -> int | None:
        """Give the poster a bot that Telegram has not refused in their new topic; None if there is none, or while it is
        not known which bots are gone."""
        if None in usable.values():
            return None
        free = [bot_id for bot_id in usable if usable[bot_id]]
        # ETM tries the main bot first, then the others in the order of their IDs as text
        others = sorted((bot_id for bot_id in free if bot_id != self.main.id), key=str)[1:]
        if len(others) >= 2 and self.has_gifs(uin):
            free = others
        free = [bot_id for bot_id in free if bot_id not in self.barred[uin]]
        if not free:
            return None
        owners[uin] = self.least_used(free, owners)
        QzoneAuthor.update(bot_id=owners[uin]).where(QzoneAuthor.uin == uin).execute()
        return owners[uin]

    @staticmethod
    def has_gifs(uin: int) -> bool:
        """Whether the feed marks a picture in one of the poster's stored posts as a GIF."""
        posts = QzonePost.select(QzonePost.raw).where(QzonePost.uin == uin).tuples()
        # '"type": 2' is in every post with a marked GIF; most posts do not have it and need not be read
        return any(item.gif for (raw,) in posts if '"type": 2' in raw for item in render(json.loads(raw), {})[1])

    @staticmethod
    def least_used(bot_ids: list[int], owners: dict[int, int | None]) -> int:
        """The bot whose posters have the fewest posts in the table."""
        posts = QzonePost.select(QzonePost.uin, fn.COUNT(QzonePost.id)).group_by(QzonePost.uin).tuples()
        load = Counter()
        for uin, count in posts:
            load[owners.get(uin)] += count
        return min(bot_ids, key=lambda bot_id: load[bot_id])

    def send_next(self, bot: Bot) -> bool:
        """Send the next post for this bot; False when there is none. The result is saved as soon as ETM has Telegram's
        answer, so that whatever happens to the edit after it, the post is not sent again."""
        post = self.choose(bot)
        if post is None:
            return False
        row, now = json.loads(post.raw), time.time()
        draft = None
        with bot.copies:
            try:
                thread = self.topic(post.uin, row["userinfo"]["user"].get("nickname"), bot)
                if thread is None:
                    return True
                build = partial(render, row, self.qq.qq_face_map(), now - post.time > LATE)
                draft = Draft(bot, post.uin, thread, build, post)
                self.send(draft)
                post.message_id, post.dated = draft.message_id, (draft.sent_at or now) - post.time > LATE
                self.unknown.pop(post.uin, None)
            except UnknownTopic as error:
                thread, refused, other = error.args
                if other:
                    text = "QQ Zone post %s goes to bot %s, as Telegram does not know its new topic %s for bot %s; "
                    log.warning(text + "next try in %d s", post.id, other, thread, refused, ERROR_DELAY)
                else:
                    text = "QQ Zone post %s waits, as Telegram does not know its new topic %s yet; next try in %d s"
                    log.warning(text, post.id, thread, ERROR_DELAY)
                return True
            except Marked:  # nothing is written, so that the mark stays
                return True
            except Held as error:
                log.warning("QQ Zone post %s: %s, going on without it", post.id, error)
                post.error = str(error)
            except BadRequest as error:
                log.warning("QQ Zone post %s cannot be sent, going on without it: %s", post.key, error)
                post.error = str(error)
            with connection_scope(database):
                post.save(only=[QzonePost.message_id, QzonePost.error, QzonePost.dated])
            if post.message_id:
                self.finish(draft)
        return True

    def date_next(self) -> bool:
        """Edit the oldest message of a post from the feed's history sent by a version that did not start it with the
        post's time, so that it does; False when there is none. That version sent with the main bot, so the main bot
        edits them, when there is no post for it to send: none is left, or a read is under way and the posts wait.

        The edit sends the whole message again. If a picture or video is not confirmed to be the same still, or if
        Telegram refuses the text, the message stays as it is and ``error`` says why.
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
        draft = Draft(self.main, post.uin, None, build, post, post.message_id)
        try:  # a timeout or network error goes up: the edit is tried again
            with self.main.copies:
                self.send(draft, whole=True)
                self.finish(draft)
            post.dated = True
        except (BadRequest, Unconfirmed, Held) as error:
            log.warning("QQ Zone post %s: its message was not edited to show its time: %s", post.key, error)
            post.dated, post.error = False, f"Not edited: {error}"
        with connection_scope(database):
            post.save(only=[QzonePost.dated, QzonePost.error])
        return True

    def topic(self, uin: int, nickname: str | None, bot: Bot) -> int | None:
        """The poster's topic with its pinned first message, for a post that ``bot`` sends. None if they had no topic:
        it is made now, and their posts wait TOPIC_GAP seconds. When they rename, the topic and that message take the
        new name. The name is their QQ number if Telegram refuses the nickname. All this is done by the main bot, which
        has the rights for it; but ``bot`` sends the first message if Telegram does not know the topic for the main bot.
        """
        name = topic_name(nickname, uin)
        with connection_scope(database):
            author = QzoneAuthor.get_or_none(QzoneAuthor.uin == uin)
        if author is None:
            self.create_topic(uin, name, bot)
            return None
        if name not in (author.name, author.refused):
            self.rename(author, name, bot)
        if author.intro_id is None:
            build = partial(render_intro, uin, author.name, self.chat_link(uin))
            sender = bot if self.main.id in self.barred[uin] else self.main
            draft = Draft(sender, uin, author.thread_id, build)
            try:
                self.send(draft)
            except Held as error:  # the posts go on; once ETM has recorded it, it is found and pinned
                log.warning("QQ Zone %s: %s", draft.name, error)
                return author.thread_id
            author.intro_id = draft.message_id
            with connection_scope(database):
                author.save()
            self.finish(draft)
            self.unknown.pop(uin, None)
        if not author.pinned:  # a timeout or network error goes up: the post waits and the pin is tried again
            try:
                self.bot_manager.pin_chat_message(
                    chat_id=self.chat, message_id=author.intro_id, disable_notification=True
                )
            except BadRequest as error:  # Telegram will not pin it: the posts go on without a pinned message
                self.wait_if_new(author.thread_id, error)
                text = "QQ Zone topic %s: its first message %s could not be pinned: %s"
                log.warning(text, author.thread_id, author.intro_id, error)
            author.pinned = True
            with connection_scope(database):
                author.save()
        return author.thread_id

    def create_topic(self, uin: int, name: str, bot: Bot, refused: str | None = None) -> QzoneAuthor:
        """Create the poster's topic, named by their QQ number if Telegram refuses ``name``. ETM's own method gives up
        after 5 minutes, but its row stays and would make a topic that nobody knows of: so this waits for the answer."""
        request = {"chat_id": self.chat, "name": name, "_send_mode": "blocking", "_required_sender_bot_id": "__main__"}
        try:
            topic = self.bot_manager._enqueue_requests([QueueRequest("create_forum_topic", (), request)])[1].result()
        except BadRequest as error:
            if name == str(uin):
                raise
            log.warning("QQ Zone topic for %s could not have their nickname as its name: %s", uin, error)
            return self.create_topic(uin, str(uin), bot, refused=name)
        self.made[uin] = time.monotonic()
        self.barred.pop(uin, None)
        with connection_scope(database):
            return QzoneAuthor.create(
                uin=uin, name=name, refused=refused, thread_id=topic.message_thread_id, bot_id=bot.id
            )

    def wait_if_new(self, thread_id: int | None, error: BadRequest, bot: Bot | None = None) -> None:
        """Raise ``UnknownTopic`` if Telegram refused a call because it does not know the topic, and the topic is new:
        still without its first message or a post, or made less than NEW_TOPIC seconds ago. Telegram may not know a
        topic yet some seconds after it made it, and a bot refused then may be refused for ever, while others are not.
        So if ``bot``, which sent the message, has nothing in the topic yet, the poster gets one not refused so far. It
        tries after ERROR_DELAY too: a bot that asks too soon may be refused like the first. Once no bot is left and
        NEW_TOPIC seconds are over since the first such refusal, the waiting ends, for all posts of the poster, until a
        message gets through."""
        if "thread not found" not in str(error):
            return
        with connection_scope(database):
            author = QzoneAuthor.get_or_none(QzoneAuthor.thread_id == thread_id)
            if author is None:
                return
            sent = QzonePost.select().where(QzonePost.uin == author.uin, QzonePost.message_id.is_null(False)).exists()
        now = time.monotonic()
        new = author.intro_id is None or not sent or now - self.made.get(author.uin, -NEW_TOPIC) < NEW_TOPIC
        if author.uin not in self.unknown and not new:
            return
        first = self.unknown.get(author.uin, (now, now))[0]
        barred, other = self.barred[author.uin], None
        # The main bot sent the first message, or the poster's bot if the main bot was refused
        inside = sent or author.intro_id is not None and (bot is self.main or self.main.id in barred)
        if bot and not inside:
            barred.add(bot.id)
            with self.choosing, connection_scope(database):
                usable = {each.id: each.usable(self.chat) for each in self.bots}
                owners = dict(QzoneAuthor.select(QzoneAuthor.uin, QzoneAuthor.bot_id).tuples())
                other = owners[author.uin]
                if other in barred or not usable.get(other):  # else only the main bot was refused, not the poster's
                    other = self.assign(author.uin, usable, owners)
        if other or now - first < NEW_TOPIC:
            self.unknown[author.uin] = first, now + ERROR_DELAY
            raise UnknownTopic(thread_id, (bot or self.main).id, other) from error

    def rename(self, author: QzoneAuthor, name: str, bot: Bot, refused: str | None = None) -> None:
        """Rename the poster's topic, to their QQ number if Telegram refuses ``name``, and edit its first message to
        show the new name. Only the bot that sent a message can edit it: the main bot, or else the poster's ``bot``."""
        try:
            self.bot_manager.edit_forum_topic(chat_id=self.chat, message_thread_id=author.thread_id, name=name)
        except BadRequest as error:  # a timeout or network error goes up: the post waits and the rename is tried again
            self.wait_if_new(author.thread_id, error)
            if "Topic_not_modified" not in str(error):
                log.warning("QQ Zone topic %s could not be renamed: %s", author.thread_id, error)
                if name != str(author.uin):
                    self.rename(author, str(author.uin), bot, refused=name)
                return
        if author.intro_id is not None:  # a timeout or network error goes up: the post waits and this is tried again
            build = partial(render_intro, author.uin, name, self.chat_link(author.uin))
            for sender in dict.fromkeys((self.main, bot)):
                try:
                    draft = Draft(sender, author.uin, author.thread_id, build, message_id=author.intro_id)
                    self.send(draft)
                    self.finish(draft)
                    break
                except (BadRequest, Held) as error:  # e.g. it was deleted: only the topic is renamed
                    answer = error
            else:
                log.warning("QQ Zone topic %s: its first message could not be edited: %s", author.thread_id, answer)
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

    def saved_files(self, bot: Bot, post: QzonePost | None, media: list[Media]) -> dict[str, bytes | BinaryIO]:
        """Copies of the post's saved pictures and videos, by media id. A file is named ``<sha256 of the post's
        key>-<media id>``, with the ending .jpg for a picture of any type and .mp4 for a video, and lies in a folder
        named by the first two characters. If the server does not answer, the error goes up and the post waits."""
        if not (self.saved and post):
            return {}
        if any(item.kind == "video" for item in media):
            bot.copies.enter_context(self.videos)  # released with the copies, once the post is sent
        name = hashlib.sha256(post.key.encode()).hexdigest()
        with ThreadPoolExecutor(FETCHES) as pool:
            copies = pool.map(lambda item: self.copy(bot, f"{name}-{item.id}.{EXTENSIONS[item.kind]}"), media)
            return {item.id: file for item, file in zip(media, copies) if file}

    def copy(self, bot: Bot, name: str) -> BinaryIO | None:
        """A copy of the saved file; None if there is none, or if it is too large to upload. It has no name on the disk,
        so that nothing is left of it once it is closed or the process is killed."""
        if (answer := self.saved.open(name)) is None:
            return None
        with answer:
            if (answer.length or 0) > self.max_upload:
                return None
            file = bot.copies.enter_context(TemporaryFile())  # noqa: SIM115 - closed with bot.copies
            while data := answer.read(1024 * 1024):
                if self.stopped.is_set():
                    raise Stopped("EFB is stopping")
                file.write(data)
            if answer.length:  # announced, but not read
                raise ValueError("not a whole file")
        file.seek(0)
        return file

    def collect(self, draft: Draft, whole: bool = False) -> None:
        """Get the draft's files: the saved ones, or else from their links. A file that cannot be had, or that is too
        large together with the others, is left out; for a video from among the pictures its still picture is taken.
        With ``whole``, a file from a link must be confirmed, and ``Unconfirmed`` is raised for one that is not."""
        room = self.max_upload
        while missing := [item for item in draft.content()[1] if item.id not in draft.files]:
            saved = self.saved_files(draft.bot, draft.post, missing)
            for item in missing:
                try:
                    file = saved.get(item.id) or (confirmed(item) if item.still or whole else download(item.url))
                    size = file_size(file) if file else 0
                    if size > room:
                        raise Unconfirmed(f"{item.kind} too large with the others")
                except Unconfirmed as error:
                    if item.still:
                        log.warning("QQ Zone %s: a video is sent as its still picture: %s", draft.name, error)
                        draft.stills |= {item.id}  # so that the next round gets the picture
                        continue
                    if whole:
                        raise
                    file, size = None, 0
                room -= size
                gifs = sum(isinstance(other, InputMediaAnimation) for other in draft.files.values())
                draft.files[item.id] = upload(item, file, moving=gifs < MAX_GIFS) if file else None

    def send(self, draft: Draft, whole: bool = False) -> None:
        """Send the draft as a rich message, unless ETM did so before, or put it in place of its message. All pictures
        and videos are uploaded, and ETM leaves out those that Telegram refuses. If Telegram refuses the message all the
        same, it goes without media or custom emoji. With ``whole``, the refusal is raised instead."""
        if not draft.message_id and self.sent_before(draft):
            return
        self.collect(draft, whole)
        try:
            self.hand_over(draft)
        except BadRequest as error:
            if whole or "to edit not found" in str(error) or "can't be edited" in str(error):  # in no other form either
                raise
            content = draft.content()
            draft.files, draft.plain = dict.fromkeys(draft.files), True
            if draft.content() == content:
                raise
            log.warning("QQ Zone %s is sent without media or custom emoji after: %s", draft.name, error)
            self.hand_over(draft)

    def finish(self, draft: Draft) -> None:
        """After the message is saved: if Telegram refused some of its files, edit it to show the still pictures of the
        videos and GIFs among them, and a note for the others. If that fails, the message stays as it is."""
        failure = ""
        if draft.refused:
            edit = replace(draft, files=dict(draft.files), refused=[])
            for item, file in draft.refused:
                if isinstance(file, InputMediaAnimation):
                    edit.files[item.id] = upload(item, file.media.input_file_content, moving=False)
                elif item.still:
                    del edit.files[item.id]
                    edit.stills |= {item.id}
            try:
                self.collect(edit)
                self.hand_over(edit)
                if stills := sum(edit.files[item.id] is not None for item, _ in draft.refused):
                    log.warning("QQ Zone %s: Telegram refused %d files, now each a still picture", draft.name, stills)
                draft = edit
            except SchedulerStoppedError:  # ETM makes the edit after the restart
                raise
            except Exception as error:  # noqa: BLE001 - the message is sent, whatever the reason
                failure = f"; it could not be edited: {error}"
        lost = sum(file is None for file in draft.files.values())
        if lost and not draft.plain:
            text = "QQ Zone %s is sent without %d of its %d media files%s"
            log.warning(text, draft.name, lost, len(draft.files), failure)

    def hand_over(self, draft: Draft) -> None:
        """Have ETM send the draft or edit its message once it has nothing else to send, and wait for Telegram's answer.
        ETM waits out Telegram's limits and tries again when there is no connection. If Telegram's answer was lost
        twice, it holds the row: ``Held``. The draft gets the message's ID and, for an edit, the files' IDs."""
        html, media = draft.content()
        bot, chat = draft.bot, GroupChat(module_id=SOURCE, uid=str(draft.uin), with_self=False)
        request = {
            "chat_id": self.chat,
            "text": html,
            RICH_MEDIA_KEY: [draft.files[item.id] for item in media],
            "read_timeout": CALL_TIMEOUT,
            "write_timeout": CALL_TIMEOUT,
            "_send_mode": "low",  # after all that others wait for
            "_slave_id": f"{SOURCE} {draft.uin}",
            "_required_sender_bot_id": str(bot.id) if bot.auxiliary else "__main__",
        }
        if edit := draft.message_id is not None:
            call, context = QueueRequest("edit_message_text", (), request | {"message_id": draft.message_id}), None
        else:
            call = QueueRequest("send_message", (), request | {"message_thread_id": draft.thread_id})
            to = self.bot_manager.channel
            message = ETMMsg(uid=draft.key, text="", chat=chat, author=chat, type=MsgType.Text, deliver_to=to)
            context = QueuedDbLogContext(message)  # so that ETM records it in its message log
        with self.handing_over:
            while True:
                if self.stopped.is_set() and not edit:
                    raise Stopped
                if self.waiting() < UNDER_WAY:  # also counts messages from before a restart
                    break
                time.sleep(0.2)
            with connection_scope(database):
                if draft.post and not edit and QzonePost.get_by_id(draft.post.id).error:
                    raise Marked
            number, answer = self.bot_manager._enqueue_requests([call], db_log_context=context)
        try:
            message = answer.result()
        except MissingQueuedExternalMediaError:  # dropped, not held
            raise
        except (DeliveryUncertainError, InvalidQueuedPayloadError) as error:
            raise Held(number) from error
        except BadRequest as error:
            if edit and "not modified" in str(error):  # the same edit went through before, e.g. before a timeout
                return
            self.wait_if_new(draft.thread_id, error, bot)
            raise
        except Forbidden:  # no longer in the group: ETM asks Telegram again 5 minutes after it was told so
            if bot.auxiliary:
                bot.auxiliary.update_membership(self.chat, False)
            raise
        for item, file_id in zip(media, message.api_kwargs[RICH_MEDIA_KEY]):
            file = draft.files[item.id]
            draft.files[item.id] = type(file)(file_id) if file_id else None
            if not file_id:
                draft.refused.append((item, file))
        draft.message_id = message.message_id
