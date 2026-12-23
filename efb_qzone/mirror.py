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
from dataclasses import dataclass, replace
from functools import cache, partial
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
from telegram.error import BadRequest, Forbidden, NetworkError, RetryAfter

from .models import QzoneAuthor, QzoneFetch, QzonePost, create_tables
from .render import Media, render, render_intro

log = logging.getLogger(__name__)

QQ_CHANNEL = "milkice.qq"
START_DELAY = 60  # let ETM and the QQ client finish starting
PAGE_DELAY = 10  # seconds between the pages of one pass; the feed is read with the user's own QQ login
SEND_INTERVAL = 4  # seconds between messages; Telegram allows about 20 a minute in one group
AHEAD = 100  # a bot sends only posts from among this many oldest ones, so that the bots stay close in time
FETCHES = 4  # saved files of one post fetched at the same time
LATE = 3600  # seconds; a post sent later than this after it was posted starts with its time
IDLE_DELAY = 30
ERROR_DELAY = 60
TOPIC_GAP = 10  # seconds between making a topic and its first message; a bot that sends sooner may be refused for good
NEW_TOPIC = 600  # seconds; a topic is new for so long, and a post waits for so long until Telegram knows its new topic
FEED_TIMEOUT = 90
STOP_WAIT = 300  # seconds; EFB's stop waits at most this long for the calls to Telegram under way
MAX_REFUSALS = 5  # refused or failed reads of one saved page in a row before it is given up
MAX_TRIES = 3  # failed tries while Telegram answers other calls; then a post goes without saved videos or moving GIFs
MAX_DOWNLOAD = 50 * 1024 * 1024  # bytes; larger pictures or videos are not downloaded, as they are kept in memory
MAX_PHOTO = 10 * 1024 * 1024  # bytes; Telegram takes a larger picture only as a document
MIN_GIF = 10 * 1024  # bytes; Telegram refuses a message that shows a smaller GIF as an animation
MAX_GIFS = 10  # animations in one message; Telegram takes no more uploaded GIFs from a bot in 5 minutes
GIF_WINDOW = 300  # seconds; these 5 minutes
GIF_SHARE = 3  # GIFs a bot sends in them, to leave some to ETM; a post with more goes when there were none before it
GIF_LIMIT = 5  # GIFs a bot has sent in them, for ETM or the plugin, from which on it sends no post with GIFs
TOPIC_NAME_LIMIT = 128
EXTENSIONS = {"photo": "jpg", "video": "mp4", "animation": "gif"}
MIME_TYPES = {"photo": "image/", "video": "video/"}


class Stopped(Exception):
    """EFB is stopping, so no more calls to Telegram may start."""


class NoRoom(Exception):
    """The bot has sent too many GIFs for the post to go out now; the argument says how many seconds it must wait."""


class UnknownTopic(Exception):
    """Telegram does not know a new topic yet; the arguments are the topic's thread ID and the ID of the other bot that
    the poster got for this, None if there is none."""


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


class Bot:
    """One of the bots that send, one post at a time each."""

    def __init__(self, bot_id: int, api, auxiliary=None):
        self.id, self.api = bot_id, api
        self.auxiliary = auxiliary  # ETM's record of an auxiliary bot; None for the main bot
        self.sending = threading.Lock()  # held while a post is sent, until the result is saved
        self.uin: int | None = None  # the poster of the post under way
        self.copies = ExitStack()  # the open copies of saved files, closed after each send
        self.pacing = threading.Lock()  # the other bots' threads call the main bot too, for topics
        self.last_send = 0.0
        self.gifs: list[float] = []  # when the calls with its latest GIFs ended, one entry for each GIF

    def usable(self, chat: int) -> bool | None:
        """Whether the bot can send in the group; None while ETM is still asking Telegram."""
        if self.auxiliary is None:
            return True
        return not self.auxiliary.disabled and self.auxiliary.check_membership_tri(chat)

    def gifs_for_etm(self) -> list[float]:
        """How many seconds ago the bot sent each of ETM's GIFs of the last 5 minutes, from ETM's message log. A merged
        message counts as one GIF if the first picture it shows is one."""
        now = datetime.datetime.now()  # local time without a zone, as in the log
        with connection_scope(database):
            rows = MsgLog.select(MsgLog.time).where(
                MsgLog.time > now - datetime.timedelta(seconds=GIF_WINDOW),
                MsgLog.media_type == "Animation",
                MsgLog.sender_bot_id == (str(self.id) if self.auxiliary else None),
            )
            return [(now - sent).total_seconds() for (sent,) in rows.tuples()]


class Mirror:
    def __init__(self, chat: int, poll_interval: int, bot_manager=None, qq=None, saved: Saved | None = None):
        self.chat, self.poll_interval = chat, poll_interval
        self.saved = saved
        self.bot_manager, self._qq = bot_manager or coordinator.master.bot_manager, qq
        self.main = Bot(self.bot_manager.me.id, self.bot_manager._bot)
        pool = self.bot_manager.bot_pool
        self.bots = [self.main, *(Bot(each.bot_id, each.bot, each) for each in (pool.bots if pool else []))]
        self.choosing = threading.Lock()  # held while a bot picks its next post
        self.has_gifs = cache(self.has_gifs)  # asked at every pick until the poster has a topic, and with it a bot
        self.videos = threading.RLock()  # held while a post with videos is copied and sent: /tmp may be in memory
        self.stopped = threading.Event()
        self.calling = threading.local()  # .bot_id: the bot that makes this thread's latest call to Telegram
        self.refusals = 0
        self.tries = Counter()  # failed tries by post id, without those during an outage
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
        """Let no more calls to Telegram start, and wait until those under way are answered and their results saved."""
        if not self.stopped.is_set():
            self.stopped.set()
            end = time.monotonic() + STOP_WAIT
            for bot in self.bots:
                if not bot.sending.acquire(timeout=max(0.0, end - time.monotonic())):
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

    def send_loop(self, bot: Bot) -> None:
        while True:
            try:
                with bot.sending:
                    delay = 0 if self.send_next(bot) or (bot is self.main and self.date_next()) else IDLE_DELAY
            except Stopped:
                return
            except NoRoom as error:
                delay = error.args[0]
            except RetryAfter as error:
                retry = error.retry_after
                delay = retry.total_seconds() if isinstance(retry, datetime.timedelta) else float(retry)
                name = self.calling.bot_id  # not always this bot: the main bot sends the first messages of topics
                log.warning("Telegram refused QQ Zone bot %s for sending too fast; next try in %d s", name, delay)
            except Exception:  # no connection, topic not created: try the same post again later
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
        """Send the next post for this bot; False when there is none."""
        post = self.choose(bot)
        if post is None:
            return False
        post.dated = time.time() - post.time > LATE
        row = json.loads(post.raw)
        try:
            thread = self.topic(post.uin, row["userinfo"]["user"].get("nickname"), bot)
            if thread is None:
                return True
            build = partial(render, row, self.qq.qq_face_map(), post.dated)
            with bot.copies:
                post.message_id = self.send_post(bot, post, thread, build)
            self.unknown.pop(post.uin, None)
        except UnknownTopic as error:
            thread, other = error.args
            if other:
                text = "QQ Zone post %s goes to bot %s, as Telegram does not know its new topic %s for bot %s; "
                log.warning(text + "next try in %d s", post.id, other, thread, self.calling.bot_id, ERROR_DELAY)
            else:
                text = "QQ Zone post %s waits, as Telegram does not know its new topic %s yet; next try in %d s"
                log.warning(text, post.id, thread, ERROR_DELAY)
            return True
        except NetworkError as error:  # BadRequest, Telegram's refusal, is one of them
            if not isinstance(error, BadRequest) and not self.out_of_tries(bot, post.id):
                raise
            log.warning("QQ Zone post %s cannot be sent, going on without it: %s", post.key, error)
            post.error = str(error)
        with connection_scope(database):
            post.save(only=[QzonePost.message_id, QzonePost.error, QzonePost.dated])
        del self.tries[post.id]  # so that the post has all its tries again if its row is reset
        return True

    def send_post(self, bot: Bot, post: QzonePost, thread_id: int, build) -> int:
        """Send a post and return its message's id. After MAX_TRIES failed tries it goes without its saved videos and
        with its GIFs as still pictures, and after one more as text only."""
        tries = self.tries[post.id]
        if tries < MAX_TRIES:
            return self.send_rich(bot, thread_id, build, post=post)
        media = frozenset(item.id for item in build()[1])
        if tries == MAX_TRIES:
            log.warning("QQ Zone post %s: trying without its saved videos after %d failed tries", post.id, tries)
            return self.send_rich(bot, thread_id, partial(build, stills=media), post=post, moving=False)
        log.warning("QQ Zone post %s is sent without media or custom emoji after %d failed tries", post.id, tries)
        return self._send(bot, thread_id, partial(build, dropped=media, plain=True), [], {}, None)

    def out_of_tries(self, bot: Bot, post_id: int) -> bool:
        """Count a try of the post that failed without a refusal; True after the one as text only. In an outage the
        call made here fails too: its error goes up, the try is not counted and the post waits. The call is one that a
        local Bot API server passes on to Telegram (it answers getMe, for example, by itself)."""
        self.pace(bot)
        bot.api.send_chat_action(chat_id=self.chat, action="typing")
        self.tries[post_id] += 1
        return self.tries[post_id] > MAX_TRIES + 1

    def date_next(self) -> bool:
        """Edit the oldest message of a post from the feed's history sent by a version that did not start it with the
        post's time, so that it does; False when there is none. That version sent with the main bot, so the main bot
        edits them, when there is no post for it to send: none is left, or a read is under way and the posts wait.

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
            with self.main.copies:
                self.send_rich(self.main, None, build, edit=post.message_id, post=post, whole=True)
            post.dated = True
        except (BadRequest, Unconfirmed) as error:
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
            author.intro_id = self.send_rich(sender, author.thread_id, build)
            with connection_scope(database):
                author.save()
            self.unknown.pop(uin, None)
        if not author.pinned:  # a timeout or network error goes up: the post waits and the pin is tried again
            self.pace(self.main)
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
        """Create the poster's topic, named by their QQ number if Telegram refuses ``name``."""
        self.pace(self.main)
        try:
            topic = self.bot_manager.create_forum_topic(chat_id=self.chat, name=name)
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
            raise UnknownTopic(thread_id, other) from error

    def rename(self, author: QzoneAuthor, name: str, bot: Bot, refused: str | None = None) -> None:
        """Rename the poster's topic, to their QQ number if Telegram refuses ``name``, and edit its first message to
        show the new name. Only the bot that sent a message can edit it: the main bot, or else the poster's ``bot``."""
        try:
            self.pace(self.main)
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
                    self.send_rich(sender, author.thread_id, build, edit=author.intro_id)
                    break
                except BadRequest as error:  # Telegram will not edit it, e.g. it was deleted: only the topic is renamed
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
        named by the first two characters. If the server does not answer, the error goes up: the post waits, and as it
        is no error of Telegram's, no try is counted."""
        if not (self.saved and post):
            return {}
        if self.tries[post.id] >= MAX_TRIES:  # the upload of a video may be what fails
            media = [item for item in media if item.kind != "video"]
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
                    raise Stopped
                file.write(data)
            if answer.length:  # announced, but not read
                raise ValueError("not a whole file")
        file.seek(0)
        return file

    def send_rich(
        self,
        bot: Bot,
        thread_id: int | None,
        build,
        edit: int | None = None,
        post: QzonePost | None = None,
        whole: bool = False,
        moving: bool = True,
    ) -> int:
        """Send ``build()`` as a rich message, or put it in place of the message ``edit``, and return its id.

        Saved pictures and videos of ``post`` are uploaded. Videos from among its pictures are downloaded if they are
        not saved, or else replaced by their still pictures. Telegram fetches the other media from their URLs. If it
        cannot, they are downloaded and uploaded, leaving out those that cannot be downloaded. If Telegram still
        refuses, it gets the URLs of the saved files too, and then the message goes without media or custom emoji.
        GIFs move only in the first of these calls, and only with ``moving``: Telegram counts the GIFs of a refused call
        too, so a second call with them could end in a wait, after which the message would start over, again and again.
        ``NoRoom`` is raised before it if the bot has sent too many GIFs shortly before.
        With ``whole``, nothing is left out, and Telegram gets no URLs but the files confirmed here: ``Unconfirmed`` or
        Telegram's refusal is raised instead.
        """
        name = f"post {post.id}" if post else f"first message of topic {thread_id}"
        html, media = build()
        files = self.saved_files(bot, post, media)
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
            files |= self.saved_files(bot, post, [item for item in media if item.id in stills])
        if whole:
            files |= {item.id: confirmed(item) for item in media if item.id not in files}
        gifs = [item for item in media if moving and item.id in files and moves(files[item.id])][:MAX_GIFS]
        first = [replace(item, kind="animation") if item in gifs else item for item in media]
        if gifs:
            now, others = time.monotonic(), max(0, GIF_SHARE - len(gifs))
            bot.gifs = [at for at in bot.gifs if at > now - GIF_WINDOW]
            if len(bot.gifs) > others:
                raise NoRoom(bot.gifs[-others - 1] + GIF_WINDOW - now)
            sent = sorted([*bot.gifs, *(now - ago for ago in bot.gifs_for_etm())])
            if len(sent) >= GIF_LIMIT:
                raise NoRoom(sent[-GIF_LIMIT] + GIF_WINDOW - now)
        try:
            return self._send(bot, thread_id, build, first, files, edit)
        except BadRequest as error:
            if edit and "not modified" in str(error):  # the same edit went through before, e.g. before a timeout
                return edit
            if whole or "to edit not found" in str(error) or "can't be edited" in str(error):  # in no other form either
                raise
            refused = error
        except (RetryAfter, UnknownTopic):  # refused before Telegram has taken these GIFs
            gifs = []
            raise
        finally:
            bot.gifs.extend([time.monotonic()] * len(gifs))
        shown = build
        if gifs or len(files) < len(media):
            files |= {item.id: data for item in media if item.id not in files and (data := download(item.url))}
            dropped = frozenset(item.id for item in media if item.id not in files)
            if dropped:
                log.warning("QQ Zone %s is sent without %d of its %d media files", name, len(dropped), len(media))
            shown = partial(build, dropped=dropped)
            try:
                return self._send(bot, thread_id, shown, [item for item in media if item.id in files], files, edit)
            except BadRequest as error:
                if edit and "not modified" in str(error):
                    return edit
                refused = error
        downloaded = {key: file for key, file in files.items() if isinstance(file, bytes)}
        if len(downloaded) < len(files):  # a saved file may be at fault
            try:
                return self._send(bot, thread_id, shown, [item for item in media if item.id in files], downloaded, edit)
            except BadRequest as error:
                refused = error
        if any(item.still for item in media):  # their files may be at fault, e.g. too large together
            log.warning("QQ Zone %s: its videos are sent as their still pictures after: %s", name, refused)
            stills = frozenset(item.id for item in media)
            return self.send_rich(bot, thread_id, partial(build, stills=stills), edit, post, moving=False)
        plain = partial(build, dropped=frozenset(item.id for item in media), plain=True)
        if not media and plain()[0] == html:
            raise refused
        log.warning("QQ Zone %s is sent without media or custom emoji after: %s", name, refused)
        return self._send(bot, thread_id, plain, [], {}, edit)

    def _send(
        self,
        bot: Bot,
        thread_id: int | None,
        build,
        media: list[Media],
        files: dict[str, bytes | BinaryIO],
        edit: int | None,
    ) -> int:
        """One sendRichMessage call, or editMessageText for ``edit``. ETM queues no such call, so the bot makes it
        directly, paced here. Media with a file in ``files`` are uploaded, the others go as URLs. Pictures uploaded as
        documents are shown as such in the HTML from ``build``."""
        size = sum(len(file) if isinstance(file, bytes) else os.fstat(file.fileno()).st_size for file in files.values())
        if size > self.max_upload:  # Telegram's answer would look like a network error
            raise BadRequest("Files too large to upload")
        pictures = [item.id for item in media if item.kind == "photo" and item.id in files]
        documents = {name: kind for name in pictures if (kind := document_type(files[name]))}
        html = build(documents=frozenset(documents))[0]
        for item in media:
            if item.kind == "animation":  # a picture in the HTML, but Telegram wants it named like a video
                html = html.replace(replace(item, kind="photo").tag(), item.tag())
        rich: dict = {"html": html}
        uploads = {}
        if media:
            rich["media"] = []
            for item in media:
                entry = {"type": item.kind, "media": item.url}
                if file := files.get(item.id):  # uploaded as a part of the request named after the media
                    entry["media"] = f"attach://{item.id}"
                    name = f"{item.id}.{documents.get(item.id) or EXTENSIONS[item.kind]}"
                    uploads[item.id] = InputFile(file, filename=name, read_file_handle=False)
                    if item.id in documents:
                        entry["type"] = "document"
                    elif item.kind == "video":  # Telegram shows a large one as a square if it is not told the shape
                        details = zip(("width", "height", "duration"), (*item.size, item.duration))
                        entry |= {key: value for key, value in details if value}
                rich["media"].append({"id": item.id, "media": entry})
        where = {"message_id": edit} if edit else {"message_thread_id": thread_id}
        timeout = self.bot_manager.file_transfer_timeout(120, size)
        self.pace(bot)
        try:
            message = bot.api.do_api_request(
                "editMessageText" if edit else "sendRichMessage",
                api_kwargs={"chat_id": self.chat, **where, "rich_message": rich, **uploads},
                read_timeout=timeout,
                write_timeout=timeout,
            )
        except BadRequest as error:
            self.wait_if_new(thread_id, error, bot)
            raise
        except Forbidden:  # no longer in the group: ETM asks Telegram again 5 minutes after it was told so
            if bot.auxiliary:
                bot.auxiliary.update_membership(self.chat, False)
            raise
        return message["message_id"]

    def pace(self, bot: Bot) -> None:
        """Space a bot's calls into the group SEND_INTERVAL apart, and let none start once EFB is stopping."""
        with bot.pacing:
            if self.stopped.wait(max(0.0, bot.last_send + SEND_INTERVAL - time.monotonic())):
                raise Stopped
            bot.last_send = time.monotonic()
            self.calling.bot_id = bot.id
