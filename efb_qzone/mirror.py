"""Read the QQ Zone friend feed into ETM's database and post it, oldest first, in one forum topic per poster."""

from __future__ import annotations

import asyncio
import contextlib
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
from contextlib import ExitStack
from dataclasses import dataclass
from functools import partial
from http.client import HTTPResponse
from io import BytesIO
from pathlib import Path
from tempfile import TemporaryFile
from typing import TYPE_CHECKING, Any, BinaryIO, Protocol, cast
from urllib.error import HTTPError

from efb_telegram_master.bot_manager import QueuedDbLogContext
from efb_telegram_master.db import ChatAssoc, MsgLog, SlaveChatInfo, TopicAssoc, database
from efb_telegram_master.db_runtime import connection_scope
from efb_telegram_master.message import ETMMsg
from efb_telegram_master.outbound import RICH_MEDIA_KEY, DeliveryUncertainError, QueueRequest
from efb_telegram_master.utils import smaller_photo
from ehforwarderbot import MsgType, coordinator
from ehforwarderbot.chat import GroupChat
from ehforwarderbot.types import ChatID, MessageID, ModuleID
from peewee import EXCLUDED, Database, fn
from PIL import Image, UnidentifiedImageError
from PIL.GifImagePlugin import GifImageFile
from telegram import InputFile, InputMedia, InputMediaAnimation, InputMediaDocument, InputMediaPhoto, InputMediaVideo
from telegram import Message as TelegramMessage
from telegram.error import BadRequest

from .models import QzoneAuthor, QzoneFetch, QzonePost, create_tables
from .render import STAND_INS, TOKEN_RE, Faces, Json, Media, face_html, render, render_intro

if TYPE_CHECKING:
    from efb_telegram_master import TelegramChannel
    from efb_telegram_master.bot_manager import TelegramBotManager

log = logging.getLogger(__name__)

QQ_CHANNEL = ModuleID("milkice.qq")
SOURCE = ModuleID("qzone.mirror")  # with a QQ number, the chat that ETM records a poster's posts under
EDIT = -1  # as qzone_post.message_id: the post is out, and its message is to be written anew
START_DELAY = 60  # let ETM and the QQ client finish starting
PAGE_DELAY = 10  # seconds between the pages of one pass; the feed is read with the user's own QQ login
FETCHES = 4  # saved files of one post fetched at the same time
CONNECTIONS = 8  # to the server of saved files at the same time, for one post
PART = 1024 * 1024  # bytes; a larger saved file is fetched in parts of this size, several at the same time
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
CUT = 490  # characters shown; the feed cuts the text of an original near 500 and does not say so
# What QQ (and one linked site) sends in place of a withdrawn picture or video, by size: its SHA-256. Such a file may have
# been saved as the post's own.
STANDINS = {
    1197: "2651a493411f1d731858a89153113aaecf111438c08d47a58889bd8646e85058",
    1547: "584d2926204e69a184c744c5e8065bb09a822066a343cbfeeb3cb1197dde6646",
    1643: "fcd327e0e09e0264b7313bbb01abdc998f3a33a388d9bfd2117496ee9220517f",
    1653: "472494d0d81f3ea4be16dad71a229d4fb75ca221ef184f01dea8d94ac8f99738",
    2038: "b8c726a1c176d8ec3fd372b3afdc47ca0e8ff24f9e1a7048d13493da8d57c11d",
    2687: "d04d77cd086dc04e3cbb38352fc2d304df8a627dc1cfb4911fe779584a79b188",
    5093: "1b8214ac4449461450d94a808d42e658d6aaac13581554e6776a8e2b83d75125",
    7728: "3277be5541e542c43752ac6538e910f2d35aaaf36b6dfb45be7e9428857d56ea",
    12750: "416af8f6f0d5cabf66ce57f53dffe341465076a536243366f61960310092f4cb",
    14286: "e06776cb9553c20dc18a9206bb1857a7127092207c9576486358a65e55a1daca",
    249574: "38a47127d27d20dde78c0d76e29a0fda63ae3c3298a1ff23cefeaf1d7430ffa6",
}

# What Chrome on an Android phone sends with every web request. The "Not)A;Brand" part and the order of the three names
# go with the version: Chromium computes them from it (GenerateBrandVersionList in user_agent_utils.cc).
BROWSER_HEADERS = {
    "User-Agent": "Mozilla/5.0 (Linux; Android 10; K) AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/160.0.0.0 Mobile Safari/537.36",
    "Accept-Language": "zh-CN,zh;q=0.9",
    "sec-ch-ua": '"Chromium";v="160", "Google Chrome";v="160", "Not)A;Brand";v="99"',
    "sec-ch-ua-mobile": "?1",
    "sec-ch-ua-platform": '"Android"',
}


# ETM's database is a peewee proxy, which forwards every call to the Database that ETM opens.
DB = cast(Database, database)

Build = partial[tuple[str, list[Media]]]  # render or render_intro with a post's or a topic's values


class QQClient(Protocol):
    """What the mirror uses of the QQ plugin's client."""

    loop: asyncio.AbstractEventLoop

    def qq_face_map(self) -> Faces: ...

    async def coolq_api_query(self, func_name: str, /, **params: str) -> Any: ...  # the action's JSON answer


class QQChannel(Protocol):
    QQClient: QQClient


def open_link(url: str, timeout: int) -> HTTPResponse:
    """The answer to a request with BROWSER_HEADERS. Like the browser, it sends the sec-ch-ua ones only over https."""
    https = url.startswith("https:")
    headers = {name: value for name, value in BROWSER_HEADERS.items() if https or not name.startswith("sec-")}
    return urllib.request.urlopen(urllib.request.Request(url, headers=headers), timeout=timeout)


def download(item: Media) -> bytes | None:
    """The picture or video from its link, or None. urllib rather than httpx, which logs every URL it fetches."""
    try:
        with open_link(item.url, timeout=60) as response:
            data = response.read(MAX_DOWNLOAD + 1)
            if response.status != 200 or response.length or not 0 < len(data) <= MAX_DOWNLOAD:
                raise ValueError("not a whole file")  # length: announced, but not read
            if item.kind == "video" and data[4:8] != b"ftyp":  # the type that QQ announces can be wrong
                raise ValueError("not a video")
            if response.headers["retcode"] or hashlib.sha256(data).hexdigest() == STANDINS.get(len(data)):
                raise ValueError("what stands for a withdrawn file")
            return data
    except Exception as error:  # noqa: BLE001 - a missing file becomes a note in the message
        log.info("QQ Zone media could not be downloaded (%s)", type(error).__name__)
        return None


def standin(answer: HTTPResponse) -> bool:
    """Whether the file that the answer is, or is a part of, is one of STANDINS."""
    known = STANDINS.get(file_of(answer)[0])
    return bool(known) and hashlib.sha256(answer.read()).hexdigest() == known


def live(item: Media) -> bool:
    """Whether the link still gives the picture or video. QQ marks most of what it sends in place of one as "retcode"."""
    try:
        with open_link(item.url, timeout=10) as answer:
            return not (answer.headers["retcode"] or standin(answer))
    except Exception:  # noqa: BLE001 - whatever is wrong with it, it does not give the file
        return False


def copy_link(item: Media, file: BinaryIO) -> bool:
    """Write the picture or video from its link into ``file``, whatever its size. False if QQ's answer is that there is
    none to be had: it refuses the request, sends what stands for a withdrawn one, or sends another kind of file. Any
    other failure goes up: the link may work later."""
    try:
        with open_link(item.url, timeout=60) as response:
            if response.headers["retcode"]:
                return False
            shutil.copyfileobj(response, file)
            if response.length:  # announced, but not read
                raise ValueError("not a whole file")
    except HTTPError as error:
        error.close()
        if error.code >= 500 or error.code == 429:
            raise
        return False
    size = file.tell()
    file.seek(0)
    if size in STANDINS and hashlib.sha256(file.read()).hexdigest() == STANDINS[size]:
        return False
    file.seek(0)
    if item.kind == "video":
        return file.read(12)[4:8] == b"ftyp"
    try:
        Image.open(file)  # reads only its start
    except UnidentifiedImageError:
        return False
    except Image.DecompressionBombError:  # more pixels than Pillow opens: a picture all the same
        pass
    return True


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
    return cast(str, image.format).lower() if size > MAX_PHOTO or short + long > 10000 or long > 20 * short else None


def moves(file: bytes | BinaryIO) -> bool:
    """Whether the file is a GIF with more than one frame that Telegram takes as an animation."""
    data = BytesIO(file) if isinstance(file, bytes) else file
    size = data.seek(0, os.SEEK_END)
    try:
        image = Image.open(data)
        return size >= MIN_GIF and isinstance(image, GifImageFile) and image.is_animated and not document_type(file)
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

    @property
    def folder(self) -> str:
        """The start of every saved file's address."""
        return f"{self.url.rstrip('/')}/"

    def address(self, name: str) -> str | None:
        """The address of the saved file, without the login; None if there is no such file or it is a stand-in."""
        if (answer := self.open(name, 0)) is None:
            return None
        with answer:
            return None if standin(answer) else f"{self.folder}{name[:2]}/{name}"

    def open(self, name: str, start: int | None = None) -> HTTPResponse | None:
        """The server's answer with the file, or None if it has the folder but no such file. If it does not answer, or
        answers with anything else, the error goes up. With ``start``, it is asked for only the PART bytes from there
        on, but may still answer with the whole file."""
        try:
            return self.request("GET", f"{name[:2]}/{name}", start)
        except HTTPError as error:
            error.close()
            if error.code == 416 and start == 0:  # some servers say so of an empty file
                return self.open(name)
            if error.code != 404:
                raise
        self.request("HEAD", "").close()  # a server whose disk is not mounted has no folder either: 404 again
        return None

    def keep(self, name: str, item: Media) -> bool:
        """Put the picture or video from its link on the server as ``name``, unless it is there. False if it is not there
        and QQ's answer is that there is none to be had; any other failure goes up."""
        path = f"{name[:2]}/{name}"
        there = self.size(path)  # asked first, so that QQ is not while the server does not answer
        with TemporaryFile() as file:
            if not copy_link(item, file):
                return there > 0
            size = file.seek(0, os.SEEK_END)
            if there < size:  # it is missing, or an upload that was cut off has left a part of it
                with contextlib.suppress(HTTPError):  # the folder is there; if it cannot be made, the upload fails
                    self.request("MKCOL", f"{name[:2]}/").close()
                file.seek(0)
                self.request("PUT", path, data=file).close()
                if self.size(path) != size:
                    raise OSError("the server does not have the whole file")
        return True

    def size(self, path: str) -> int:
        """The bytes of the file on the server; 0 if it has the folder but no such file."""
        try:
            with self.request("HEAD", path) as answer:
                return int(answer.headers["Content-Length"])
        except HTTPError as error:
            error.close()
            if error.code != 404:
                raise
        self.request("HEAD", "").close()  # as in open(): without its disk the server has no folder either
        return 0

    def request(self, method: str, path: str, start: int | None = None, data: BinaryIO | None = None) -> HTTPResponse:
        request = urllib.request.Request(f"{self.folder}{path}", data, method=method)
        if data is not None:  # else urllib sends it in chunks
            request.add_header("Content-Length", str(os.fstat(data.fileno()).st_size))
        if start is not None:
            request.add_header("Range", f"bytes={start}-{start + PART - 1}")
        for header, value in self.login().items():
            request.add_unredirected_header(header, value)
        # the answer to an upload comes only when the server has written the file
        return urllib.request.urlopen(request, timeout=30 if data is None else CALL_TIMEOUT)

    def login(self) -> dict[str, str]:
        """The request header with the login; none if the server asks for none."""
        if not self.user:
            return {}
        password = Path(self.password_file).expanduser().read_text("utf-8").strip()
        if line := re.search(r"^QQIMG_WEBDAV_PASSWORD=(.*)$", password, re.MULTILINE):
            password = line[1].strip().strip("'\"")
        return {"Authorization": f"Basic {b64encode(f'{self.user}:{password}'.encode()).decode()}"}


class NotThePart(Exception):
    """The server of saved files has not answered with the part of the file that it was asked for."""


def file_of(answer: HTTPResponse) -> tuple[int, str | None, str | None]:
    """The size, tag and time of the file that the answer is, or is a part of."""
    size = re.search(r"/(\d+)$", answer.headers.get("Content-Range", ""))
    return int(size[1]) if size else answer.length or 0, answer.headers.get("ETag"), answer.headers.get("Last-Modified")


def check_part(answer: HTTPResponse, start: int, size: int) -> None:
    """Raise NotThePart if the answer is not the part from ``start`` on of a file of this size."""
    end = min(start + PART, size)
    given = answer.status, answer.headers.get("Content-Range"), answer.length
    if given != (206, f"bytes {start}-{end - 1}/{size}", end - start):
        raise NotThePart


def whole(post: Json) -> bool:
    """Whether nothing is missing in the post, given in the shape of its public page. The feed may cut a long text, give
    only 9 of more pictures, show the original's video as a still picture without a size, and leave out the original, its
    author or its content."""
    original, comm = post.get("cell_original") or {}, post["cell_comm"]
    if not original and comm.get("orglikekey") != comm.get("curlikekey"):  # they differ in a repost
        return False
    for part in filter(None, (post, original)):
        summary, pic, video = (part.get(name) or {} for name in ("cell_summary", "cell_pic", "cell_video"))
        text, pictures = summary.get("summary") or "", pic.get("picdata") or []
        if summary.get("hasmore") or text.strip() in STAND_INS or len(pictures) < (pic.get("uploadnum") or 0):
            return False
        if video and not video.get("videourl"):
            return False
        for picture in pictures:
            full = (picture.get("photourl") or {}).get("1") or {}
            still = part is original and not full.get("width")
            if not (picture.get("videodata") or {}).get("videourl") and (still or not full.get("url")):
                return False
        if part is original:
            shown = TOKEN_RE.sub(lambda t: face_html(t["code"], {}) if t["code"] else f"@{t['nick']}", text)
            if len(shown) >= CUT or not (text or pictures or video) or not original.get("cell_userinfo"):
                return False
    return True


def topic_name(nickname: str | None, uin: int) -> str:
    name = (nickname or "").strip() or str(uin)
    return name if len(name) <= TOPIC_NAME_LIMIT else name[: TOPIC_NAME_LIMIT - 1] + "…"


class Mirror:
    def __init__(
        self,
        chat: int,
        poll_interval: int,
        bot_manager: TelegramBotManager | None = None,
        qq: QQClient | None = None,
        saved: Saved | None = None,
        upload: Saved | None = None,  # where the files of new posts are saved: the folder of ``saved``, for writing
    ) -> None:
        self.chat, self.poll_interval = chat, poll_interval
        self.saved, self.upload = saved, upload
        self.bot_manager = bot_manager or cast("TelegramChannel", coordinator.master).bot_manager
        self._qq = qq
        self.handing_over = threading.Lock()  # held from the choice of a post until it is marked
        self.stopped = threading.Event()
        self.refusals = 0

    @property
    def qq(self) -> QQClient:
        return self._qq or cast(QQChannel, coordinator.slaves[QQ_CHANNEL]).QQClient

    @property
    def max_upload(self) -> int:
        """The bytes a message may upload: a local Bot API server takes 2000 MB, Telegram's own takes 50 MB."""
        return (2000 if self.bot_manager._local_mode else 50) * 1024 * 1024

    def run(self) -> None:
        if self.stopped.wait(START_DELAY):
            return
        try:
            with connection_scope(DB):
                create_tables()
        except Exception:
            log.exception("QQ Zone mirror could not prepare its tables; staying idle")
            return
        threading.Thread(target=self.send_loop, name="qzone mirror posts", daemon=True).start()
        if self.upload:  # a thread of its own, so that the sending never waits for the server of saved files
            threading.Thread(target=self.save_loop, name="qzone mirror files", daemon=True).start()
        self.fetch_loop()

    def stop(self) -> None:
        """Hand nothing more over to ETM, after the post under way has been marked as handed over."""
        if not self.stopped.is_set():
            self.stopped.set()
            self.handing_over.acquire(timeout=STOP_WAIT)

    def shared_post(self, uin: int, post_id: str) -> Json | None:
        """The stored post in the shape of its public page, with the addresses of the saved files in place of their links;
        None if it is not stored or not whole, or if a file is not saved and its link does not give it any more. If the
        server of saved files does not answer, the error goes up."""
        key = f"{uin}_311_{post_id}_"
        with connection_scope(DB):
            raw = QzonePost.select(QzonePost.raw).where(QzonePost.key == key).scalar()
        row = json.loads(raw or "{}")
        post = {name if name.startswith("cell_") else f"cell_{name}": part for name, part in row.items()}
        original = post.get("cell_original") or {}
        source = (original.get("cell_comm") or {}).get("orglikekey")  # in a repost, the key of another post
        parts = map(original.get, ("cell_userinfo", "cell_summary", "cell_pic", "cell_video"))
        if source and source == post["cell_comm"].get("curlikekey") and not any(parts):
            del post["cell_original"]  # the post is no repost
        quoted = original.get("cell_summary") or {}
        if quoted.get("summary"):  # the feed puts a colon before the text of an original, the page does not
            quoted["summary"] = quoted["summary"].removeprefix("：")
        if not post or not whole(post):
            return None
        media, name, text = render(row, {})[1], hashlib.sha256(key.encode()).hexdigest(), json.dumps(post)
        with ThreadPoolExecutor(CONNECTIONS) as pool:
            for item, address in zip(media, pool.map(partial(self.address, name), media)):
                if not address:
                    return None
                text = text.replace(json.dumps(item.url), json.dumps(address))
        return json.loads(text)

    def keep_shared_post(self, page: Json) -> None:
        """Store the post of a public page for ``shared_post``, unless it is stored already or the page has no key."""
        row = {name.removeprefix("cell_"): part for name, part in page.items()}
        if (row.get("comm") or {}).get("ugckey"):
            with connection_scope(DB):
                self.store([row], "share")

    def address(self, name: str, item: Media) -> str | None:
        """The address of the saved file of the post whose files start with ``name``, else the file's link if that still
        gives it, else None."""
        saved = self.saved and self.saved.address(f"{name}-{item.id}.{EXTENSIONS[item.kind]}")
        return saved or (item.url if live(item) else None)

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

    def feed(self, cursor: str) -> Json:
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
        with connection_scope(DB):
            state = QzoneFetch.get_by_id(1)
            if state.cursor is None:
                state.cursor = ""
                newest = QzonePost.select(fn.MAX(QzonePost.time)).where(QzonePost.source == "feed")
                state.stop_at = newest.scalar() if state.backfilled else None
        answer = self.feed(state.cursor or "")  # set above if it was None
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
        with connection_scope(DB), database.atomic():
            self.store(rows, to_save=True if self.upload else None)
            if ended and not state.backfilled:
                self.log_backfill(ended)
                state.backfilled = True
            state.cursor, state.stop_at = (None, None) if ended else (cursor, state.stop_at)
            state.save()
        return ended is None

    def refused(self, state: QzoneFetch, answer: Json) -> None:
        """Give up a saved page refused or failed MAX_REFUSALS times in a row: the first pass ends there, a later pass
        reads again from the newest post down to the same stored post. If QQ Zone asks for a login, the page is only
        read again later: the QQ client gets a new login from the user, and until then it does not ask QQ Zone."""
        log.warning("QQ Zone feed page could not be read (%s: %s)", answer.get("code"), answer.get("message"))
        if answer.get("code") == -3000 or "登录" in (answer.get("message") or ""):
            return
        self.refusals += 1
        if not state.cursor or self.refusals < MAX_REFUSALS:
            return
        self.refusals = 0
        with connection_scope(DB):
            if state.backfilled:
                log.info("A saved QQ Zone feed page keeps failing; reading again from the newest post")
                state.cursor = ""
            else:
                self.log_backfill(f"{MAX_REFUSALS} failed reads in a row")
                state.backfilled, state.cursor = True, None
            state.save()

    @staticmethod
    def store(rows: list[Json], source: str = "feed", to_save: bool | None = None) -> None:
        """Store the posts that are not stored yet, with ``to_save`` if their files are to be saved. One that is there
        from a share becomes the feed's when the feed gives it, as if it were new."""
        records = {}  # by key: PostgreSQL does not update a row twice in one statement
        for row in rows:
            key = row["comm"].get("ugckey") or row["comm"].get("feedskey")
            uin = ((row.get("userinfo") or {}).get("user") or {}).get("uin")
            if key and uin:
                raw = json.dumps(row, ensure_ascii=False)
                record = {"key": key, "uin": uin, "time": row["comm"]["time"], "raw": raw, "source": source}
                record["to_save"] = to_save
                records.setdefault(key, record)
        if records:
            QzonePost.insert_many(list(records.values())).on_conflict(
                conflict_target=[QzonePost.key],
                preserve=[
                    QzonePost.uin,
                    QzonePost.time,
                    QzonePost.raw,
                    QzonePost.source,
                    QzonePost.error,
                    QzonePost.to_save,
                ],
                where=(QzonePost.source == "share") & (EXCLUDED.source == "feed"),
            ).execute()

    @staticmethod
    def log_backfill(reason: str) -> None:
        oldest = QzonePost.select(fn.MIN(QzonePost.time)).scalar()
        log.info(
            "QQ Zone backfill finished (%s): %d posts stored, the oldest from %s",
            reason,
            QzonePost.select().count(),
            datetime.datetime.fromtimestamp(oldest, datetime.UTC).isoformat() if oldest else "none",
        )

    # Saving the files

    def save_loop(self) -> None:
        while True:
            try:
                self.save_new()
            except Exception:  # e.g. the database is away
                log.warning("QQ Zone files could not be saved; trying again later", exc_info=True)
            if self.stopped.wait(self.poll_interval):
                return

    def save_new(self) -> None:
        """Save the files of the posts marked ``to_save``, the oldest first, as their links expire first. A post keeps its
        mark, over restarts too, until each of its files is on the server or QQ has answered that there is none."""
        with connection_scope(DB):
            marked = QzonePost.select(QzonePost.id, QzonePost.key, QzonePost.raw)
            posts = list(marked.where(QzonePost.source == "feed", QzonePost.to_save).order_by(QzonePost.time))
        for post in posts:
            if self.stopped.is_set():
                return
            if self.save_post(post):
                post.to_save = False
                with connection_scope(DB):
                    post.save(only=[QzonePost.to_save])
        if self.saved:
            self.edit_lacking()

    def edit_lacking(self) -> None:
        """Edit the messages that went without a file, such as a video too large to download, once the post's files are
        saved and ETM's log has the message. Here and not by the sending, which would wait for the server. A message whose
        lacking files are not there, or cannot be uploaded, is left as it is."""
        assert self.upload  # save_loop runs only with it
        with connection_scope(DB):
            lacking = QzonePost.lacks_file.is_null(False)
            saved = QzonePost.select().where(lacking, ~QzonePost.to_save, QzonePost.message_id == 0)
            posts = list(saved.order_by(QzonePost.time))
        for post in posts:
            if self.stopped.is_set():
                return
            try:
                name = hashlib.sha256(post.key.encode()).hexdigest()
                paths = (f"{name[:2]}/{name}-{file}" for file in str(post.lacks_file).split(","))
                there = any(0 < self.upload.size(path) <= self.max_upload for path in paths)
                if there and not self.edit(post):  # it still waits in ETM's queue: next time
                    continue
            except Exception as error:  # noqa: BLE001 - e.g. the server does not answer: next time
                log.warning("QQ Zone post %s: its message is not edited yet (%s)", post.id, type(error).__name__)
                continue
            post.lacks_file = None
            with connection_scope(DB):
                post.save(only=[QzonePost.lacks_file])

    def save_post(self, post: QzonePost) -> bool:
        """Put the post's pictures and videos on the server; False if one of them is to be tried again."""
        assert self.upload  # save_loop runs only with it
        try:
            media = render(json.loads(post.raw), {})[1]
        except Exception as error:  # noqa: BLE001 - it would fail each time
            log.warning("QQ Zone post %s: its files cannot be saved: %r", post.id, error)
            return True
        name, done = hashlib.sha256(post.key.encode()).hexdigest(), True
        for item in media:
            try:
                if not self.upload.keep(f"{name}-{item.id}.{EXTENSIONS[item.kind]}", item):
                    log.warning("QQ Zone post %s: QQ does not give %s, so it is not saved", post.id, item.id)
            except Exception as error:  # noqa: BLE001 - the server or the link does not answer
                reason = error.code if isinstance(error, HTTPError) else type(error).__name__  # no address in the log
                log.warning("QQ Zone post %s: %s is not saved yet (%s)", post.id, item.id, reason)
                done = False
        return done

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
        """Hand the oldest edit, else the oldest post, over to ETM, which does all the rest; False if there is none.

        No post is sent before the first full read of the feed ends, nor while a later read is under way: a read
        stores the newest page first, and the older posts of its later pages must go out before those of the first.
        """
        if self.edit_next():
            return True
        idle = QzoneFetch.select().where(QzoneFetch.id == 1, QzoneFetch.backfilled, QzoneFetch.cursor.is_null())
        with connection_scope(DB):
            post = (
                QzonePost.select()
                .where(QzonePost.source == "feed", QzonePost.message_id.is_null(), QzonePost.error.is_null())
                .where(fn.EXISTS(idle))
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
        self.hand_over(author, build, post, message_thread_id=author.thread_id)
        post.message_id, post.dated = 0, late
        with connection_scope(DB):
            post.save(only=[QzonePost.message_id, QzonePost.dated, QzonePost.lacks_file])
        return True

    def edit_next(self) -> bool:
        """Hand ETM an edit of the oldest post marked with EDIT, which writes its message as the post would be sent now,
        with the files that there are now; False if no post is marked. The mark goes once ETM has the edit: after a
        restart in between, the same edit is made again, and Telegram answers that it changes nothing."""
        with connection_scope(DB):
            marked = QzonePost.select().where(QzonePost.source == "feed", QzonePost.message_id == EDIT)
            post = marked.order_by(QzonePost.time, QzonePost.id.desc()).first()
        if post is None:
            return False
        if not self.edit(post):  # it still waits in ETM's queue, or ETM has lost track of it
            log.warning("QQ Zone post %s cannot be edited: ETM's log has no message of it", post.id)
        post.message_id = 0
        with connection_scope(DB):
            post.save(only=[QzonePost.message_id])
        return True

    def edit(self, post: QzonePost) -> bool:
        """Hand ETM an edit that writes the post's message as it would be sent now; False if ETM's log has no message of
        the post."""
        with connection_scope(DB):
            sent = (  # the newest one: ETM's log can still have a message of an earlier time the post was sent
                MsgLog.select()
                .where(MsgLog.slave_origin_uid == f"{SOURCE} {post.uin}", MsgLog.slave_message_id == post.key)
                .where(MsgLog.master_msg_id.startswith(f"{self.chat}."))
                .order_by(MsgLog.time.desc(nulls="LAST"))
                .first()
            )
        if sent is None:
            return False
        message = int(sent.master_msg_id.split(".", 1)[1])
        build = partial(render, json.loads(post.raw), self.qq.qq_face_map(), bool(post.dated))
        bot = sent.sender_bot_id or "__main__"  # only the bot that sent a message can edit it
        self.hand_over(QzoneAuthor(uin=post.uin), build, post, message_id=message, _required_sender_bot_id=bot)
        log.info("QQ Zone post %s: ETM has the edit of message %s", post.id, message)
        return True

    @staticmethod
    def leave_out(post: QzonePost, reason: str) -> bool:
        log.warning("QQ Zone post %s cannot be sent, going on without it: %s", post.id, reason)
        post.error = reason
        with connection_scope(DB):
            post.save(only=[QzonePost.error])
        return True

    def topic(self, uin: int, name: str) -> QzoneAuthor:
        """The poster with their topic and its pinned first message, made now if they are missing. The main bot does all
        this, as it has the rights for it."""
        with connection_scope(DB):
            author = QzoneAuthor.get_or_none(QzoneAuthor.uin == uin)
        if author is None:
            author = self.create_topic(uin, name)
        if author.intro_id is None:
            try:
                sent = self.hand_over_intro(author, author.name, message_thread_id=author.thread_id).result()
                author.intro_id = sent.message_id
            except DeliveryUncertainError as error:  # it may be there: the posts go on, and it is not sent again
                log.warning("QQ Zone first message of topic %s: %s", author.thread_id, error)
                author.intro_id, author.pinned = 0, True
            with connection_scope(DB):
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
            with connection_scope(DB):
                author.save()
        return author

    def create_topic(self, uin: int, name: str) -> QzoneAuthor:
        """Create the poster's topic, named by their QQ number if Telegram refuses ``name``. ETM's own method gives up
        after 5 minutes, but its row stays and would make a topic that nobody knows of: so this waits for the answer."""
        request = {"chat_id": self.chat, "name": name, "_send_mode": "blocking", "_required_sender_bot_id": "__main__"}
        try:
            topic = self.bot_manager._enqueue_requests([QueueRequest("create_forum_topic", (), request)])[1].result()
        except BadRequest as error:
            if name == str(uin):
                raise
            log.warning("QQ Zone topic for %s could not have their nickname as its name: %s", uin, error)
            return self.create_topic(uin, str(uin))
        with connection_scope(DB):
            author = QzoneAuthor.create(uin=uin, name=name, thread_id=topic.message_thread_id)
        time.sleep(TOPIC_GAP)
        return author

    def hand_over_intro(self, author: QzoneAuthor, name: str, **place: int) -> Future[TelegramMessage]:
        build = partial(render_intro, author.uin, name, self.chat_link(author.uin))
        return self.hand_over(author, build, None, _required_sender_bot_id="__main__", **place)

    @staticmethod
    def chat_link(uin: int) -> tuple[str, str] | None:
        """A link to the bridged chat with this QQ friend and its name, the way ETM routes the chat."""
        slave = f"{QQ_CHANNEL} private_{uin}"
        with connection_scope(DB):
            info = SlaveChatInfo.get_or_none(
                SlaveChatInfo.slave_channel_id == QQ_CHANNEL,
                SlaveChatInfo.slave_chat_uid == f"private_{uin}",
                SlaveChatInfo.slave_chat_group_id.is_null(),
            )
            # peewee gives a model without a primary key of its own the field id
            linked = (
                ChatAssoc.select()
                .where(ChatAssoc.slave_uid == slave)
                .order_by(ChatAssoc.id)  # pyrefly: ignore[missing-attribute]
                .first()
            )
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
        if message and chat:  # their newest message there
            return f"https://t.me/c/{chat[4:]}/{message.master_msg_id.split('.', 1)[1]}", name
        return None

    def saved_files(self, copies: ExitStack, post: QzonePost | None, media: list[Media]) -> dict[str, BinaryIO]:
        """Copies of the post's saved pictures and videos, by media id. A file is named ``<sha256 of the post's
        key>-<media id>``, with the ending .jpg for a picture of any type and .mp4 for a video, and lies in a folder
        named by the first two characters. If the server does not answer, the error goes up and the post waits.

        A post whose files the mirror saves itself is sent from its links, however old it is: sending it does not wait for
        the server. What its message then lacks, it gets by an edit."""
        if not (self.saved and post):
            return {}
        if post.message_id is None and post.to_save is not None:
            return {}
        name = hashlib.sha256(post.key.encode()).hexdigest()
        others = CONNECTIONS - min(FETCHES, len(media))  # each file has a connection of its own
        with ThreadPoolExecutor(others) as helpers, ThreadPoolExecutor(FETCHES) as pool:
            names = [f"{name}-{item.id}.{EXTENSIONS[item.kind]}" for item in media]
            files = pool.map(partial(self.copy, copies, helpers=helpers), names)
            return {item.id: file for item, file in zip(media, files) if file}

    def copy(self, copies: ExitStack, name: str, helpers: ThreadPoolExecutor) -> BinaryIO | None:
        """A copy of the saved file; None if there is none, or if it is too large to upload. It has no name on the disk,
        so that nothing is left of it once it is closed or the process is killed."""
        try:
            return self.fetch(copies, name, helpers)
        except NotThePart:
            return self.fetch(copies, name)

    def fetch(self, copies: ExitStack, name: str, helpers: ThreadPoolExecutor | None = None) -> BinaryIO | None:
        """What ``copy`` returns. With ``helpers``, the file is fetched in parts, here and by them, if the server gives
        parts. If one fails, the others end and the error goes up. So it does if the file changes meanwhile: it may still
        be being written, and must not be read again at once. NotThePart is only for a part that is not as asked."""
        saved = self.saved
        assert saved  # saved_files asks for a copy only if there is a folder
        if (first := saved.open(name, 0 if helpers else None)) is None:
            return None
        ended, writing = threading.Event(), threading.Lock()

        def write(answer: HTTPResponse, start: int) -> None:
            while not ended.is_set() and (chunk := answer.read(64 * 1024)):
                with writing:
                    file.seek(start)
                    file.write(chunk)
                start += len(chunk)
            if answer.length and not ended.is_set():  # announced, but not read
                raise ValueError("not a whole file")

        def write_parts() -> None:
            for start in starts:  # each part goes to one of the threads
                if ended.is_set():
                    return
                if (part := saved.open(name, start)) is None:
                    raise ValueError("the file is gone")
                with part:
                    if file_of(part) != whole:
                        raise ValueError("the file has changed")
                    check_part(part, start, whole[0])
                    write(part, start)

        with first:
            whole = file_of(first)
            if first.status == 206:
                check_part(first, 0, whole[0])
            if whole[0] > self.max_upload:
                return None
            file = copies.enter_context(TemporaryFile())  # noqa: SIM115 - closed with the others
            rest = range(PART, whole[0], PART) if first.status == 206 else ()
            starts = iter(rest)
            helping = [helpers.submit(write_parts) for _ in rest[: CONNECTIONS - 1]] if helpers else []
            for helper in helping:
                helper.add_done_callback(lambda helper: helper.cancelled() or helper.exception() and ended.set())
            try:
                write(first, 0)
                write_parts()
                for helper in helping:
                    if not helper.cancel():  # no part is left for one that has not begun
                        helper.result()
            finally:
                ended.set()
        file.seek(0)
        return file

    def collect(
        self, name: str, build: Build, copies: ExitStack, post: QzonePost | None
    ) -> tuple[str, list[InputMedia]]:
        """The HTML and its files: the saved ones, or else from their links. A file that cannot be had, or that is too
        large together with the others, is left out."""
        files: dict[str, InputMedia | None] = {}  # by media id; None if there is none to be had
        room, lacking = self.max_upload, list[str]()
        while True:
            dropped = frozenset(key for key, file in files.items() if file is None)
            documents = frozenset(key for key, file in files.items() if isinstance(file, InputMediaDocument))
            html, media = build(dropped=dropped, documents=documents)
            missing = [item for item in media if item.id not in files]
            if not missing:
                break
            saved = self.saved_files(copies, post, missing)
            for item in missing:
                file = saved.get(item.id) or download(item)
                if file and item.kind == "photo" and document_type(file) not in (None, "gif"):
                    data = BytesIO(file) if isinstance(file, bytes) else file
                    short, long = sorted(Image.open(data).size)
                    # a longer one stays a document, as in ETM's own messages: a copy would lose too much detail
                    if long <= 3.5 * short and (smaller := smaller_photo(data)):
                        file = cast(BinaryIO, copies.enter_context(smaller))
                size = file_size(file) if file else 0
                if size > room:
                    file, size = None, 0
                room -= size
                gifs = sum(isinstance(other, InputMediaAnimation) for other in files.values())
                files[item.id] = upload(item, file, moving=gifs < MAX_GIFS) if file else None
                if not file:
                    lacking.append(f"{item.id}.{EXTENSIONS[item.kind]}")
        if dropped:
            log.warning("QQ Zone %s is sent without %d of its %d media files", name, len(dropped), len(files))
        if post:
            post.lacks_file = ",".join(lacking) or None  # send_next keeps it
        # build leaves out the dropped ones, which are those without a file
        return html, [cast(InputMedia, files[item.id]) for item in media]

    def hand_over(
        self, author: QzoneAuthor, build: Build, post: QzonePost | None = None, **place: int | str
    ) -> Future[TelegramMessage]:
        """Put a post or the first message of a topic into ETM's queue, or an edit if ``place`` is a message. ETM sends
        the messages of a topic one after the other, picks the bot for each unless ``place`` names one, and holds one
        that Telegram refuses. The result is Telegram's answer; nobody waits for that to a post."""
        name = f"post {post.id}" if post else f"first message of topic {author.thread_id}"
        context = None
        if post:  # so that ETM records it in its message log
            chat, to = GroupChat(module_id=SOURCE, uid=ChatID(str(author.uin)), with_self=False), self.bot_manager.channel
            poster = chat.add_member(name="", uid=chat.uid)  # ETM can read back only a message whose author is a member
            message = ETMMsg(uid=MessageID(post.key), text="", chat=chat, author=poster, type=MsgType.Text, deliver_to=to)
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
            } | place
            call = QueueRequest("edit_message_text" if "message_id" in place else "send_message", (), request)
            return self.bot_manager._enqueue_requests([call], db_log_context=context)[1]
