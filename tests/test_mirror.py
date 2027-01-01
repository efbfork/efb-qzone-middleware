"""The plugin against ETM's own queue and tables on SQLite, with the QQ client and Telegram faked at their edges.

Feed rows are synthetic and shaped like the real ones (field paths of the friend feed); no real data is used.
"""

import asyncio
import datetime
import hashlib
import io
import itertools
import logging
import random
import tempfile
import threading
import urllib.request
from base64 import b64encode
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from functools import wraps
from http.client import HTTPResponse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from time import monotonic, sleep
from types import SimpleNamespace
from unittest.mock import Mock
from urllib.error import HTTPError

import pytest
from efb_telegram_master.auxiliary_bot import AuxiliaryBot
from efb_telegram_master.bot_manager import TelegramBotManager
from efb_telegram_master.bot_pool import BotPool
from efb_telegram_master.chat_object_cache import ChatObjectCacheManager
from efb_telegram_master.custom_emoji import CustomEmojiConfig, CustomEmojiStore
from efb_telegram_master.db import ChatAssoc, DatabaseManager, MsgLog, SlaveChatInfo, TopicAssoc, database
from efb_telegram_master.delivery_states import HELD_STATES, classify
from efb_telegram_master.live_aggregate import LiveTextAggregation
from efb_telegram_master.outbound import OutboundQueue, OutboundQueueScheduler, QueueEnqueueError
from efb_telegram_master.queued_log import decode
from efb_telegram_master.transfer_timeout import transfer_timeout
from efb_telegram_master.utils import ExperimentalFlagsManager
from ehforwarderbot import __main__ as efb
from ehforwarderbot import coordinator, utils
from ehforwarderbot.channel import MasterChannel
from httpx import ReadTimeout
from PIL import Image
from telegram import ForumTopic, InputFile
from telegram.error import BadRequest, RetryAfter, TimedOut

from efb_qzone import QzoneMirrorMiddleware
from efb_qzone import mirror as mirror_module
from efb_qzone.mirror import Mirror, Saved
from efb_qzone.models import QzoneAuthor, QzonePost, create_tables
from efb_qzone.render import render

CHAT = -1001234567890
FACES = {5: {"custom_emoji_id": "5000", "emoji": "😢"}}
MP4 = b"\0\0\0\x18ftypmp42"  # how a video begins


class Crash(BaseException):
    """Stands for the process dying."""


class Failed(Exception):
    """Stands for the QQ plugin's error when go-cqhttp fails an action, as it does on an HTTP error from QQ Zone."""


def picture(number: int) -> dict:
    url = f"https://m.qpic.cn/psc?/A/P{number}/b&ek=1"
    return {"photourl": {size: {"url": f"{url}&s={size}"} for size in ("0", "1", "11", "14")}, "type": 1}


def clip(number: int) -> dict:
    """A picture that holds a video."""
    return picture(number) | {"videodata": {"videourl": f"https://photovideo.photo.qq.com/{number}.f20.mp4"}}


def row(cell: str, uin: int, nick: str, time: int, text: str | None = None, pictures: int = 0, **extra) -> dict:
    post = {
        "comm": {"appid": 311, "subid": 0, "time": time, "ugckey": f"{uin}_311_{cell}_", "feedskey": f"311_0_{cell}"},
        "userinfo": {"user": {"uin": uin, "nickname": nick, "timestamp": time, "logo": ""}},
        "id": {"cellid": cell},
    }
    if text is not None:
        post["summary"] = {"summary": text, "hasmore": 0, "more_info": ""}
    if pictures:
        post["pic"] = {"picdata": [picture(number) for number in range(pictures)], "uploadnum": pictures}
    return post | extra


def saved(folder, post: dict, name: str):
    """The path of a saved picture or video of the post; ``name`` is its media id with the ending."""
    key = hashlib.sha256(post["comm"]["ugckey"].encode()).hexdigest()
    (folder / key[:2]).mkdir(exist_ok=True)
    return folder / key[:2] / f"{key}-{name}"


A0 = row("a0", 10001, "昵称A", 50, "A 的第一条")
C1 = row("c1", 10003, "昵称C", 100, "C 的说说")
A2 = row("a2", 10001, "昵称A", 200, "A 的第二条")
B3 = row("b3", 10002, "昵称B", 300, "B 的说说")


class FakeQQ:
    """The QQ client: ``coolq_api_query`` runs on the client's own event loop, as in the QQ plugin."""

    def __init__(self, pages: dict[str, tuple[list[dict], str] | Exception]):
        self.pages, self.calls, self.online = pages, [], True
        self.refusals: list[dict] = []  # QQ Zone's next answers, before those in ``pages``
        self.loop = asyncio.new_event_loop()
        threading.Thread(target=self.loop.run_forever, daemon=True).start()

    async def coolq_api_query(self, action: str, attach_info: str) -> dict:
        assert action == "get_qzone_feeds"
        if not self.online:  # the QQ plugin answers None without asking the client
            return None
        self.calls.append(attach_info)
        if self.refusals:
            return self.refusals.pop(0)
        if attach_info not in self.pages:  # QQ Zone refuses a page it no longer knows
            return {"ret": 0, "code": -10001, "message": "refused", "data": {}}
        page = self.pages[attach_info]
        if isinstance(page, Exception):
            raise page
        rows, cursor = page
        return {
            "ret": 0,
            "code": 0,
            "message": "",
            "data": {"vFeeds": rows, "attachinfo": cursor, "hasmore": int(bool(cursor))},
        }

    def qq_face_map(self) -> dict:
        return FACES


class FakeBot:
    """A bot as Telegram answers it: topics, pins, and rich messages, sent or edited. In ``log`` a file has the name
    that the plugin gave it, in place of the number that ETM gives it. A file that starts with "refused" is refused."""

    def __init__(self):
        self.me = SimpleNamespace(id=1)
        self.records: list[AuxiliaryBot] = []  # ETM's records of the other bots, if this is the main one
        self.senders: dict[int, int] = {}  # the bot that sent a message, by the message's id
        self.local = False  # whether it sends through a local Bot API server
        self.ids = itertools.count(1000)
        self.log: list[tuple] = []
        self.crash_at: int | None = None
        self.refuse_names: set[str] = set()
        self.pin_errors: list[Exception] = []

    @property
    def sends(self) -> list[tuple]:
        return [entry for entry in self.log if entry[0] == "send"]

    def check_name(self, name):
        if name in self.refuse_names:
            self.log.append(("refused", None, name))
            raise BadRequest("Bad Request: name must be non-empty")

    def create_forum_topic(self, chat_id, name):
        self.check_name(name)
        thread = next(self.ids)
        self.log.append(("topic", thread, name))
        return ForumTopic(thread, name, 0)

    def pin_chat_message(self, chat_id, message_id, disable_notification):
        if self.pin_errors:
            raise self.pin_errors.pop(0)
        self.log.append(("pin", message_id))
        return True

    def send_message(self, chat_id, **kwargs):
        raise AssertionError("ETM sends a rich message through do_api_request")

    def edit_message_text(self, chat_id, message_id, **kwargs):
        raise AssertionError("ETM edits a rich message through do_api_request")

    def do_api_request(self, endpoint, api_kwargs, read_timeout, write_timeout):
        assert endpoint in ("sendRichMessage", "editMessageText") and api_kwargs["chat_id"] == CHAT
        html, media, files, blocks = api_kwargs["rich_message"]["html"], [], {}, []
        for entry in api_kwargs["rich_message"]["media"]:
            name = entry["media"]["media"]  # the file as Telegram has it from an earlier message, or an upload
            for key, upload in api_kwargs.items():
                if isinstance(upload, InputFile) and name in (upload.attach_uri, f"attach://{key}"):
                    name = upload.filename.split(".")[0]
                    files[name] = upload
                    if not isinstance(upload.input_file_content, bytes):  # an open file, read by the upload
                        upload.input_file_content = upload.input_file_content.read()
                    if upload.input_file_content.startswith(b"refused"):
                        raise BadRequest("Photo_invalid_dimensions")
            html = html.replace(f'id={entry["id"]}"', f'id={name}"')
            shape = {key: value for key, value in entry["media"].items() if key != "disable_content_type_detection"}
            media.append({"id": name, "media": shape | {"media": f"attach://{name}" if name in files else name}})
            file = {"file_id": name}
            blocks.append({"type": shape["type"], shape["type"]: [file] if shape["type"] == "photo" else file})
        if "id=none" in html:  # ETM looks for the file that was refused
            raise BadRequest("Bad Request: RICH_MESSAGE_PHOTO_INVALID")
        if not html:
            raise BadRequest("Rich_message_content_required")
        self.timeouts = (read_timeout, write_timeout)
        rich = {"html": html} | ({"media": media} if media else {})
        answer = {"date": 0, "chat": {"id": CHAT, "type": "supergroup"}, "rich_message": {"blocks": blocks}}
        if endpoint == "editMessageText":
            self.log.append(("edit", api_kwargs["message_id"], rich, files))
            self.senders[api_kwargs["message_id"]] = self.me.id
            return answer | {"message_id": api_kwargs["message_id"]}
        if self.crash_at == len(self.sends):
            self.manager.kill()
            raise Crash
        message_id = next(self.ids)
        self.log.append(("send", api_kwargs["message_thread_id"], message_id, rich, files))
        self.senders[message_id] = self.me.id
        return answer | {"message_id": message_id}


class NoLimits:
    """In place of ETM's count of the messages that a bot may send."""

    def peek_delay(self, chat_id, spare):
        return 0

    def try_acquire(self, chat_id):
        return True


class Manager(TelegramBotManager):
    """ETM's bot manager with its real queue and message log, without all that needs a real bot."""

    SHUTDOWN_DRAIN_TIMEOUT = 0.2
    TRANSPORT_RETRY_SECONDS = UNCONFIRMED_SEND_COOLDOWN_SECONDS = 0.01
    paused = False  # whether all rows wait

    def __init__(self, bot: FakeBot, db: DatabaseManager, path: Path):
        self._bot, self.me, self._local_mode = bot, bot.me, bot.local
        self.channel = SimpleNamespace(
            channel_id="blueset.telegram", db=db, config={"admins": [1]}, chat_binding=Mock(), locale="zh"
        )
        self.channel.flag = ExperimentalFlagsManager(self.channel)
        self.channel.custom_emoji = CustomEmojiStore(db, CustomEmojiConfig.from_channel_config({}))
        self.logger = logging.getLogger("etm")
        self._transfer_min_mbps, self._rate_limiter, self._request_kwargs = 10, NoLimits(), {}
        self._retry_after_report_at, self._gif_last_choice_until, self._bot_chat_disabled_until = {}, {}, {}
        self._queued_completion_callbacks = {}
        self._bot_chat_state_lock, self._queued_db_log_context_lock = threading.Lock(), threading.Lock()
        self.bot_pool = BotPool(bot.records, self) if bot.records else None
        self._outbound_queue = OutboundQueue(path)
        self._outbound_scheduler = OutboundQueueScheduler(
            self._outbound_queue, self, ThreadPoolExecutor(workers := self.DEFAULT_SEND_WORKER_COUNT), workers
        )
        self.live_aggregation = LiveTextAggregation(self)
        self.step, self.ended = threading.Lock(), False
        threading.Thread(target=self.work, daemon=True).start()

    def work(self) -> None:
        while True:
            self._outbound_scheduler.wake_event.clear()
            with self.step:
                if self.ended:
                    return
                self._outbound_scheduler.harvest_completed()
                if not self.paused:
                    self._outbound_scheduler.dispatch_once()
            self._outbound_scheduler.wake_event.wait(0.01)

    def stop(self) -> None:
        self._outbound_scheduler.stop_and_drain(self.SHUTDOWN_DRAIN_TIMEOUT)
        self.kill()

    def kill(self) -> None:
        """The process dies: nothing goes on, neither here nor in the plugin."""
        with self.step:
            if not self.ended:
                self.ended = True
                self._outbound_queue.close()
        for waiter in list(self._outbound_queue.waiters.values()):
            if not waiter.done():
                waiter.set_exception(Crash())


def start(
    etm: SimpleNamespace, bot: FakeBot, qq: FakeQQ, saved: Saved | None = None, upload: Saved | None = None
) -> Mirror:
    """A new process of EFB."""
    if etm.manager:
        etm.manager.kill()
    etm.manager = bot.manager = Manager(bot, etm.db, etm.path)
    return Mirror(CHAT, 600, etm.manager, qq, saved=saved, upload=upload)


@pytest.fixture
def etm(tmp_path, monkeypatch):
    monkeypatch.setattr(mirror_module, "TOPIC_GAP", 0)
    monkeypatch.setattr("efb_telegram_master.db.utils.get_data_path", lambda _: tmp_path)
    answer_downloads(monkeypatch)
    before = database.obj
    db = DatabaseManager(SimpleNamespace(channel_id="blueset.telegram", config={}))
    create_tables()
    TopicAssoc.create(topic_chat_id="-1009876543210", message_thread_id="77", slave_uid="milkice.qq private_10001")
    ChatAssoc.create(master_uid="blueset.telegram -1001112223334", slave_uid="milkice.qq private_10003")
    SlaveChatInfo.create(
        slave_channel_id="milkice.qq",
        slave_channel_emoji="Q",
        slave_chat_uid="private_10003",
        slave_chat_name="昵称C",
        slave_chat_alias="C 的备注",
        slave_chat_type="Private",
    )
    for message, day in (("-1001112223334.41", 1), ("-1005556667778.9", 2)):  # in the linked group, then elsewhere
        sent = {"slave_message_id": "m", "text": "", "msg_type": "Text", "sent_to": "blueset.telegram"}
        time = datetime.datetime(2026, 1, day)
        MsgLog.create(master_msg_id=message, slave_origin_uid="milkice.qq private_10003", time=time, **sent)
    etm = SimpleNamespace(db=db, path=tmp_path, manager=None)
    yield etm
    if etm.manager:
        etm.manager.kill()
    db.stop_worker()
    database.initialize(before)


@pytest.fixture
def server(tmp_path, monkeypatch):
    """The server of saved files, with a login: it has those in ``folder``, and ``saved`` is the plugin's setting for
    it. ``trouble`` is what goes wrong there: an error status, for the folder too (404 is a server without its disk),
    "silent" for no answer, or "cut" for one that ends early. It gives a part of a file if it is asked for one;
    ``part_trouble`` is what goes wrong with the third part. The plugin's copies of the files go to ``copies``."""

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            server.asked += 1
            if server.trouble == "silent":
                return
            file = server.folder / self.path.removeprefix("/dav/saved/")
            found = file.exists() if self.command == "HEAD" else file.is_file()
            status = server.trouble if isinstance(server.trouble, int) else 200 if found else 404
            if self.headers["Authorization"] != f"Basic {b64encode(b'someone:secret').decode()}":
                status = 401
            data = file.read_bytes() if status == 200 and self.command == "GET" else b""
            trouble, tag, whole = server.trouble, "one", len(data)
            if (asked := self.headers["Range"]) and data and server.part_trouble != "no parts":
                start, last = map(int, asked.removeprefix("bytes=").split("-"))
                if start == 2 * mirror_module.PART:
                    trouble, server.part_trouble = server.part_trouble, None
                tag = "two" if trouble == "changed" else tag
                start += trouble == "moved"
                data = data[start : last + (trouble != "short")]
                status = trouble if isinstance(trouble, int) else 206
                if trouble == "emptied":  # it is about to be written anew
                    data, status = b"", 200
            length = file.stat().st_size if self.command == "HEAD" and status == 200 and file.is_file() else len(data)
            server.running.append(self.path)
            server.most = max(server.most, len(server.running))
            sleep(0.02 * (status == 206))  # so that those of the same time meet
            self.send_response(status)
            self.send_header("Content-Length", str(length))
            self.send_header("ETag", tag)
            if status == 206:
                self.send_header("Content-Range", f"bytes {start}-{start + len(data) - 1}/{whole}")
                server.parts += 1
            server.running.remove(self.path)  # before the headers: they can already make the plugin give up this answer
            self.end_headers()
            self.wfile.write(data[:-1] if trouble == "cut" else data)

        do_HEAD = do_GET

        def do_MKCOL(self):
            folder = server.folder / self.path.removeprefix("/dav/saved/")
            status = server.trouble if isinstance(server.trouble, int) else 405 if folder.is_dir() else 201
            if status == 201:
                folder.mkdir()
            self.answer(status)

        def do_PUT(self):
            data = self.rfile.read(int(self.headers["Content-Length"]))
            file = server.folder / self.path.removeprefix("/dav/saved/")
            status = server.trouble if isinstance(server.trouble, int) else 201 if file.parent.is_dir() else 409
            if status == 201:
                file.write_bytes(data)
            self.answer(status)

        def answer(self, status):
            self.send_response(status)
            self.send_header("Content-Length", "0")
            self.end_headers()

        def log_message(self, *args):
            pass

    http = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    http.handle_error = lambda *args: None  # the plugin does not read a file that is too large to upload
    threading.Thread(target=http.serve_forever, args=(0.01,), daemon=True).start()
    password = tmp_path / "password"
    password.write_text("QQIMG_WEBDAV_USER=someone\nQQIMG_WEBDAV_PASSWORD=secret\n")
    url = f"http://127.0.0.1:{http.server_port}/dav/saved"
    folder, copies = tmp_path / "saved", tmp_path / "copies"
    folder.mkdir()
    copies.mkdir()
    monkeypatch.setattr(tempfile, "tempdir", str(copies))
    server = SimpleNamespace(folder=folder, copies=copies, saved=Saved(url, "someone", str(password)), trouble=None)
    server.asked, server.parts, server.part_trouble, server.running, server.most = 0, 0, None, [], 0
    yield server
    http.shutdown()
    http.server_close()


urlopen = urllib.request.urlopen


def answer_downloads(monkeypatch, answers: dict[str, tuple[str, bytes, int] | int] | None = None) -> None:
    """Answer the plugin's downloads by URL with a type, a body and the length announced for it; refuse all others but
    those from the server of saved files. An answer that is a number is that error status. Without ``answers``, every
    link works and gives its own URL as the body."""

    def answer(request, timeout):
        if request.host.startswith("127.0.0.1"):
            return urlopen(request, timeout=timeout)
        url = request.full_url
        if answers is not None and url not in answers:
            raise HTTPError(url, 403, "Forbidden", None, None)
        works = ("video/mp4" if ".mp4" in url else "image/jpeg", url.encode(), len(url))
        given = (answers or {}).get(url, works)
        if isinstance(given, int):
            raise HTTPError(url, given, "Error", None, None)
        mime, body, length = given
        head = f"HTTP/1.1 200 OK\r\nContent-Type: {mime}\r\nContent-Length: {length}\r\n\r\n".encode()
        response = HTTPResponse(SimpleNamespace(makefile=lambda mode: io.BytesIO(head + body)))
        response.begin()
        return response

    monkeypatch.setattr(urllib.request, "urlopen", answer)


def png(width: int, height: int) -> bytes:
    file = io.BytesIO()
    Image.new("RGB", (width, height)).save(file, "PNG")
    return file.getvalue()


def gif(frames: int, width: int = 160) -> bytes:
    """A GIF of noise; one frame of the usual width has about 20 KB."""
    first, *others = [Image.effect_noise((width, 120), 90) for _ in range(frames)]
    file = io.BytesIO()
    first.save(file, "GIF", save_all=True, append_images=others)
    return file.getvalue()


def warnings(caplog, text: str) -> list[str]:
    return [record.getMessage() for record in caplog.records if record.levelname == "WARNING" and text in record.msg]


def queued(manager: Manager) -> list[tuple[str | None, bool]]:
    """What is in ETM's queue: the cell id of each post (None for anything else), and whether ETM holds it."""
    ours = b"\x02"  # how a log context of a single message starts
    with manager._outbound_queue._lock:
        rows = manager._outbound_queue.connection.execute(
            "SELECT log_context, delivery_state, delivery_hold FROM outbound_queue ORDER BY id"
        ).fetchall()
    return [
        (
            decode(context)[0].uid.split("_")[2] if context and context[:1] == ours else None,
            classify(*state) in HELD_STATES,
        )
        for context, *state in rows
    ]


def settle(manager: Manager) -> None:
    """Wait until ETM has sent all that it does not hold."""

    def done():
        with manager.step:
            if manager.ended:
                raise Crash
            return all(held for _, held in queued(manager))

    until(done)


def drain(mirror: Mirror) -> None:
    """Read the feed and hand over its posts, each after ETM is done with the one before."""
    while mirror.fetch_page():
        pass
    settle(mirror.bot_manager)
    while mirror.send_next():
        settle(mirror.bot_manager)


def run_send_loop(mirror: Mirror) -> None:
    """Run the send loop until it has nothing to hand over."""
    errors = itertools.count(1)

    def wait(delay):
        assert delay != mirror_module.ERROR_DELAY or next(errors) < 50, "the same post is tried for ever"
        return delay == mirror_module.IDLE_DELAY

    mirror.stopped = SimpleNamespace(wait=wait)
    mirror.send_loop()
    settle(mirror.bot_manager)


@contextmanager
def sending(mirror: Mirror, monkeypatch):
    """The send loop runs in its own thread."""
    monkeypatch.setattr(mirror_module, "IDLE_DELAY", 0.01)
    monkeypatch.setattr(mirror_module, "ERROR_DELAY", 0.01)
    thread = threading.Thread(target=mirror.send_loop, daemon=True)
    thread.start()
    yield
    mirror.stop()
    thread.join(5)


def until(condition) -> None:
    end = monotonic() + 5
    while not condition():
        assert monotonic() < end, "it does not happen"
        sleep(0.005)


def sent_by(bot: FakeBot) -> list[tuple[str, int]]:
    """Each sent post's cell id and the bot that sent it, in the order of the messages, from ETM's message log."""
    logs = MsgLog.select().where(MsgLog.slave_origin_uid.startswith("qzone.mirror "))
    sent = sorted((int(log.master_msg_id.split(".")[1]), log.slave_message_id.split("_")[2]) for log in logs)
    return [(cell, bot.senders[message_id]) for message_id, cell in sent]


def hold(bot: FakeBot) -> tuple[threading.Event, threading.Event]:
    """Telegram takes the bot's next message (the first event), and answers after the second event."""
    taken, answer, send = threading.Event(), threading.Event(), bot.do_api_request

    def request(*args, **kwargs):
        message = send(*args, **kwargs)
        taken.set()
        assert answer.wait(5)
        return message

    bot.do_api_request = request
    return taken, answer


def sent_texts(bot: FakeBot) -> list[str]:
    """The post texts in the order they were sent; first messages of topics are left out."""
    texts = [A0, C1, A2, B3]
    return [
        post["summary"]["summary"]
        for _, _, _, rich, _ in bot.sends
        for post in texts
        if post["summary"]["summary"] in rich["html"]
    ]


def test_backfill_stores_every_row_then_sends_oldest_first(etm):
    qq = FakeQQ({"": ([B3, A2], "c2"), "c2": ([A2, C1], "c3"), "c3": ([A0], "")})  # A2 comes again on page 2
    bot = FakeBot()
    mirror = start(etm, bot, qq)

    assert mirror.fetch_page()
    assert not mirror.send_next()  # nothing is sent before the whole feed is stored
    drain(mirror)

    assert qq.calls == ["", "c2", "c3"]
    assert QzonePost.select().count() == 4
    assert sent_texts(bot) == ["A 的第一条", "C 的说说", "A 的第二条", "B 的说说"]
    assert [entry[2] for entry in bot.log if entry[0] == "topic"] == ["昵称A", "昵称C", "昵称B"]

    intros = {}
    for _, thread, name in [entry for entry in bot.log if entry[0] == "topic"]:
        first = next(entry for entry in bot.sends if entry[1] == thread)
        assert ("pin", first[2]) in bot.log
        avatar = first[4]["a0"].input_file_content
        assert f"<h3>{name}</h3>" in first[3]["html"] and avatar.startswith(b"https://q1.qlogo.cn/")
        intros[name] = first[3]["html"]
    assert '<a href="https://t.me/c/9876543210/77">聊天</a>' in intros["昵称A"]  # its topic
    assert '<a href="https://t.me/c/1112223334/41">C 的备注</a>' in intros["昵称C"]  # its newest in its linked group
    assert "没有找到和 TA 的聊天" in intros["昵称B"] and "QQ：10002" in intros["昵称B"]


def test_restart_resumes_reading_and_sending(etm):
    pages = {"": ([B3, A2], "c2"), "c2": ([C1], "c3"), "c3": ([A0], "")}
    qq = FakeQQ(pages)
    assert start(etm, FakeBot(), qq).fetch_page()

    bot = FakeBot()
    bot.crash_at = 3  # after A's first message, A's post and C's first message
    mirror = start(etm, bot, qq)  # a new process
    with pytest.raises(Crash):
        drain(mirror)
    assert qq.calls == ["", "c2", "c3"]  # went on from the saved cursor

    bot.crash_at = None
    drain(start(etm, bot, qq))

    assert sent_texts(bot) == ["A 的第一条", "C 的说说", "A 的第二条", "B 的说说"]
    assert len([entry for entry in bot.log if entry[0] == "topic"]) == 3
    assert len(bot.sends) == 3 + 4  # one first message per topic, then each post once


def test_later_passes_read_new_posts_until_stored_ones_and_a_new_nickname_changes_no_topic(etm):
    qq = FakeQQ({"": ([A2], "c2"), "c2": ([A0], "")})
    bot = FakeBot()
    mirror = start(etm, bot, qq)
    drain(mirror)
    qq.calls.clear()

    renamed = [row(f"n{n}", 10001, "新昵称", 200 + n * 50, f"新的第 {n} 条") for n in (1, 2, 3)]
    qq.pages = {"": ([renamed[2], renamed[1]], "n2"), "n2": ([renamed[0], A2], "n3")}
    assert mirror.fetch_page()
    assert not mirror.send_next()  # the oldest new post is on the next page: nothing is sent before it is read
    drain(mirror)
    assert qq.calls == ["", "n2"]  # stopped at the page that reached the stored posts

    drain(mirror)
    assert qq.calls == ["", "n2", ""]  # the newest page already reaches them

    texts = [rich["html"] for _, _, _, rich, _ in bot.sends]
    assert [next(i for i, html in enumerate(texts) if f"新的第 {n} 条" in html) for n in (1, 2, 3)] == [3, 4, 5]
    (thread,) = [entry[1] for entry in bot.log if entry[0] == "topic"]
    assert all(entry[1] == thread for entry in bot.sends) and QzoneAuthor.get_by_id(10001).name == "昵称A"
    assert [entry[0] for entry in bot.log] == ["topic", "send", "pin"] + ["send"] * 5  # and no edit


@pytest.mark.parametrize("failure", [None, Failed("Return Code:100")], ids=["refused", "failed"])
def test_a_saved_page_that_keeps_failing_is_read_again_from_the_newest_post(etm, failure):
    qq = FakeQQ({"": ([A2], "c2"), "c2": ([A0], "")})
    drain(start(etm, FakeBot(), qq))
    new1, new2 = (row(f"n{n}", 10002, "昵称B", 300 + n, f"新的第 {n} 条") for n in (1, 2))
    qq.pages = {"": ([new2], "old")}
    assert start(etm, FakeBot(), qq).fetch_page()  # the process stops after this page

    qq.pages = {"": ([new2], "fresh"), "fresh": ([new1, A2], "")}  # the saved "old" is no longer known
    if failure:
        qq.pages["old"] = failure  # or the QQ client fails to read it
    qq.calls.clear()
    bot = FakeBot()
    mirror = start(etm, bot, qq)
    qq.online = False
    with pytest.raises(RuntimeError):  # a QQ client that is not logged in does not count
        mirror.fetch_page()
    qq.online = True
    for _ in range(mirror_module.MAX_REFUSALS):
        assert not mirror.fetch_page()
    drain(mirror)

    assert qq.calls == ["old"] * mirror_module.MAX_REFUSALS + ["", "fresh"]  # down to A2 again, not just to new2
    assert QzonePost.select().where(QzonePost.uin == 10002).count() == 2
    assert [n for *_, rich, _ in bot.sends for n in (1, 2) if f"新的第 {n} 条" in rich["html"]] == [1, 2]


@pytest.mark.parametrize("login", [{"code": -3000, "message": ""}, {"code": -1, "message": "请先登录"}])
def test_reading_goes_on_from_the_same_page_after_a_new_login(etm, login):
    bot, qq = FakeBot(), FakeQQ({"": ([A2], "c2"), "c2": ([A0], "")})
    mirror = start(etm, bot, qq)
    drain(mirror)
    qq.pages = {"": ([B3], "c3"), "c3": ([A2], "")}
    assert mirror.fetch_page()
    qq.calls.clear()
    asked = mirror_module.MAX_REFUSALS + 1  # a refused login does not give up the page
    qq.refusals = [login] * asked
    mirror.stopped = SimpleNamespace(wait=lambda delay: len(qq.calls) > asked)

    mirror.fetch_loop()
    assert qq.calls == ["c3"] * (asked + 1)
    run_send_loop(mirror)
    assert sent_texts(bot) == ["A 的第一条", "A 的第二条", "B 的说说"]


def test_a_pin_that_times_out_is_tried_again_before_the_post(etm):
    bot = FakeBot()
    bot.pin_errors = [TimedOut()]
    mirror = start(etm, bot, FakeQQ({"": ([A0], "")}))
    with pytest.raises(TimedOut):
        drain(mirror)
    drain(mirror)

    intro, post = bot.sends
    assert [entry[0] for entry in bot.log] == ["topic", "send", "pin", "send"] and ("pin", intro[2]) in bot.log
    assert "A 的第一条" in post[3]["html"]


def test_a_topic_has_the_qq_number_as_its_name_if_telegram_refuses_the_nickname(etm):
    blank = "\u200b"  # not removed by strip()
    qq = FakeQQ({"": ([A0, row("d1", 10004, blank, 1, "D 的第一条")], "")})
    bot = FakeBot()
    bot.refuse_names = {blank}
    drain(start(etm, bot, qq))
    qq.pages = {"": ([row("d2", 10004, blank, 60, "D 的第二条"), A0], "")}
    drain(start(etm, bot, qq))  # after a restart

    names = [(entry[0], entry[2]) for entry in bot.log if entry[0] in ("topic", "refused")]
    assert names == [("refused", blank), ("topic", "10004"), ("topic", "昵称A")]  # refused once, not with each post
    assert "<h3>10004</h3>" in bot.sends[0][3]["html"]
    assert len(bot.sends) == 2 + 3 and not QzonePost.select().where(QzonePost.message_id.is_null()).exists()


@pytest.mark.parametrize("refused", ["topic", "QQ：10001", "A 的第一条"], ids=["topic", "first message", "post"])
def test_the_next_post_is_sent_after_one_that_telegram_refuses(etm, monkeypatch, caplog, refused):
    answer_downloads(monkeypatch, {})
    bot = FakeBot()
    send = bot.do_api_request

    def request(endpoint, api_kwargs, **timeouts):
        if refused in api_kwargs["rich_message"]["html"]:
            raise BadRequest("Refused")
        return send(endpoint, api_kwargs, **timeouts)

    bot.do_api_request = request
    if refused == "topic":
        bot.refuse_names = {"昵称A", "10001"}
    mirror = start(etm, bot, FakeQQ({"": ([C1, A0], "")}))
    assert not mirror.fetch_page()
    run_send_loop(mirror)

    assert sent_texts(bot) == ["C 的说说"]
    first, second = QzonePost.select().order_by(QzonePost.time)
    assert (second.message_id, second.error) == (0, None)
    if refused == "A 的第一条":  # it is ETM's now, and ETM holds it although it has no files
        assert (first.message_id, first.error) == (0, None) and ("a0", True) in queued(etm.manager)
        return
    error = "Name must be non-empty" if refused == "topic" else "Refused"
    assert (first.message_id, first.error) == (None, error)
    line = f"QQ Zone post {first.id} cannot be sent, going on without it: {error}"
    assert warnings(caplog, "cannot be sent") == [line]


def test_repost_quotes_the_original_with_its_author_and_faces():
    original = {
        "cell_comm": {"appid": 311, "subid": 0, "time": 40, "ugckey": "10002_311_orig_"},
        "cell_userinfo": {"user": {"uin": 10002, "nickname": "原作者"}},
        "cell_id": {"cellid": "orig"},
        "cell_summary": {"summary": "：原文[em]e400867[/em][em]e401836[/em]"},
        "cell_pic": {"picdata": [picture(0), picture(1)], "uploadnum": 12},
    }
    post = row("r1", 10001, "昵称A", 60, "转发[em]e105[/em] @{uin:10009,nick:被提及者}//：中间的话", original=original)
    post["comm"].update(subid=5, orglikekey="http://user.qzone.qq.com/10002/mood/orig")

    html, media = render(post, FACES)
    assert html == (
        '<p>转发<tg-emoji emoji-id="5000">😢</tg-emoji> <b>＠被提及者</b>//：中间的话</p>'
        "<blockquote>原文😭[表情]<cite>原作者</cite></blockquote>"
        '<tg-media/><tg-media/><p><i>共 12 张照片，动态里只有前 2 张</i> <a href="https://user.qzone.qq.com/10002/mood/orig">查看原动态</a></p>'
    )
    assert [(item.id, item.kind, item.url) for item in media] == [
        ("o0", "photo", "https://m.qpic.cn/psc?/A/P0/b&ek=1&s=1"),
        ("o1", "photo", "https://m.qpic.cn/psc?/A/P1/b&ek=1&s=1"),
    ]

    hidden = {"cell_comm": {"appid": 311, "time": 0}, "cell_id": {"cellid": "x"}, "cell_summary": {"summary": "不可见"}}
    placeholder = row("r2", 10001, "昵称A", 70, original=hidden)
    placeholder["comm"]["orglikekey"] = "http://user.qzone.qq.com/10002/mood/x"
    assert render(placeholder, FACES)[0] == "<blockquote>不可见<cite>QQ 10002</cite></blockquote>"


@pytest.mark.parametrize("words", [None, "转发者的话"], ids=["no words", "own words"])
@pytest.mark.parametrize(
    "stand_in", ["功能内测中，内容暂不支持查看。", "抱歉，此转发动态暂时无法查看。"], ids=["in testing", "not viewable"]
)
def test_a_repost_whose_original_qq_does_not_hand_out_links_to_it(stand_in, words):
    hidden = {"cell_comm": {"appid": 311, "time": 0}, "cell_id": {"cellid": "x"}, "cell_summary": {"summary": stand_in}}
    post = row("r6", 10001, "昵称A", 60, words, original=hidden)
    post["comm"]["orglikekey"] = "http://user.qzone.qq.com/10002/mood/x"
    assert render(post, FACES, dated=True) == (
        "<p><code>1970-01-01 08:01:00</code></p>"
        + (f"<p>{words}</p>" if words else "")
        + "<blockquote><i>QQ 没有提供原动态的内容</i> "
        '<a href="https://user.qzone.qq.com/10002/mood/x">查看原动态</a><cite>QQ 10002</cite></blockquote>',
        [],
    )


def test_a_repost_of_an_original_without_text_or_pictures_shows_its_author_and_video():
    author_only = {
        "cell_comm": {"appid": 311, "subid": 0, "time": 40},
        "cell_id": {"cellid": "orig"},
        "cell_userinfo": {"user": {"uin": 10002, "nickname": "原作者"}},
    }
    assert render(row("r4", 10001, "昵称A", 60, original=author_only), FACES)[0] == (
        "<blockquote>[原动态没有可以显示的内容]<cite>原作者</cite></blockquote>"
    )
    video = author_only | {"cell_video": {"videourl": "https://photovideo.photo.qq.com/v.f20.mp4", "coverurl": {}}}
    html, media = render(row("r5", 10001, "昵称A", 60, original=video), FACES)
    assert html == "<blockquote>[视频]<cite>原作者</cite></blockquote><tg-media/>"
    assert [(item.id, item.kind, item.url) for item in media] == [("ov0", "video", video["cell_video"]["videourl"])]


def test_a_text_of_only_invisible_signs_counts_as_empty():
    blank, family = " \u202d \u202d\u200b", "👨\u200d👩\u200d👧"
    original = {"cell_userinfo": {"user": {"uin": 10002, "nickname": "原作者"}}, "cell_summary": {"summary": blank}}
    assert render(row("i1", 10001, "昵称A", 60, "转发", original=original), {})[0] == (
        "<p>转发</p><blockquote>[原动态没有可以显示的内容]<cite>原作者</cite></blockquote>"
    )
    original["cell_summary"]["summary"] = family
    assert render(row("i2", 10001, "昵称A", 60, original=original), {})[0] == (
        f"<blockquote>{family}<cite>原作者</cite></blockquote>"
    )
    assert render(row("i3", 10001, "昵称A", 60, blank), {})[0] == "<p><i>[这条动态没有可以显示的内容]</i></p>"
    card = {"title": blank, "summary": "简介", "actionturl": "https://m.q.qq.com/a/s/x"}
    assert render(row("i4", 10001, "昵称A", 60, cell_left_thumb=card), {})[0] == "<p>简介</p>"


def test_share_album_and_video_rows():
    card = {"title": "标题<1>", "summary": "1播放", "actionturl": "https://m.q.qq.com/a/s/x", "picdata": picture(0)}
    share = row("s1", 10001, "昵称A", 1, cell_left_thumb=card)
    assert render(share, {})[0] == (
        '<h3><a href="https://m.q.qq.com/a/s/x">标题&lt;1&gt;</a></h3><p>1播放</p><tg-media/>'
    )
    album = row("al", 10001, "昵称A", 1, "描述", 1, remark={"remark": "上传了1张照片到相册《册》"})
    assert render(album, {})[0] == "<p><i>上传了1张照片到相册《册》</i></p><p>描述</p><tg-media/>"
    video = row("v1", 10001, "昵称A", 1, "看", video={"videourl": "https://photovideo.photo.qq.com/v.f20.mp4"})
    html, media = render(video, {})
    assert html == "<p>看</p><tg-media/>" and media[0].kind == "video"


def test_pictures_that_cannot_be_downloaded_are_left_out_with_a_note(etm, monkeypatch, caplog):
    answer_downloads(monkeypatch, {picture(0)["photourl"]["1"]["url"]: ("image/jpeg", b"picture", 7)})
    bot = FakeBot()
    drain(start(etm, bot, FakeQQ({"": ([row("m1", 10001, "昵称A", 1, "两张图", 2)], "")})))

    intro, post = bot.sends
    assert "media" not in intro[3] and "<h3>昵称A</h3>" in intro[3]["html"]
    assert post[3]["media"] == [{"id": "p0", "media": {"type": "photo", "media": "attach://p0"}}]
    assert list(post[4]) == ["p0"] and post[4]["p0"].filename == "p0.jpg"
    assert post[3]["html"] == (
        '<p><code>1970-01-01 08:00:01</code></p><p>两张图</p><img src="tg://photo?id=p0"/>'
        "<p><i>[1 个图片或视频无法加载]</i></p>"
    )
    assert warnings(caplog, "is sent without")[-1] == "QQ Zone post 1 is sent without 1 of its 2 media files"


def test_what_a_link_gives_is_sent_as_a_video_only_if_it_is_one(etm, monkeypatch):
    own, quoted, announced_as_picture = [clip(number)["videodata"] for number in range(3)]
    original = {"cell_userinfo": {"user": {"uin": 10002, "nickname": "原作者"}}, "cell_video": quoted}
    rows = [
        row("v1", 10001, "昵称A", 1, "网页", video=own),
        row("v2", 10001, "昵称A", 2, "图片", original=original),
        row("v3", 10001, "昵称A", 3, "视频", video=announced_as_picture),
    ]
    page, image = b"<!DOCTYPE html><html></html>", png(1, 1)
    links = {
        own["videourl"]: ("text/html", page, len(page)),
        quoted["videourl"]: ("video/mp4", image, len(image)),
        announced_as_picture["videourl"]: ("image/heic", MP4, len(MP4)),
    }
    answer_downloads(monkeypatch, links)
    bot = FakeBot()
    drain(start(etm, bot, FakeQQ({"": (rows[::-1], "")})))

    posts = [(rich, files) for *_, rich, files in bot.sends[1:]]  # after the topic's first message
    assert [[file.input_file_content for file in files.values()] for _, files in posts] == [[], [], [MP4]]
    assert ["[1 个图片或视频无法加载]" in rich["html"] for rich, _ in posts] == [True, True, False]


def test_a_post_with_more_pictures_than_the_feed_links_to_it_in_qq_zone():
    post = row("m2", 10001, "昵称A", 1, "十二张", 9)
    post["pic"]["uploadnum"] = 12
    post["comm"]["curlikekey"] = "http://user.qzone.qq.com/10001/mood/m2"
    link = '<a href="https://user.qzone.qq.com/10001/mood/m2">查看原动态</a>'
    assert render(post, {})[0].endswith(f"<p><i>共 12 张照片，动态里只有前 9 张</i> {link}</p>")

    post["comm"]["curlikekey"] = "http://user.qzone.qq.com/10001/batchphoto/V1album/1700000000"  # an album upload
    link = '<a href="https://user.qzone.qq.com/10001/photo/V1album">查看原动态</a>'
    assert render(post, {})[0].endswith(f"<p><i>共 12 张照片，动态里只有前 9 张</i> {link}</p>")


def test_posts_sent_more_than_an_hour_late_start_with_their_time(etm):
    now = int(datetime.datetime.now().timestamp())
    late, on_time = row("l1", 10001, "昵称A", now - 3700, "晚了"), row("t1", 10002, "昵称B", now - 3500, "准时")
    qq = FakeQQ({"": ([A2, A0], "")})
    bot = FakeBot()
    mirror = start(etm, bot, qq)
    assert not mirror.fetch_page()  # the first read
    qq.pages = {"": ([on_time, late, A2], "")}  # a later read
    drain(mirror)

    texts = [rich["html"] for _, _, _, rich, _ in bot.sends if "<h3>" not in rich["html"]]
    beijing = datetime.timezone(datetime.timedelta(hours=8))
    assert texts == [
        "<p><code>1970-01-01 08:00:50</code></p><p>A 的第一条</p>",
        "<p><code>1970-01-01 08:03:20</code></p><p>A 的第二条</p>",
        f"<p><code>{datetime.datetime.fromtimestamp(now - 3700, beijing):%Y-%m-%d %H:%M:%S}</code></p><p>晚了</p>",
        "<p>准时</p>",
    ]


def test_a_dated_post_with_nothing_to_show_keeps_its_note():
    html = "<p><code>1970-01-01 08:00:01</code></p><p><i>[这条动态没有可以显示的内容]</i></p>"
    assert render(row("e1", 10001, "昵称A", 1), {}, dated=True) == (html, [])


def test_links_are_asked_for_with_the_headers_of_a_browser_and_without_the_login(etm, monkeypatch, server):
    asked, answer = [], urllib.request.urlopen

    def ask(request, timeout):
        asked.append(request)
        return answer(request, timeout)

    monkeypatch.setattr(urllib.request, "urlopen", ask)
    post = row("m1", 10001, "昵称A", 1, "两张图", 2)
    post["pic"]["picdata"][1]["photourl"]["1"]["url"] = "http://qqadapt.qpic.cn/P1"
    mirror = start(etm, FakeBot(), FakeQQ({"": ([post], "")}), saved=server.saved)
    drain(mirror)
    assert mirror.shared_post(10001, "m1")

    links = [request for request in asked if not request.full_url.startswith(server.saved.url)]
    # The avatar once; each picture for the message, and again to see whether its link still works
    assert sorted(request.type for request in links) == ["http"] * 2 + ["https"] * 3
    browser = {name.capitalize(): value for name, value in mirror_module.BROWSER_HEADERS.items()}
    without_https = {name: browser[name] for name in ("User-agent", "Accept-language")}
    for request in links:
        assert dict(request.header_items()) == (browser if request.type == "https" else without_https)


def test_saved_files_are_sent_in_place_of_those_from_the_links(etm, monkeypatch, server):
    video = {"videourl": "https://photovideo.photo.qq.com/v.f20.mp4"}
    original = {
        "cell_userinfo": {"user": {"uin": 10002, "nickname": "原作者"}},
        "cell_video": video,
        "cell_pic": {"picdata": [picture(0)]},
    }
    card = {"title": "标题", "picdata": picture(0)}
    rows = [
        row("v1", 10001, "昵称A", 1, "一张已保存", 2),
        row("v2", 10001, "昵称A", 2, "两个视频", video=video, original=original, cell_left_thumb=card),
    ]
    links = [picture(number)["photourl"]["1"]["url"] for number in (0, 1)]  # p0 is saved too
    answer_downloads(monkeypatch, dict.fromkeys(links, ("image/jpeg", b"linked", 6)))
    for number, name in ((0, "p0.jpg"), (1, "v0.mp4"), (1, "ov0.mp4"), (1, "c0.jpg"), (1, "o0.jpg")):
        saved(server.folder, rows[number], name).write_bytes(name.encode())
    bot = FakeBot()
    drain(start(etm, bot, FakeQQ({"": (rows[::-1], "")}), saved=server.saved))

    assert [{key: file.input_file_content for key, file in files.items()} for *_, files in bot.sends[1:]] == [
        {"p0": b"p0.jpg", "p1": b"linked"},
        {"v0": b"v0.mp4", "ov0": b"ov0.mp4", "c0": b"c0.jpg", "o0": b"o0.jpg"},
    ]
    assert not [rich for *_, rich, _ in bot.sends[1:] if "无法加载" in rich["html"]]


def test_saved_pictures_over_telegrams_limits_are_made_smaller_or_else_documents_below_the_others(etm, server):
    megabytes = 1024 * 1024
    files = [  # each of the first three over a limit is followed by one just within it
        png(1000, 9001),  # too long to be made smaller
        png(1000, 9000),
        png(2001, 100),
        png(2000, 100),
        gif(2).ljust(10 * megabytes + 1, b"\0"),  # a document although it moves
        gif(1).ljust(10 * megabytes, b"\0"),
        png(30, 20).ljust(20 * megabytes, b"\0"),  # only the smaller one leaves room for the last picture
        png(30, 20)[:50].ljust(10 * megabytes + 1, b"\0"),  # broken, so that it cannot be made smaller
    ]
    rows = [row("l1", 10001, "昵称A", 1, "八张", 8), row("l2", 10001, "昵称A", 2, "一张", 1)]
    for post, saved_files in zip(rows, (files, files[:1])):
        for number, data in enumerate(saved_files):
            saved(server.folder, post, f"p{number}.jpg").write_bytes(data)
    bot = FakeBot()
    mirror = start(etm, bot, FakeQQ({"": (rows[::-1], "")}), saved=server.saved)
    assert not mirror.fetch_page()
    drain(mirror)

    def photos(*numbers):
        return "".join(f'<img src="tg://photo?id=p{number}"/>' for number in numbers)

    def documents(*numbers):
        return "".join(f'<tg-document src="tg://document?id=p{number}"></tg-document>' for number in numbers)

    (many, uploads), (one, _) = [(rich, sent) for *_, rich, sent in bot.sends[1:]]
    assert many["html"].endswith(f"<tg-collage>{photos(1, 3, 5, 6)}</tg-collage>{documents(0, 2, 4, 7)}")
    assert [item["media"]["type"] for item in many["media"]] == ["photo"] * 4 + ["document"] * 4
    names = ["p0.png", "p1.jpg", "p2.png", "p3.jpg", "p4.gif", "p5.jpg", "p6.jpg", "p7.png"]
    assert sorted(file.filename for file in uploads.values()) == names
    sent = [uploads[name[:2]].input_file_content for name in names]
    smaller = Image.open(io.BytesIO(sent.pop(6)))
    assert (smaller.format, smaller.size) == ("JPEG", (30, 20))
    assert sent == files[:6] + files[7:]
    assert one["html"].endswith(f"<p>一张</p>{documents(0)}")


def test_a_saved_gif_that_moves_is_sent_as_an_animation_among_the_other_pictures(etm, server):
    small, webp = gif(2, width=20), io.BytesIO()  # Telegram takes neither as an animation
    Image.effect_noise((160, 120), 90).save(webp, "WEBP", save_all=True, append_images=[Image.new("L", (160, 120))])
    post, files = row("g1", 10001, "昵称A", 1, "动图", 4), [png(30, 20), gif(3), small, webp.getvalue()]
    for number, data in enumerate(files):
        saved(server.folder, post, f"p{number}.jpg").write_bytes(data)
    bot = FakeBot()
    drain(start(etm, bot, FakeQQ({"": ([post], "")}), saved=server.saved))

    _, _, _, rich, uploads = bot.sends[-1]
    assert rich["html"].endswith(
        '<tg-collage><img src="tg://photo?id=p0"/><video src="tg://video?id=p1"></video>'
        '<img src="tg://photo?id=p2"/><img src="tg://photo?id=p3"/></tg-collage>'
    )
    assert [item["media"]["type"] for item in rich["media"]] == ["photo", "animation", "photo", "photo"]
    assert [file.filename for file in uploads.values()] == ["p0.jpg", "p1.gif", "p2.jpg", "p3.jpg"]
    assert [file.input_file_content for file in uploads.values()] == files


def test_uploaded_videos_have_the_shape_and_length_the_feed_gives(etm, server):
    def video(number, width, height, milliseconds):
        cover = {"1": {"url": "https://photovideo.photo.qq.com/cover.jpg", "width": width, "height": height}}
        return clip(number)["videodata"] | {"coverurl": cover, "videotime": milliseconds}

    author = {"user": {"uin": 10002, "nickname": "原作者"}}
    pictures = [picture(1) | {"videodata": video(1, 480, 852, 61_499)}, picture(2)]
    original = {"cell_userinfo": author, "cell_video": video(2, 0, 0, 0)}
    post = row("v1", 10001, "昵称A", 1, video=video(0, 1280, 720, 1_500), pic={"picdata": pictures}, original=original)
    for name in ("v0.mp4", "p0.mp4", "ov0.mp4"):
        saved(server.folder, post, name).write_bytes(b"video")
    bot = FakeBot()
    drain(start(etm, bot, FakeQQ({"": ([post], "")}), saved=server.saved))

    media = {item["id"]: item["media"] for item in bot.sends[-1][3]["media"]}
    assert media.pop("p1")["type"] == "photo"
    assert media == {
        "v0": {"type": "video", "media": "attach://v0", "width": 1280, "height": 720, "duration": 2},
        "p0": {"type": "video", "media": "attach://p0", "width": 480, "height": 852, "duration": 61},
        "ov0": {"type": "video", "media": "attach://ov0"},  # the feed does not know them
    }


@pytest.mark.parametrize("trouble", [503, 404, "silent", "cut", "login"])
def test_posts_wait_while_the_server_of_saved_files_does_not_give_them(etm, monkeypatch, server, caplog, trouble):
    post = row("w1", 10001, "昵称A", 1, "要发送", 1)
    answer_downloads(monkeypatch, {picture(0)["photourl"]["1"]["url"]: ("image/jpeg", b"linked", 6)})  # works too
    saved(server.folder, post, "p0.jpg").write_bytes(b"saved")
    bot = FakeBot()
    mirror = start(etm, bot, FakeQQ({"": ([post], "")}), saved=server.saved)
    assert not mirror.fetch_page()
    password = Path(server.saved.password_file)
    if trouble == "login":
        password.write_text("wrong")
    else:
        server.trouble = trouble
    tries = []

    def wait(delay):
        if delay == mirror_module.ERROR_DELAY:
            tries.append(delay)
            assert len(tries) < 10, "the post still waits"
        if len(tries) == 9:  # the server is back
            server.trouble = None
            password.write_text("secret\n")
        return delay == mirror_module.IDLE_DELAY

    mirror.stopped = SimpleNamespace(wait=wait)
    mirror.send_loop()
    settle(etm.manager)

    assert len(tries) == 9
    assert [entry[0] for entry in bot.log] == ["topic", "send", "pin", "send"]
    assert bot.sends[-1][4]["p0"].input_file_content == b"saved"
    assert not QzonePost.select().where(QzonePost.error.is_null(False)).exists()
    assert not [text for text in ("someone", "secret", "wrong", "127.0.0.1") if text in caplog.text]


def test_a_post_that_etm_does_not_take_waits_and_nothing_is_left_of_its_files(etm, monkeypatch, server):
    post = row("k1", 11, "昵称", 1, "两张图", 2)
    person(11)
    for name in ("p0.jpg", "p1.jpg"):
        saved(server.folder, post, name).write_bytes(b"picture")
    copies, seen, create = [], [], tempfile.TemporaryFile

    def temporary_file():
        copies.append(create())
        return copies[-1]

    monkeypatch.setattr(mirror_module, "TemporaryFile", temporary_file)
    bot = FakeBot()
    mirror = start(etm, bot, FakeQQ({"": ([post, *posts(11, 2)], "")}), saved=server.saved)
    assert not mirror.fetch_page()
    take = etm.manager._enqueue_requests

    def enqueue(*args, **kwargs):
        assert not list(server.copies.iterdir())  # a kill now would leave nothing
        seen.append([copy.closed for copy in copies])
        if len(seen) == 1:
            raise QueueEnqueueError("Unable to commit queued Telegram call.")  # e.g. the disk is full
        return take(*args, **kwargs)

    etm.manager._enqueue_requests = enqueue
    run_send_loop(mirror)
    assert seen == [[False, False], [True, True, False, False], [True] * 4]
    assert sent_by(bot) == [("k1", 1), ("p2", 1)] and len(bot.sends[0][4]) == 2


def test_videos_among_the_pictures_are_sent_as_videos_or_else_noted_as_missing(etm, monkeypatch, server, caplog):
    def quoted(number):
        return {
            "cell_userinfo": {"user": {"uin": 10002, "nickname": "原作者"}},
            "cell_pic": {"picdata": [clip(number)]},
        }

    rows = [
        row("s1", 10001, "昵称A", 1, "已保存", pic={"picdata": [clip(1), picture(2), clip(3)]}),
        row("s2", 10001, "昵称A", 2, "太大", pic={"picdata": [clip(4), clip(5)]}, video=clip(8)["videodata"]),
        row("s3", 10001, "昵称A", 3, original=quoted(6)),
        row("s4", 10001, "昵称A", 4, original=quoted(7)),
    ]
    links = {picture(number)["photourl"]["1"]["url"]: ("image/jpeg", b"%d" % number, 1) for number in (2, 4)}
    links["https://photovideo.photo.qq.com/6.f20.mp4"] = ("video/mp4", MP4, len(MP4))
    answer_downloads(monkeypatch, links)
    monkeypatch.setattr(Mirror, "max_upload", 13, raising=False)
    bot = FakeBot()
    mirror = start(etm, bot, FakeQQ({"": (rows[::-1], "")}), saved=server.saved)
    assert not mirror.fetch_page()
    for time, name, data in (
        (1, "p0.mp4", b"one"),
        (1, "p2.mp4", b"three"),
        (2, "p0.mp4", b"large"),
        (2, "p1.mp4", b"larger"),
        (2, "v0.mp4", b"own"),
    ):
        saved(server.folder, rows[time - 1], name).write_bytes(data)
    drain(mirror)

    posts = [(rich, files) for _, _, _, rich, files in bot.sends[1:]]  # after the topic's first message
    kinds = [[item["media"]["type"] for item in rich.get("media", [])] for rich, _ in posts]
    assert kinds == [["video", "photo", "video"], ["video", "video"], ["video"], []]
    assert [{key: file.input_file_content for key, file in files.items()} for _, files in posts] == [
        {"p0": b"one", "p1": b"2", "p2": b"three"},
        {"v0": b"own", "p0": b"large"},  # p1 is too large with the other videos
        {"o0": MP4},  # not saved, but its link works
        {},
    ]
    note = "<p><i>[1 个图片或视频无法加载]</i></p>"
    assert [note in rich["html"] for rich, _ in posts] == [False, True, False, True]
    assert [rich["html"].split("</p>", 1)[1] for rich, _ in posts[2:]] == [  # after the time
        '<blockquote>[视频]<cite>原作者</cite></blockquote><video src="tg://video?id=o0"></video>',
        f"<blockquote>[视频]<cite>原作者</cite></blockquote>{note}",  # to be had from nowhere
    ]
    ids = [post.id for post in QzonePost.select().order_by(QzonePost.time)]
    assert warnings(caplog, "is sent without")[1:] == [  # after that of the topic's first message
        f"QQ Zone post {ids[1]} is sent without 1 of its 3 media files",
        f"QQ Zone post {ids[3]} is sent without 1 of its 1 media files",
    ]


@pytest.mark.parametrize("step", ["first message", "post", "no answer"])
def test_efb_stops_after_the_step_under_way_is_saved(etm, monkeypatch, tmp_path, step):
    bot, qq = FakeBot(), FakeQQ({"": ([A2, A0], "")})
    start(etm, bot, qq)
    if step == "post":  # ETM has it, but it is not marked yet
        under_way, go_on, take = threading.Event(), threading.Event(), etm.manager._enqueue_requests

        def enqueue(requests, db_log_context=None):
            answer = take(requests, db_log_context=db_log_context)
            if db_log_context:
                under_way.set()
                assert go_on.wait(5)
            return answer

        etm.manager._enqueue_requests = enqueue
    else:  # Telegram has it, but its answer is not here yet
        under_way, go_on = hold(bot)
    marks = []

    def stop_etm():
        marks.extend(post.message_id for post in QzonePost.select().order_by(QzonePost.time))
        etm.manager.stop()

    master = Mock(spec=MasterChannel, bot_manager=etm.manager, stop_polling=stop_etm)
    monkeypatch.setattr(coordinator, "master", master, raising=False)
    monkeypatch.setattr(coordinator, "slaves", {"milkice.qq": SimpleNamespace(QQClient=qq)})
    monkeypatch.setattr(efb, "exit_event", threading.Event())
    monkeypatch.setattr(efb, "signal_call_counter", 0)
    monkeypatch.setattr(mirror_module, "START_DELAY", 0)
    monkeypatch.setattr(mirror_module, "IDLE_DELAY", 0.01)
    monkeypatch.setattr(mirror_module, "STOP_WAIT", 0.1 if step == "no answer" else 3)
    monkeypatch.setenv("EFB_DATA_PATH", str(tmp_path))
    utils.get_config_path("qzone.mirror").write_text(
        f"chat: {CHAT}\nsaved_url: http://nas.example/dav\nsaved_user: someone\nsaved_password_file: /password\n"
    )
    mirror = QzoneMirrorMiddleware().mirror
    assert mirror.saved == Saved("http://nas.example/dav", "someone", "/password")
    mirror.saved = None
    assert under_way.wait(5)
    if step != "no answer":
        threading.Timer(0.2, go_on.set).start()
    begin = monotonic()
    efb.stop_gracefully()  # on SIGTERM
    assert monotonic() - begin < 2
    go_on.set()
    assert marks == [None if step == "no answer" else 0, None]  # when ETM is stopped

    drain(start(etm, bot, qq))  # after the restart
    assert sent_texts(bot) == ["A 的第一条", "A 的第二条"]
    if step != "no answer":
        assert [entry[0] for entry in bot.log] == ["topic", "send", "pin", "send", "send"]


@pytest.mark.parametrize("local", [True, False], ids=["local", "Telegram's own"])
def test_a_saved_video_of_more_than_50_mb_is_sent_through_a_local_bot_api_server(etm, monkeypatch, server, local):
    answer_downloads(monkeypatch, {})  # the link has expired
    video = {"videourl": "https://photovideo.photo.qq.com/v.f20.mp4"}
    bot = FakeBot()
    bot.local = local
    post = row("v1", 10001, "昵称A", 1, "大视频", 1, video=video)
    mirror = start(etm, bot, FakeQQ({"": ([post], "")}), saved=server.saved)
    assert not mirror.fetch_page()
    size = 51 * 1024 * 1024
    with saved(server.folder, post, "v0.mp4").open("wb") as file:
        file.truncate(size)
    saved(server.folder, post, "p0.jpg").write_bytes(b"picture")
    drain(mirror)

    _, _, _, rich, files = bot.sends[-1]
    sizes = [size, 7] if local else [7]
    assert [len(file.input_file_content) for file in files.values()] == sizes
    assert ("无法加载" in rich["html"]) == (not local)
    assert bot.timeouts == (transfer_timeout(120, sum(sizes), 10),) * 2


def person(number: int) -> None:
    """A person who has their topic."""
    QzoneAuthor.create(uin=number, name="昵称", thread_id=number, intro_id=1, pinned=True)


def posts(uin: int, *times: int) -> list[dict]:
    return [row(f"p{time}", uin, "昵称", time, "说说") for time in times]


def test_etm_has_a_post_under_its_key_in_its_queue_and_after_a_restart_in_its_message_log(etm, monkeypatch):
    bot = FakeBot()
    person(11)
    mirror = start(etm, bot, qq := FakeQQ({"": (posts(11, 1), "")}))
    assert not mirror.fetch_page()
    monkeypatch.setattr(Manager, "paused", True)
    assert mirror.send_next() and queued(etm.manager) == [("p1", False)]
    post = QzonePost.get()
    assert (post.message_id, post.dated, post.error) == (0, True, None)
    queue, columns = etm.manager._outbound_queue, "priority, operation, slave_id, required_sender_bot_id"
    with queue._lock:
        rows = queue.connection.execute(f"SELECT {columns} FROM outbound_queue").fetchall()
    assert rows == [(0, "send_message", "qzone.mirror 11", None)]
    Manager.paused = False
    drain(start(etm, bot, qq))  # after a restart ETM sends it, and the plugin does not hand it over again
    (log,) = MsgLog.select().where(MsgLog.slave_origin_uid == "qzone.mirror 11")
    assert (log.slave_message_id, log.master_msg_id) == (post.key, f"{CHAT}.{bot.sends[0][2]}")
    assert len(bot.sends) == 1 and bot.sends[0][3].keys() == {"html"}  # a rich message without files
    # /rm and /react read the message back from the log
    chats = ChatObjectCacheManager(SimpleNamespace(db=etm.db, channel_id="blueset.telegram", flag=lambda _: None))
    restored = log.build_etm_msg(chats, recur=False)
    assert (restored.chat.uid, restored.author.uid) == ("11", "11")


def test_a_topic_that_takes_longer_than_etm_waits_for_it_is_made_once(etm, monkeypatch):
    monkeypatch.setattr(Manager, "BLOCKING_SEND_TIMEOUT", 0.1)
    bot = FakeBot()
    create = bot.create_forum_topic
    bot.create_forum_topic = wraps(create)(lambda *args, **kwargs: sleep(0.5) or create(*args, **kwargs))
    drain(start(etm, bot, FakeQQ({"": ([A0], "")})))
    assert [entry[0] for entry in bot.log] == ["topic", "send", "pin", "send"]


def test_the_saved_files_of_a_post_are_fetched_four_at_a_time(etm, monkeypatch, server):
    post = row("p1", 11, "昵称", 1, "九张图", 9)
    for number in range(9):
        saved(server.folder, post, f"p{number}.jpg").write_bytes(b"%d" % number)
    four, running, most, fetch = threading.Barrier(4), [], [], Saved.open

    def fetch_together(self, name, start=None):
        running.append(name)
        most.append(len(running))
        if "-p8." not in name:
            four.wait(5)
        answer = fetch(self, name, start)
        running.remove(name)
        return answer

    monkeypatch.setattr(Saved, "open", fetch_together)
    bot = FakeBot()
    drain(start(etm, bot, FakeQQ({"": ([post], "")}), saved=server.saved))

    assert max(most) == 4 and len(most) == 9
    files = {name: file.input_file_content for name, file in bot.sends[-1][-1].items()}
    assert files == {f"p{number}": b"%d" % number for number in range(9)}


@pytest.mark.parametrize(
    ("trouble", "tries", "others"),
    [
        (None, 0, 0),
        ("cut", 1, 0),
        (503, 1, 1),
        ("moved", 0, 1),
        ("short", 0, 1),
        ("changed", 1, 0),
        ("emptied", 1, 1),
        (416, 1, 1),
        ("no parts", 0, 5),
    ],
)
def test_large_saved_files_are_fetched_in_parts(etm, monkeypatch, server, trouble, tries, others):
    """After a part that fails, or a file that changes meanwhile, the post waits and is tried again. A file of which the
    server gives another part than the one asked for is fetched in one piece. ``others`` counts the server's answers
    that are not parts."""
    monkeypatch.setattr(mirror_module, "PART", 1000)
    post = row("g1", 11, "昵称", 1, "五张图", 5)
    files = {f"p{number}": random.Random(number).randbytes(9000 + number) for number in range(5)}
    for name, data in files.items():
        saved(server.folder, post, f"{name}.jpg").write_bytes(data)
    server.part_trouble = trouble
    waits, bot = [], FakeBot()
    mirror = start(etm, bot, FakeQQ({"": ([post], "")}), saved=server.saved)
    assert not mirror.fetch_page()
    mirror.stopped = SimpleNamespace(wait=lambda delay: waits.append(delay) or delay == mirror_module.IDLE_DELAY)
    mirror.send_loop()
    settle(etm.manager)

    assert {name: file.input_file_content for name, file in bot.sends[-1][-1].items()} == files
    assert waits.count(mirror_module.ERROR_DELAY) == tries
    assert server.asked - server.parts == others
    assert server.most <= mirror_module.CONNECTIONS
    assert (server.most > mirror_module.FETCHES) == (server.parts > 0)


def test_of_a_saved_file_too_large_to_upload_only_the_first_part_is_asked_for(etm, monkeypatch, server):
    monkeypatch.setattr(mirror_module, "PART", 1000)
    monkeypatch.setattr(Mirror, "max_upload", 8999, raising=False)
    post = row("g1", 11, "昵称", 1, "一张图", 1)
    saved(server.folder, post, "p0.jpg").write_bytes(bytes(9000))
    bot = FakeBot()
    drain(start(etm, bot, FakeQQ({"": ([post], "")}), saved=server.saved))

    assert bot.sends[-1][-1]["p0"].input_file_content != bytes(9000)  # from its link
    assert server.asked == 1


def test_a_new_topic_is_saved_and_gets_its_first_message_10_seconds_later(etm, monkeypatch):
    bot, waits = FakeBot(), []

    def wait(seconds):
        waits.append((seconds, [entry[0] for entry in bot.log], QzoneAuthor.select().count()))

    monkeypatch.setattr(mirror_module, "TOPIC_GAP", 10)
    monkeypatch.setattr(mirror_module, "time", SimpleNamespace(time=lambda: 0, sleep=wait))
    drain(start(etm, bot, FakeQQ({"": ([A2, A0], "")})))
    assert waits == [(10, ["topic"], 1)] and len(bot.sends) == 3


def test_a_persons_posts_arrive_in_order_whichever_bot_sends_them(etm, monkeypatch, server):
    main, other, record = FakeBot(), FakeBot(), AuxiliaryBot("2:token")
    other.me, other.ids, other.log, other.senders = SimpleNamespace(id=2), main.ids, main.log, main.senders
    record.bot_id, record.bot, record._rate_limiter = 2, other, NoLimits()
    record.update_membership(CHAT, True)
    main.records = [record]
    person(11)
    person(12)
    video = {"videourl": "https://photovideo.photo.qq.com/v.f20.mp4"}
    rows = [
        row("p1", 11, "昵称", 1, "长视频", video=video),
        *posts(12, 2),
        *posts(11, 3),
        row("p4", 11, "昵称", 4, "动图", 9),
        row("p5", 11, "昵称", 5, "被拒"),
        *posts(12, 6),
        row("p7", 11, "昵称", 7, "动图", 1),
        *posts(11, 8, 9),
    ]
    saved(server.folder, rows[0], "v0.mp4").write_bytes(bytes(3_000_000))
    for number in range(9):
        saved(server.folder, rows[3], f"p{number}.jpg").write_bytes(gif(2))
    saved(server.folder, rows[6], "p0.jpg").write_bytes(gif(2))
    # Telegram takes only so many GIFs from a bot: the main bot has to wait for long, and then the other one too
    floods = {main: [RetryAfter(300)], other: [RetryAfter(1)]}

    def slowly(bot, send):
        def request(endpoint, api_kwargs, **timeouts):
            html = api_kwargs["rich_message"]["html"]
            if "被拒" in html:
                raise BadRequest("Refused")
            if "动图" in html and floods[bot]:
                raise floods[bot].pop()
            answer = send(endpoint, api_kwargs, **timeouts)
            sleep(sum(len(file.input_file_content) for file in main.sends[-1][4].values()) / 10_000_000)
            return answer

        return request

    for bot in (main, other):
        bot.do_api_request = slowly(bot, bot.do_api_request)
    mirror, handed = start(etm, main, FakeQQ({"": (rows[::-1], "")}), saved=server.saved), []
    take = etm.manager._enqueue_requests

    def enqueue(requests, db_log_context):
        handed.append(db_log_context.etm_msg.uid.split("_")[2])
        return take(requests, db_log_context=db_log_context)

    etm.manager._enqueue_requests = enqueue
    assert not mirror.fetch_page()
    with sending(mirror, monkeypatch):
        until(lambda: len(handed) == 9)
        assert len(sent_by(main)) < 7  # nobody waited for an answer
        settle(etm.manager)

    assert handed == [f"p{number}" for number in range(1, 10)]
    arrived = [("p1", 1), ("p3", 1), ("p4", 2), ("p7", 2), ("p8", 2), ("p9", 2)]  # ETM stays with the other bot
    assert [entry for entry in sent_by(main) if entry[0] not in ("p2", "p6")] == arrived
    assert queued(etm.manager) == [("p5", True)] and floods == {main: [], other: []}


def test_a_marked_post_is_kept_back_until_the_mark_is_gone(etm, monkeypatch):
    bot, mark = FakeBot(), QzonePost.update(error="paused")
    person(11)
    mirror = start(etm, bot, FakeQQ({"": (posts(11, 1, 2, 3), "")}))
    assert not mirror.fetch_page()
    mark.where(QzonePost.time == 1).execute()
    build = mirror_module.render
    monkeypatch.setattr(mirror_module, "render", lambda *args, **kw: mark.execute() and build(*args, **kw))
    drain(mirror)  # the others are marked while the second one is under way
    found = {post.time: (post.message_id, post.error) for post in QzonePost.select()}
    assert found == {1: (None, "paused"), 2: (0, "paused"), 3: (None, "paused")}
    monkeypatch.setattr(mirror_module, "render", build)
    QzonePost.update(error=None).execute()
    drain(mirror)
    assert sent_by(bot) == [("p2", 1), ("p1", 1), ("p3", 1)]


def test_a_post_marked_for_an_edit_has_its_message_written_anew_by_the_bot_that_sent_it(
    etm, monkeypatch, server, caplog
):
    main, other, record = FakeBot(), FakeBot(), AuxiliaryBot("2:token")
    other.me, other.ids, other.log, other.senders = SimpleNamespace(id=2), main.ids, main.log, main.senders
    record.bot_id, record.bot, record._rate_limiter = 2, other, NoLimits()
    record.update_membership(CHAT, True)
    main.records = [record]
    send, floods = main.do_api_request, [RetryAfter(300)]  # so that the other bot sends the first post

    def flooded(endpoint, api_kwargs, **timeouts):
        if floods:
            raise floods.pop()
        return send(endpoint, api_kwargs, **timeouts)

    main.do_api_request = flooded
    person(11)
    rows = [row("p1", 11, "昵称", 1, "图", 2), *posts(11, 2)]
    mirror = start(etm, main, qq := FakeQQ({"": (rows[::-1], "")}), saved=server.saved)
    answer_downloads(monkeypatch, {})  # no link gives a picture any more
    drain(mirror)
    message = main.sends[0][2]
    assert "2 个图片或视频无法加载" in main.sends[0][3]["html"] and main.senders[message] == 2

    for number in range(2):
        saved(server.folder, rows[0], f"p{number}.jpg").write_bytes(png(10, 10))
    logged = MsgLog.get(MsgLog.slave_message_id == rows[0]["comm"]["ugckey"])
    earlier = logged.__data__ | {"master_msg_id": f"{CHAT}.5", "time": datetime.datetime(2020, 1, 1)}
    MsgLog.create(**earlier)  # from a first sending of the post, whose message is gone
    QzonePost.update(message_id=mirror_module.EDIT).execute()
    MsgLog.delete().where(MsgLog.slave_message_id == rows[1]["comm"]["ugckey"]).execute()  # ETM does not know this one
    mirror = start(etm, main, qq, saved=server.saved)
    with monkeypatch.context() as patch:
        patch.setattr(etm.manager, "_enqueue_requests", Mock(side_effect=QueueEnqueueError("no room")))
        with pytest.raises(QueueEnqueueError):
            mirror.send_next()
    assert QzonePost.get(QzonePost.time == 1).message_id == mirror_module.EDIT  # ETM has not taken it
    drain(mirror)

    (edit,) = [entry for entry in main.log if entry[0] == "edit"]
    assert edit[1] == message and main.senders[message] == 2 and len(main.sends) == 2
    assert edit[2]["html"].startswith("<p><code>") and "无法加载" not in edit[2]["html"]  # dated as when it was sent
    assert edit[3].keys() == {"p0", "p1"}
    assert [(post.message_id, post.dated) for post in QzonePost.select().order_by(QzonePost.time)] == [(0, True)] * 2
    logs = MsgLog.select().where(MsgLog.slave_origin_uid == "qzone.mirror 11").order_by(MsgLog.time)
    assert [(log.master_msg_id, log.sender_bot_id) for log in logs] == [(f"{CHAT}.5", "2"), (f"{CHAT}.{message}", "2")]
    lost = QzonePost.get(QzonePost.time == 2)
    assert f"QQ Zone post {lost.id} cannot be edited: ETM's log has no message of it" in caplog.text


def page(post: dict) -> dict:
    """The post as its public page has it."""
    return {f"cell_{name}": part for name, part in post.items()}


def test_a_shared_post_is_sent_once_and_only_when_the_feed_gives_it(etm):
    bot, qq = FakeBot(), FakeQQ({"": ([A0], "")})
    mirror = start(etm, bot, qq)
    drain(mirror)
    mirror.keep_shared_post(page(row("b3", 10002, "昵称B", 301, "分享的文字")))
    assert not mirror.send_next()
    QzonePost.update(error="paused").where(QzonePost.source == "share").execute()  # as if new posts were held then

    qq.pages = {"": ([B3, A2], "c2"), "c2": ([C1, A0], "")}
    drain(mirror)  # goes on to the second page, although the shared post is newer than all of the first
    assert sent_texts(bot) == ["A 的第一条", "C 的说说", "A 的第二条", "B 的说说"]
    assert [(post.time, post.source) for post in QzonePost.select().where(QzonePost.uin == 10002)] == [(300, "feed")]


def test_a_post_that_cannot_be_rendered_is_left_out(etm, caplog):
    bot = FakeBot()
    broken = row("b1", 11, "昵称", 1, summary="not what the feed gives")
    mirror = start(etm, bot, FakeQQ({"": ([*posts(11, 2), broken], "")}))
    assert not mirror.fetch_page()
    run_send_loop(mirror)
    first = QzonePost.get(QzonePost.time == 1)
    assert first.message_id is None and sent_by(bot) == [("p2", 1)]
    line = f"QQ Zone post {first.id} cannot be sent, going on without it: {first.error}"
    assert warnings(caplog, "QQ Zone") == [line] and first.error.startswith("AttributeError(")


def test_posts_go_on_if_nobody_knows_whether_the_first_message_arrived(etm, caplog):
    bot, qq, tries = FakeBot(), FakeQQ({"": (posts(11, 1), "")}), []
    send = bot.do_api_request

    def request(endpoint, api_kwargs, **timeouts):
        if "QQ：11" in api_kwargs["rich_message"]["html"]:
            tries.append(endpoint)
            raise TimedOut from ReadTimeout("")
        return send(endpoint, api_kwargs, **timeouts)

    bot.do_api_request = request
    drain(start(etm, bot, qq))
    assert sent_by(bot) == [("p1", 1)] and len(tries) == 2  # ETM's own second try
    ((_, thread, _),) = [entry for entry in bot.log if entry[0] == "topic"]
    assert len(warnings(caplog, "QQ Zone")) == 1
    assert warnings(caplog, "QQ Zone")[0].startswith(f"QQ Zone first message of topic {thread}: ")

    qq.pages = {"": ([row("p2", 11, "新昵称", 2, "说说"), *posts(11, 1)], "")}
    drain(start(etm, bot, qq))  # after a restart, with a new nickname
    assert [entry[0] for entry in bot.log] == ["topic", "send", "send"] and len(tries) == 2


@pytest.fixture
def middleware(etm, monkeypatch, tmp_path, server):
    """The plugin as EFB loads it, set to the server of saved files. It neither reads the feed nor sends."""
    monkeypatch.setattr(Mirror, "run", lambda self: None)
    monkeypatch.setattr(coordinator, "master", Mock(spec=MasterChannel, bot_manager=None), raising=False)
    monkeypatch.setenv("EFB_DATA_PATH", str(tmp_path))
    login = f"saved_user: {server.saved.user}\nsaved_password_file: {server.saved.password_file}\n"
    utils.get_config_path("qzone.mirror").write_text(f"chat: {CHAT}\nsaved_url: {server.saved.url}\n{login}")
    return QzoneMirrorMiddleware()


SIZED = {"photourl": {"1": {"url": "https://m.qpic.cn/psc?/A/P6/b", "width": 640, "height": 480}}}
FACES_TEXT = "原文" + "[em]e105[/em]" * 40  # over 500 characters, but far fewer that show
ORIGINAL = {
    "cell_userinfo": {"user": {"uin": 10002, "nickname": "原作者"}},
    "cell_summary": {"summary": f"：{FACES_TEXT}", "hasmore": 0},
    "cell_pic": {"picdata": [clip(5), SIZED], "uploadnum": 2},
}


def test_a_stored_post_is_given_in_the_shape_of_its_page_with_the_addresses_of_its_saved_files(
    middleware, monkeypatch, server
):
    monkeypatch.setattr(mirror_module, "STANDINS", {8: hashlib.sha256(b"stand-in").hexdigest()})
    post = row("e1", 10001, "昵称A", 1, "转发", 4, video=clip(4)["videodata"], original=ORIGINAL)
    Mirror.store([post])
    QzonePost.update(error="paused").execute()  # whether it is to be sent does not matter
    address = {}
    files = {"v0.mp4": b"video", "p0.jpg": b"picture", "p1.jpg": b"stand-in", "p2.jpg": b"as large", "o0.mp4": b"clip"}
    for name, data in files.items():
        file = saved(server.folder, post, name)
        file.write_bytes(data)
        address[name] = f"{server.saved.url}/{file.parent.name}/{file.name}"

    pictures, quoted = [picture(number) for number in range(4)], clip(5)
    pictures[0]["photourl"]["1"]["url"] = address["p0.jpg"]
    pictures[2]["photourl"]["1"]["url"] = address["p2.jpg"]
    quoted["videodata"]["videourl"] = address["o0.mp4"]
    assert middleware.shared_post(10001, "e1") == {
        "cell_comm": post["comm"],
        "cell_userinfo": post["userinfo"],
        "cell_id": post["id"],
        "cell_summary": post["summary"],
        "cell_pic": {"picdata": pictures, "uploadnum": 4},
        "cell_video": {"videourl": address["v0.mp4"]},
        "cell_original": ORIGINAL
        | {"cell_summary": {"summary": FACES_TEXT, "hasmore": 0}}
        | {"cell_pic": {"picdata": [quoted, SIZED], "uploadnum": 2}},
    }


MISSING = {
    "text": {"summary": {"summary": "开头", "hasmore": 1}},
    "pictures": {"pic": {"picdata": [picture(0)], "uploadnum": 2}},
    "a picture's link": {"pic": {"picdata": [{"photourl": {}}], "uploadnum": 1}},
    "original": {"original": None, "comm": A0["comm"] | {"ugckey": "10001_311_cut_", "orglikekey": "x"}},
    "its author": {"original": {"cell_summary": ORIGINAL["cell_summary"]}},
    "its content": {"original": {"cell_userinfo": ORIGINAL["cell_userinfo"]}},
    "its text": {"original": ORIGINAL | {"cell_summary": {"summary": "：抱歉，此转发动态暂时无法查看。"}}},
    "its text's end": {"original": ORIGINAL | {"cell_summary": {"summary": "：" + "字" * 490, "hasmore": 0}}},
    "its pictures": {"original": ORIGINAL | {"cell_pic": {"picdata": [SIZED], "uploadnum": 2}}},
    "its video, but for a still": {"original": ORIGINAL | {"cell_pic": {"picdata": [picture(0)], "uploadnum": 1}}},
    "its video's link": {"original": ORIGINAL | {"cell_video": {"coverurl": {}}}},
}


@pytest.mark.parametrize("missing", MISSING.values(), ids=MISSING)
def test_a_stored_post_that_is_not_whole_is_not_given(middleware, missing):
    both = [row(cell, 10001, "昵称A", 1, "转发", 1, original=ORIGINAL) for cell in ("whole", "cut")]
    Mirror.store([both[0], both[1] | missing])
    assert middleware.shared_post(10001, "whole")
    assert middleware.shared_post(10001, "cut") is None
    assert middleware.shared_post(10001, "unknown") is None


def test_an_empty_original_is_left_out_if_it_is_the_post_itself(middleware):
    own = {"curlikekey": "own", "orglikekey": "own"}
    originals = {
        "plain": {"cell_comm": own},
        "repost": {"cell_comm": own | {"orglikekey": "other"}},
        "with an author": {"cell_comm": own, "cell_userinfo": ORIGINAL["cell_userinfo"]},
    }
    posts = [row(cell, 10001, "昵称A", 1, "说说", original=original) for cell, original in originals.items()]
    for post in posts:
        post["comm"] |= own
    Mirror.store(posts)
    assert "cell_original" not in middleware.shared_post(10001, "plain")
    assert middleware.shared_post(10001, "repost") is None
    assert middleware.shared_post(10001, "with an author") is None


@pytest.mark.parametrize(
    "answer",
    [None, ("image/jpeg", b"stand-in", 8), ("image/gif\r\nretcode: -899", b"unknown", 7)],
    ids=["dead link", "stand-in", "marked by QQ"],
)
def test_a_stored_post_is_not_given_if_a_file_is_neither_saved_nor_at_its_link(middleware, monkeypatch, answer):
    monkeypatch.setattr(mirror_module, "STANDINS", {8: hashlib.sha256(b"stand-in").hexdigest()})
    Mirror.store([row("e1", 10001, "昵称A", 1, "图", 1)])
    assert middleware.shared_post(10001, "e1")
    link = picture(0)["photourl"]["1"]["url"]
    answer_downloads(monkeypatch, {link: answer} if answer else {})
    assert middleware.shared_post(10001, "e1") is None


def test_a_post_from_a_page_is_kept_and_given_back_but_replaces_none(middleware):
    original = ORIGINAL | {"cell_summary": {"summary": "原文", "hasmore": 0}}
    posts = [row(cell, 10001, "昵称A", 1, "转发", 2, original=original) for cell in ("e1", "e2")]
    changed = [post | {"summary": {"summary": "改过", "hasmore": 0}} for post in posts]
    middleware.keep_shared_post(page(posts[0]))
    Mirror.store(posts[1:])
    for post in changed:
        middleware.keep_shared_post(page(post))
    Mirror.store(changed[1:])
    assert [middleware.shared_post(10001, cell) for cell in ("e1", "e2")] == [page(post) for post in posts]
    middleware.keep_shared_post({"cell_summary": {"summary": "没有编号"}})
    assert [post.source for post in QzonePost.select().order_by(QzonePost.id)] == ["share", "feed"]


def test_only_the_address_of_a_saved_file_gets_the_login(middleware, server):
    (server.folder / "aa").mkdir()
    (server.folder / "aa" / "aa-v0.mp4").write_bytes(b"video")
    address = f"{server.saved.url}/aa/aa-v0.mp4"
    request = urllib.request.Request(address, headers=middleware.saved_headers(address))
    assert urllib.request.urlopen(request, timeout=5).read() == b"video"
    for other in (picture(0)["photourl"]["1"]["url"], f"{server.saved.url}-other/aa/aa-v0.mp4"):
        assert middleware.saved_headers(other) is None


def links(post: dict) -> list[str]:
    return [picture["photourl"]["1"]["url"] for picture in post["pic"]["picdata"]]


def to_save() -> list[bool | None]:
    return [post.to_save for post in QzonePost.select().order_by(QzonePost.time)]


def test_new_posts_are_sent_without_the_server_and_their_files_saved_when_it_answers(etm, monkeypatch, server):
    post = row("d1", 10001, "昵称A", 50, "图", 2)  # an old post: it does not wait for the server either
    files = {url: png(width, 100) for width, url in enumerate(links(post), 100)}
    answer_downloads(monkeypatch, {url: ("image/png", data, len(data)) for url, data in files.items()})
    bot, qq = FakeBot(), FakeQQ({"": ([post], "")})
    server.trouble = 503
    mirror = start(etm, bot, qq, saved=server.saved, upload=server.saved)
    drain(mirror)
    assert len(bot.sends) == 2 and server.asked == 0  # the topic's first message and the post, the server not asked
    mirror.save_new()
    assert to_save() == [True]
    server.trouble = None
    start(etm, bot, qq, saved=server.saved, upload=server.saved).save_new()  # after a restart
    assert [saved(server.folder, post, f"p{n}.jpg").read_bytes() for n in range(2)] == list(files.values())
    assert to_save() == [False]


def test_a_file_is_saved_whole_or_tried_again_until_qq_says_there_is_none(etm, monkeypatch, server):
    post = row("d1", 10001, "昵称A", int(datetime.datetime.now().timestamp()), "图", 4)
    whole, later, withdrawn = png(100, 100), png(101, 100), png(102, 100)
    cut, refused, busy, gone = links(post)
    answers = {cut: ("image/png", whole, len(whole)), refused: 403, busy: 503}
    answers[gone] = ("image/png", withdrawn, len(withdrawn))
    answer_downloads(monkeypatch, answers)
    monkeypatch.setitem(mirror_module.STANDINS, len(withdrawn), hashlib.sha256(withdrawn).hexdigest())
    monkeypatch.setattr(Image, "MAX_IMAGE_PIXELS", 100)  # Pillow takes each picture here for a decompression bomb
    saved(server.folder, post, "p0.jpg").write_bytes(whole[:10])  # what an upload that was cut off has left
    mirror = start(etm, FakeBot(), FakeQQ({"": ([post], "")}), saved=server.saved, upload=server.saved)
    mirror.fetch_page()
    mirror.save_new()
    assert saved(server.folder, post, "p0.jpg").read_bytes() == whole
    assert [saved(server.folder, post, f"p{n}.jpg").exists() for n in (1, 2, 3)] == [False] * 3
    assert to_save() == [True]
    answers[busy] = ("image/png", later, len(later))
    mirror.save_new()
    assert saved(server.folder, post, "p2.jpg").read_bytes() == later
    assert to_save() == [False]


def test_a_message_that_went_without_a_file_gets_it_once_it_is_saved_and_the_message_is_out(etm, monkeypatch, server):
    monkeypatch.setattr(mirror_module, "MAX_DOWNLOAD", 1000)
    now = int(datetime.datetime.now().timestamp())
    large, whole = row("d1", 10001, "昵称A", now, "大", 1), row("d2", 10001, "昵称A", now, "小", 1)
    large["video"] = {"videourl": "https://photovideo.photo.qq.com/large.f20.mp4"}
    video, small = MP4 + bytes(2000), png(100, 100)
    answers = {link: ("image/png", small, len(small)) for link in links(large) + links(whole)}
    answers[large["video"]["videourl"]] = ("video/mp4", video, len(video))
    answer_downloads(monkeypatch, answers)
    bot, qq = FakeBot(), FakeQQ({"": ([large, whole], "")})
    bot.local = True  # ETM can upload what the mirror does not download
    mirror = start(etm, bot, qq, saved=server.saved, upload=server.saved)
    assert not mirror.fetch_page()
    etm.manager.paused = True  # ETM does not get to send them yet
    monkeypatch.setattr(mirror, "topic", lambda uin, name: QzoneAuthor(uin=uin, thread_id=77))
    assert mirror.send_next() and mirror.send_next()
    mirror.save_new()
    assert to_save() == [False, False] and len(queued(etm.manager)) == 2  # no edit of what is not out
    etm.manager.paused = False
    settle(etm.manager)
    assert [len(entry[4]) for entry in bot.sends] == [1, 1]  # the large video is missing in one
    server.trouble = 404  # the server's disk is not mounted: the edit waits, it is not given up
    mirror.save_new()
    server.trouble = None
    mirror.save_new()
    mirror.save_new()
    settle(etm.manager)
    edits = [entry for entry in bot.log if entry[0] == "edit"]
    assert len(edits) == 1 and edits[0][3]["v0"].input_file_content == video


@pytest.mark.parametrize("why", ["refused", "withdrawn", "too large to upload"])
def test_a_message_is_not_edited_if_no_file_that_it_lacks_can_be_had(etm, monkeypatch, server, why):
    post = row("d1", 10001, "昵称A", 50, "图", 2)
    good, bad = png(100, 100), gif(1)
    first, second = links(post)
    answers = {first: ("image/png", good, len(good)), second: ("image/gif", bad, len(bad))}
    if why == "refused":
        answers[second] = 403
    elif why == "withdrawn":  # QQ answers with its placeholder
        monkeypatch.setitem(mirror_module.STANDINS, len(bad), hashlib.sha256(bad).hexdigest())
    else:
        monkeypatch.setattr(Mirror, "max_upload", property(lambda self: len(good) + 1))
    answer_downloads(monkeypatch, answers)
    bot = FakeBot()
    mirror = start(etm, bot, FakeQQ({"": ([post], "")}), saved=server.saved, upload=server.saved)
    drain(mirror)
    assert len(bot.sends[-1][4]) == 1  # the good picture only
    mirror.save_new()
    settle(mirror.bot_manager)
    assert not [entry for entry in bot.log if entry[0] == "edit"]
    assert [(p.to_save, p.lacks_file) for p in QzonePost.select()] == [(False, None)]
