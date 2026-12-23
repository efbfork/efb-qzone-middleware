"""The plugin against ETM's own tables on SQLite, with the QQ client and Telegram faked at their edges.

Feed rows are synthetic and shaped like the real ones (field paths of the friend feed); no real data is used.
"""

import asyncio
import datetime
import hashlib
import io
import itertools
import queue
import tempfile
import threading
import urllib.request
from base64 import b64encode
from collections import Counter
from concurrent.futures import CancelledError
from contextlib import contextmanager
from http.client import HTTPResponse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from time import monotonic, sleep
from types import SimpleNamespace
from unittest.mock import Mock
from urllib.error import HTTPError

import pytest
from efb_telegram_master.auxiliary_bot import AuxiliaryBot
from efb_telegram_master.db import ChatAssoc, MsgLog, SlaveChatInfo, TopicAssoc, database
from efb_telegram_master.transfer_timeout import transfer_timeout
from ehforwarderbot import __main__ as efb
from ehforwarderbot import coordinator, utils
from ehforwarderbot.channel import MasterChannel
from peewee import SqliteDatabase
from PIL import Image
from telegram import InputFile
from telegram.error import BadRequest, Forbidden, NetworkError, RetryAfter, TimedOut

from efb_qzone import QzoneMirrorMiddleware
from efb_qzone import mirror as mirror_module
from efb_qzone.mirror import Bot, Mirror, NoRoom, Saved, Stopped
from efb_qzone.models import QzoneAuthor, QzonePost, create_tables
from efb_qzone.render import render

CHAT = -1001234567890
FACES = {5: {"custom_emoji_id": "5000", "emoji": "😢"}}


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
        self.loop = asyncio.new_event_loop()
        threading.Thread(target=self.loop.run_forever, daemon=True).start()

    async def coolq_api_query(self, action: str, attach_info: str) -> dict:
        assert action == "get_qzone_feeds"
        if not self.online:  # the QQ plugin answers None without asking the client
            return None
        self.calls.append(attach_info)
        if attach_info not in self.pages:  # QQ Zone refuses a page it no longer knows
            return {"ret": 0, "code": -10001, "message": "refused", "data": {}}
        if isinstance(self.pages[attach_info], Exception):
            raise self.pages[attach_info]
        rows, cursor = self.pages[attach_info]
        return {
            "ret": 0,
            "code": 0,
            "message": "",
            "data": {"vFeeds": rows, "attachinfo": cursor, "hasmore": int(bool(cursor))},
        }

    def qq_face_map(self) -> dict:
        return FACES


class FakeBot:
    """ETM's bot manager (topics and pins) and its main bot (rich messages, sent or edited)."""

    def __init__(self):
        self._bot = self
        self.me = SimpleNamespace(id=1)
        self.bot_pool = None
        self.senders: dict[int, int] = {}  # the bot that sent a message, by the message's id
        self._local_mode = False  # whether it sends through a local Bot API server
        self.ids = itertools.count(1000)
        self.log: list[tuple] = []
        self.crash_at: int | None = None
        self.refuse_urls = ""  # refuses URLs that contain this
        self.refuse_names: set[str] = set()
        self.pin_errors: list[Exception] = []

    @property
    def sends(self) -> list[tuple]:
        return [entry for entry in self.log if entry[0] == "send"]

    def file_transfer_timeout(self, base, size):
        return transfer_timeout(base, size, 10)

    def send_chat_action(self, chat_id, action):
        pass

    def check_name(self, name):
        if name in self.refuse_names:
            self.log.append(("refused", None, name))
            raise BadRequest("Bad Request: name must be non-empty")

    def create_forum_topic(self, chat_id, name):
        self.check_name(name)
        thread = next(self.ids)
        self.log.append(("topic", thread, name))
        return SimpleNamespace(message_thread_id=thread)

    def edit_forum_topic(self, chat_id, message_thread_id, name):
        self.check_name(name)
        self.log.append(("rename", message_thread_id, name))

    def pin_chat_message(self, chat_id, message_id, disable_notification):
        if self.pin_errors:
            raise self.pin_errors.pop(0)
        self.log.append(("pin", message_id))

    def do_api_request(self, endpoint, api_kwargs, read_timeout, write_timeout):
        assert endpoint in ("sendRichMessage", "editMessageText") and api_kwargs["chat_id"] == CHAT
        rich = api_kwargs["rich_message"]
        if self.refuse_urls and any(self.refuse_urls in item["media"]["media"] for item in rich.get("media", [])):
            raise BadRequest("Rich_message_photo_no_media_found")
        files = {key: value for key, value in api_kwargs.items() if isinstance(value, InputFile)}
        for file in files.values():
            if not isinstance(file.input_file_content, bytes):  # an open file, read by the upload
                file.input_file_content = file.input_file_content.read()
            if file.input_file_content == b"refused":
                raise BadRequest("Photo_invalid_dimensions")
        self.timeouts = (read_timeout, write_timeout)
        if endpoint == "editMessageText":
            self.log.append(("edit", api_kwargs["message_id"], rich, files))
            return {"message_id": api_kwargs["message_id"]}
        if self.crash_at == len(self.sends):
            raise Crash
        message_id = next(self.ids)
        self.log.append(("send", api_kwargs["message_thread_id"], message_id, rich, files))
        self.senders[message_id] = self.me.id
        return {"message_id": message_id}


@pytest.fixture
def etm(tmp_path, monkeypatch):
    monkeypatch.setattr(mirror_module, "SEND_INTERVAL", 0)
    monkeypatch.setattr(mirror_module, "TOPIC_GAP", 0)
    database.initialize(SqliteDatabase(str(tmp_path / "tgdata.db")))
    database.create_tables([ChatAssoc, MsgLog, SlaveChatInfo, TopicAssoc])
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
    yield
    database.close()


@pytest.fixture
def server(tmp_path, monkeypatch):
    """The server of saved files, with a login: it has those in ``folder``, and ``saved`` is the plugin's setting for
    it. ``trouble`` is what goes wrong there: an error status, for the folder too (404 is a server without its disk),
    "silent" for no answer, or "cut" for one that ends early. The plugin's copies of the files go to ``copies``."""

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            server.asked += 1
            if server.trouble == "silent":
                return
            file = server.folder / self.path.removeprefix("/dav/saved/")
            found = file.is_dir() if self.command == "HEAD" else file.is_file()
            status = server.trouble if isinstance(server.trouble, int) else 200 if found else 404
            if self.headers["Authorization"] != f"Basic {b64encode(b'someone:secret').decode()}":
                status = 401
            data = file.read_bytes() if status == 200 and self.command == "GET" else b""
            self.send_response(status)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data[:-1] if server.trouble == "cut" else data)

        do_HEAD = do_GET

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
    server.asked = 0
    yield server
    http.shutdown()
    http.server_close()


urlopen = urllib.request.urlopen


def answer_downloads(monkeypatch, answers: dict[str, tuple[str, bytes, int]]) -> None:
    """Answer the plugin's downloads by URL with a type, a body and the length announced for it; refuse all others but
    those from the server of saved files."""

    def answer(request, timeout):
        if request.host.startswith("127.0.0.1"):
            return urlopen(request, timeout=timeout)
        if request.full_url not in answers:
            raise HTTPError(request.full_url, 403, "Forbidden", None, None)
        mime, body, length = answers[request.full_url]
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


def drain(mirror: Mirror) -> None:
    while mirror.fetch_page():
        pass
    while mirror.send_next(mirror.main):
        pass


def run_send_loop(mirror: Mirror, bot: Bot | None = None) -> None:
    """Run the send loop of the bot, or of the main bot, until it has nothing to send."""
    errors = itertools.count(1)

    def wait(delay):
        assert delay != mirror_module.ERROR_DELAY or next(errors) < 50, "the same post is tried for ever"
        return delay == mirror_module.IDLE_DELAY

    mirror.stopped = SimpleNamespace(wait=wait, is_set=lambda: False)
    mirror.send_loop(bot or mirror.main)


def add_bots(main: FakeBot, *bot_ids: int) -> list[AuxiliaryBot]:
    """ETM's records of other bots in the group, whose messages are logged with the main bot's. Telegram does not answer
    when ETM asks whether they are members: the tests tell ETM."""
    records = []
    for bot_id in bot_ids:
        bot, record = FakeBot(), AuxiliaryBot(f"{bot_id}:token")
        bot.me, bot.ids, bot.log, bot.senders = SimpleNamespace(id=bot_id), main.ids, main.log, main.senders
        record.bot_id, record.bot, record._start_membership_probe = bot_id, bot, lambda chat: None
        record.update_membership(CHAT, True)
        records.append(record)
    main.bot_pool = SimpleNamespace(bots=records)
    return records


@contextmanager
def sending(mirror: Mirror, monkeypatch):
    """All bots of the mirror send, each in its own thread."""
    monkeypatch.setattr(mirror_module, "IDLE_DELAY", 0.01)
    monkeypatch.setattr(mirror_module, "ERROR_DELAY", 0.01)
    threads = [threading.Thread(target=mirror.send_loop, args=(bot,), daemon=True) for bot in mirror.bots]
    for thread in threads:
        thread.start()
    yield
    mirror.stop()
    for thread in threads:
        thread.join(5)


def until(condition) -> None:
    end = monotonic() + 5
    while not condition():
        assert monotonic() < end, "it does not happen"
        sleep(0.005)


def sent_by(bot: FakeBot) -> list[tuple[str, int]]:
    """Each sent post's cell id and the bot that sent it, in the order of the messages."""
    posts = QzonePost.select().where(QzonePost.message_id.is_null(False)).order_by(QzonePost.message_id)
    return [(post.key.split("_")[2], bot.senders[post.message_id]) for post in posts]


def hold(bot: FakeBot) -> tuple[threading.Event, threading.Event]:
    """Telegram takes the bot's messages (the first event), and answers after the second event."""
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
    mirror = Mirror(CHAT, 600, bot, qq)

    assert mirror.fetch_page()
    assert not mirror.send_next(mirror.main)  # nothing is sent before the whole feed is stored
    drain(mirror)

    assert qq.calls == ["", "c2", "c3"]
    assert QzonePost.select().count() == 4
    assert sent_texts(bot) == ["A 的第一条", "C 的说说", "A 的第二条", "B 的说说"]
    assert [entry[2] for entry in bot.log if entry[0] == "topic"] == ["昵称A", "昵称C", "昵称B"]
    assert all(post.message_id for post in QzonePost.select())

    intros = {}
    for _, thread, name in [entry for entry in bot.log if entry[0] == "topic"]:
        first = next(entry for entry in bot.sends if entry[1] == thread)
        assert ("pin", first[2]) in bot.log
        avatar = first[3]["media"][0]["media"]["media"]
        assert f"<h3>{name}</h3>" in first[3]["html"] and avatar.startswith("https://q1.qlogo.cn/")
        intros[name] = first[3]["html"]
    assert '<a href="https://t.me/c/9876543210/77">聊天</a>' in intros["昵称A"]  # its topic
    assert '<a href="https://t.me/c/1112223334/41">C 的备注</a>' in intros["昵称C"]  # its newest in its linked group
    assert "没有找到和 TA 的聊天" in intros["昵称B"] and "QQ：10002" in intros["昵称B"]


def test_restart_resumes_reading_and_sending(etm):
    pages = {"": ([B3, A2], "c2"), "c2": ([C1], "c3"), "c3": ([A0], "")}
    qq = FakeQQ(pages)
    assert Mirror(CHAT, 600, FakeBot(), qq).fetch_page()

    bot = FakeBot()
    bot.crash_at = 3  # after A's first message, A's post and C's first message
    mirror = Mirror(CHAT, 600, bot, qq)  # a new process
    with pytest.raises(Crash):
        drain(mirror)
    assert qq.calls == ["", "c2", "c3"]  # went on from the saved cursor

    bot.crash_at = None
    drain(Mirror(CHAT, 600, bot, qq))

    assert sent_texts(bot) == ["A 的第一条", "C 的说说", "A 的第二条", "B 的说说"]
    assert len([entry for entry in bot.log if entry[0] == "topic"]) == 3
    assert len(bot.sends) == 3 + 4  # one first message per topic, then each post once


def test_later_passes_read_new_posts_until_stored_ones_and_follow_renames(etm):
    qq = FakeQQ({"": ([A2], "c2"), "c2": ([A0], "")})
    bot = FakeBot()
    mirror = Mirror(CHAT, 600, bot, qq)
    drain(mirror)
    qq.calls.clear()

    renamed = [row(f"n{n}", 10001, "新昵称", 200 + n * 50, f"新的第 {n} 条") for n in (1, 2, 3)]
    qq.pages = {"": ([renamed[2], renamed[1]], "n2"), "n2": ([renamed[0], A2], "n3")}
    assert mirror.fetch_page()
    assert not mirror.send_next(
        mirror.main
    )  # the oldest new post is on the next page: nothing is sent before it is read
    drain(mirror)
    assert qq.calls == ["", "n2"]  # stopped at the page that reached the stored posts

    drain(mirror)
    assert qq.calls == ["", "n2", ""]  # the newest page already reaches them

    texts = [rich["html"] for _, _, _, rich, _ in bot.sends]
    assert [next(i for i, html in enumerate(texts) if f"新的第 {n} 条" in html) for n in (1, 2, 3)] == [3, 4, 5]
    (thread,) = [entry[1] for entry in bot.log if entry[0] == "topic"]
    assert [entry for entry in bot.log if entry[0] == "rename"] == [("rename", thread, "新昵称")]
    assert QzoneAuthor.get_by_id(10001).name == "新昵称"
    kinds = [entry[0] for entry in bot.log]
    assert kinds == ["topic", "send", "pin", "send", "send", "rename", "edit", "send", "send", "send"]
    intro, edit = bot.sends[0], bot.log[kinds.index("edit")]
    assert edit[1] == intro[2] and "<h3>昵称A</h3>" in intro[3]["html"] and "<h3>新昵称</h3>" in edit[2]["html"]


@pytest.mark.parametrize("failure", [None, Failed("Return Code:100")], ids=["refused", "failed"])
def test_a_saved_page_that_keeps_failing_is_read_again_from_the_newest_post(etm, failure):
    qq = FakeQQ({"": ([A2], "c2"), "c2": ([A0], "")})
    drain(Mirror(CHAT, 600, FakeBot(), qq))
    new1, new2 = (row(f"n{n}", 10002, "昵称B", 300 + n, f"新的第 {n} 条") for n in (1, 2))
    qq.pages = {"": ([new2], "old")}
    assert Mirror(CHAT, 600, FakeBot(), qq).fetch_page()  # the process stops after this page

    qq.pages = {"": ([new2], "fresh"), "fresh": ([new1, A2], "")}  # the saved "old" is no longer known
    if failure:
        qq.pages["old"] = failure  # or the QQ client fails to read it
    qq.calls.clear()
    bot = FakeBot()
    mirror = Mirror(CHAT, 600, bot, qq)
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


def test_a_pin_that_times_out_is_tried_again_before_the_post(etm):
    bot = FakeBot()
    bot.pin_errors = [TimedOut()]
    mirror = Mirror(CHAT, 600, bot, FakeQQ({"": ([A0], "")}))
    assert not mirror.fetch_page() and mirror.send_next(mirror.main)
    with pytest.raises(TimedOut):
        mirror.send_next(mirror.main)
    drain(mirror)

    intro, post = bot.sends
    assert [entry[0] for entry in bot.log] == ["topic", "send", "pin", "send"] and ("pin", intro[2]) in bot.log
    assert "A 的第一条" in post[3]["html"]


def test_a_topic_has_the_qq_number_as_its_name_if_telegram_refuses_the_nickname(etm):
    blank = "\u200b"  # not removed by strip()
    qq = FakeQQ({"": ([A0, row("d1", 10004, blank, 1, "D 的第一条")], "")})
    bot = FakeBot()
    bot.refuse_names = {blank}
    drain(Mirror(CHAT, 600, bot, qq))
    later = [row("d2", 10004, blank, 60, "D 的第二条")]
    later += [row(f"a{n}", 10001, blank, 60 + n, f"A 改名后第 {n} 条") for n in (1, 2)]  # changes to such a nickname
    qq.pages = {"": ([*later[::-1], A0], "")}
    drain(Mirror(CHAT, 600, bot, qq))  # after a restart

    def names():
        return [(entry[0], entry[2]) for entry in bot.log if entry[0] in ("topic", "rename", "refused")]

    created = [("refused", blank), ("topic", "10004"), ("topic", "昵称A")]
    renamed = [("refused", blank), ("rename", "10001")]
    assert names() == created + renamed  # each refused once, not again with every later post
    assert "<h3>10004</h3>" in bot.sends[0][3]["html"]
    assert len(bot.sends) == 2 + 5 and not QzonePost.select().where(QzonePost.message_id.is_null()).exists()

    qq.pages = {"": ([row("d3", 10004, "昵称D", 70, "D 的第三条"), later[-1]], "")}
    drain(Mirror(CHAT, 600, bot, qq))
    assert names() == created + renamed + [("rename", "昵称D")]
    assert [author.name for author in QzoneAuthor.select().order_by(QzoneAuthor.uin)] == ["10001", "昵称D"]


@pytest.mark.parametrize("refused", ["topic", "QQ：10001", "A 的第一条"], ids=["topic", "first message", "post"])
def test_a_post_telegram_refuses_is_recorded_and_the_next_one_is_sent(etm, monkeypatch, refused):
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
    mirror = Mirror(CHAT, 600, bot, FakeQQ({"": ([C1, A0], "")}))
    assert not mirror.fetch_page()
    run_send_loop(mirror)

    assert sent_texts(bot) == ["C 的说说"]
    error = "Name must be non-empty" if refused == "topic" else "Refused"
    assert [post.error for post in QzonePost.select().order_by(QzonePost.time)] == [error, None]


def test_a_post_that_keeps_timing_out_goes_without_its_files_or_is_left_out(etm, monkeypatch, server, caplog):
    def video(number):
        return {"videourl": f"https://photovideo.photo.qq.com/{number}.f20.mp4"}

    rows = [
        row("t1", 10001, "昵称A", 1, "已保存", video=video(1)),
        row("t2", 10001, "昵称A", 2, "相册", pic={"picdata": [picture(2), clip(3)]}),
        row("t3", 10001, "昵称A", 3, "未保存", video=video(4)),
        row("t4", 10001, "昵称A", 4, "没有回答", 1),
        B3,
    ]
    answer_downloads(monkeypatch, {video(4)["videourl"]: ("video/mp4", b"linked", 6)})  # the other links have expired
    bot = FakeBot()
    bot.refuse_urls = "photovideo"
    send, tries = bot.do_api_request, []

    def request(endpoint, api_kwargs, **timeouts):
        rich = api_kwargs["rich_message"]
        videos = [key for key, value in api_kwargs.items() if isinstance(value, InputFile) and ".mp4" in value.filename]
        if videos or "没有回答" in rich["html"]:
            tries.append(videos or len(rich.get("media", [])))
            raise TimedOut
        return send(endpoint, api_kwargs, **timeouts)

    bot.do_api_request = request
    mirror = Mirror(CHAT, 600, bot, FakeQQ({"": (rows[::-1], "")}), saved=server.saved)
    assert not mirror.fetch_page()
    for post, name in ((rows[0], "v0.mp4"), (rows[1], "p0.jpg"), (rows[1], "p1.mp4"), (rows[1], "p1.jpg")):
        saved(server.folder, post, name).write_bytes(name.encode())
    run_send_loop(mirror)

    assert tries == [["v0"]] * 3 + [["p1"]] * 3 + [["v0"]] * 4 + [1, 1, 1, 1, 0]
    posts = [rich for *_, rich, _ in bot.sends if "<h3>" not in rich["html"]]
    lost = "<p><i>[1 个图片或视频无法加载]</i></p>"
    assert [rich["html"].split("</p>", 1)[1] for rich in posts] == [  # after the time
        f"<p>已保存</p>{lost}",
        '<p>相册</p><tg-collage><img src="tg://photo?id=p0"/><img src="tg://photo?id=p1"/></tg-collage>',
        f"<p>未保存</p>{lost}",
        "<p>B 的说说</p>",
    ]
    uploads = [{key: file.input_file_content for key, file in files.items()} for *_, files in bot.sends]
    assert [files for files in uploads if files] == [{"p0": b"p0.jpg", "p1": b"p1.jpg"}]  # all but the videos
    ids = [post.id for post in QzonePost.select().order_by(QzonePost.time)]
    tail = "is sent without media or custom emoji after 4 failed tries"
    assert warnings(caplog, "is sent without") == [
        f"QQ Zone post {ids[0]} is sent without 1 of its 1 media files",  # neither its upload nor its link works
        f"QQ Zone post {ids[2]} {tail}",
        f"QQ Zone post {ids[3]} {tail}",
    ]
    assert [post.error for post in QzonePost.select().order_by(QzonePost.time)] == [None, None, None, "Timed out", None]

    bot.do_api_request = send
    QzonePost.update(message_id=None, error=None).where(QzonePost.time <= 2).execute()  # to be sent again
    run_send_loop(mirror)
    assert [list(files) for *_, files in bot.sends[-2:]] == [["v0"], ["p0", "p1"]]
    assert [item["media"]["type"] for item in bot.sends[-1][3]["media"]] == ["photo", "video"]


def test_posts_wait_unchanged_until_an_outage_is_over(etm, server):
    video = {"videourl": "https://photovideo.photo.qq.com/1.f20.mp4"}
    bot = FakeBot()
    calls = itertools.count(1)

    def during_outage(call):
        def answer(*args, **kwargs):
            if 3 < next(calls) <= 24:  # from the first post on, after its topic is made
                raise NetworkError("httpx.ConnectError: All connection attempts failed")
            return call(*args, **kwargs)

        return answer

    for name in ("create_forum_topic", "pin_chat_message", "do_api_request", "send_chat_action"):
        setattr(bot, name, during_outage(getattr(bot, name)))
    post = row("o1", 10001, "昵称A", 1, "有视频", video=video)
    mirror = Mirror(CHAT, 600, bot, FakeQQ({"": ([B3, post], "")}), saved=server.saved)
    assert not mirror.fetch_page()
    saved(server.folder, post, "v0.mp4").write_bytes(b"saved")
    run_send_loop(mirror)

    assert next(calls) > 24
    assert [entry[0] for entry in bot.log] == ["topic", "send", "pin", "send"] * 2
    assert bot.sends[1][4]["v0"].input_file_content == b"saved"
    assert not QzonePost.select().where(QzonePost.error.is_null(False)).exists()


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
        '<tg-collage><img src="tg://photo?id=o0"/><img src="tg://photo?id=o1"/></tg-collage>'
        '<p><i>共 12 张照片，动态里只有前 2 张</i> <a href="https://user.qzone.qq.com/10002/mood/orig">查看原动态</a></p>'
    )
    assert [(item.id, item.kind, item.url) for item in media] == [
        ("o0", "photo", "https://m.qpic.cn/psc?/A/P0/b&ek=1&s=1"),
        ("o1", "photo", "https://m.qpic.cn/psc?/A/P1/b&ek=1&s=1"),
    ]
    assert "<tg-emoji" not in render(post, FACES, plain=True)[0] and "😢" in render(post, FACES, plain=True)[0]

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
    assert html == '<blockquote>[视频]<cite>原作者</cite></blockquote><video src="tg://video?id=ov0"></video>'
    assert [(item.id, item.kind, item.url) for item in media] == [("ov0", "video", video["cell_video"]["videourl"])]


def test_a_repost_of_pictures_only_is_sent_with_its_author_and_pictures_also_if_refused_before(etm, monkeypatch):
    original = {
        "cell_comm": {"appid": 311, "subid": 0, "time": 40},
        "cell_id": {"cellid": "orig"},
        "cell_userinfo": {"user": {"uin": 10002, "nickname": "原作者"}},
        "cell_pic": {"picdata": [picture(0)], "uploadnum": 1},
    }
    repost = row("r3", 10001, "昵称A", 60, original=original)
    html = '<blockquote>[图片]<cite>原作者</cite></blockquote><img src="tg://photo?id=o0"/>'
    assert render(repost, FACES)[0] == html

    bot = FakeBot()
    mirror = Mirror(CHAT, 600, bot, FakeQQ({"": ([B3, repost], "")}))
    assert not mirror.fetch_page()
    for post, error in ((repost, "Rich_message_content_required"), (B3, "Message_too_long")):  # refused before
        QzonePost.update(error=error).where(QzonePost.key == post["comm"]["ugckey"]).execute()
    monkeypatch.setattr(mirror_module, "START_DELAY", 0)
    mirror.fetch_loop = mirror.send_loop = lambda *bot: None
    mirror.run()  # a start sends again the posts refused as empty, and no other
    drain(mirror)

    sent = [rich["html"] for _, _, _, rich, _ in bot.sends][1:]  # after the poster's first message
    assert sent == ["<p><code>1970-01-01 08:01:00</code></p>" + html]


def test_share_album_and_video_rows():
    card = {"title": "标题<1>", "summary": "1播放", "actionturl": "https://m.q.qq.com/a/s/x", "picdata": picture(0)}
    share = row("s1", 10001, "昵称A", 1, cell_left_thumb=card)
    assert render(share, {})[0] == (
        '<h3><a href="https://m.q.qq.com/a/s/x">标题&lt;1&gt;</a></h3><p>1播放</p><img src="tg://photo?id=c0"/>'
    )
    album = row("al", 10001, "昵称A", 1, "描述", 1, remark={"remark": "上传了1张照片到相册《册》"})
    assert render(album, {})[0] == '<p><i>上传了1张照片到相册《册》</i></p><p>描述</p><img src="tg://photo?id=p0"/>'
    video = row("v1", 10001, "昵称A", 1, "看", video={"videourl": "https://photovideo.photo.qq.com/v.f20.mp4"})
    html, media = render(video, {})
    assert html == '<p>看</p><video src="tg://video?id=v0"></video>' and media[0].kind == "video"


def test_media_telegram_cannot_fetch_are_uploaded_or_left_out(etm, monkeypatch):
    monkeypatch.setattr(mirror_module, "download", lambda url: None if "/P1/" in url else b"picture")
    bot = FakeBot()
    bot.refuse_urls = "https://"
    drain(Mirror(CHAT, 600, bot, FakeQQ({"": ([row("m1", 10001, "昵称A", 1, "两张图", 2)], "")})))

    intro, post = bot.sends
    assert intro[3]["media"] == [{"id": "a0", "media": {"type": "photo", "media": "attach://a0"}}]
    assert post[3]["media"] == [{"id": "p0", "media": {"type": "photo", "media": "attach://p0"}}]
    assert list(post[4]) == ["p0"] and post[4]["p0"].filename == "p0.jpg"
    assert post[3]["html"] == (
        '<p><code>1970-01-01 08:00:01</code></p><p>两张图</p><img src="tg://photo?id=p0"/>'
        "<p><i>[1 个图片或视频无法加载]</i></p>"
    )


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
    mirror = Mirror(CHAT, 600, bot, qq)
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
    assert not [entry for entry in bot.log if entry[0] == "edit"]


def test_a_dated_post_with_nothing_to_show_keeps_its_note():
    html = "<p><code>1970-01-01 08:00:01</code></p><p><i>[这条动态没有可以显示的内容]</i></p>"
    assert render(row("e1", 10001, "昵称A", 1), {}, dated=True) == (html, [])


def test_messages_of_history_posts_sent_by_an_older_version_are_edited_once_after_new_posts(etm, monkeypatch):
    old, pictured = row("h1", 10001, "昵称A", 1700000000, "旧的"), row("h2", 10002, "昵称B", 1700000100, "旧图", 1)
    live, new = row("l1", 10001, "昵称A", 1700000200, "新的"), row("n1", 10003, "昵称C", 1700000300, "升级后")
    qq = FakeQQ({"": ([pictured, old], "")})
    bot = FakeBot()
    mirror = Mirror(CHAT, 600, bot, qq)
    assert not mirror.fetch_page()  # the first read
    qq.pages = {"": ([live, pictured], "")}
    assert not mirror.fetch_page()  # a later read
    for message_id, post in enumerate((old, pictured, live), 1):  # sent by the older version, which had no column
        QzonePost.update(message_id=message_id).where(QzonePost.key == post["comm"]["ugckey"]).execute()
    database.execute_sql("ALTER TABLE qzone_post DROP COLUMN dated")
    for column in ("refused", "bot_id"):  # nor these
        database.execute_sql(f"ALTER TABLE qzone_author DROP COLUMN {column}")

    monkeypatch.setattr(mirror_module, "START_DELAY", 0)
    answer_downloads(monkeypatch, {})
    bot.refuse_urls = "https://"  # and the picture of h2 can no longer be had
    mirror.fetch_loop = mirror.send_loop = lambda *bot: None
    mirror.run()
    del mirror.send_loop
    qq.pages = {"": ([new, live], "")}
    assert not mirror.fetch_page()
    mirror.stopped = SimpleNamespace(wait=lambda delay: delay > 0)  # the send loop runs until it has nothing to do
    mirror.send_loop(mirror.main)

    kinds = [entry[0] for entry in bot.log]
    assert kinds == ["topic", "send", "pin", "send", "edit"]  # the new post first
    assert bot.log[-1][1] == 1 and bot.log[-1][2] == {"html": "<p><code>2023-11-15 06:13:20</code></p><p>旧的</p>"}
    assert [post.dated for post in QzonePost.select().order_by(QzonePost.time)] == [True, False, None, True]
    assert not Mirror(CHAT, 600, bot, qq).date_next()  # a restart edits nothing again


def test_an_edit_puts_only_the_same_pictures_into_a_sent_message(etm, monkeypatch):
    signed, unsigned = "https://m.qpic.cn/psc?/A/{}/b&dis_t=1", "https://photonjmaz.photo.store.qq.com/psc?/A/{}/b"
    same, other = png(40, 30), png(20, 20)
    cases = {  # the picture's URL, what it gives now, and what is recorded
        "same": (signed, ("image/png", same, len(same)), None),
        "same-unsigned": (unsigned, ("image/png", other, len(other)), None),  # there the feed's size is not exact
        "placeholder": (signed, ("image/png", other, len(other)), "Not edited: photo has another size now"),
        "page": (unsigned, ("text/html", b"<html>", 6), "Not edited: photo is now text/html"),
        "cut": (signed, ("image/png", same[:-9], len(same)), "Not edited: photo not readable (ValueError)"),
        "refused": (signed, None, "Not edited: photo not readable (403)"),
    }
    rows, answers = [], {}
    for time, (cell, (url, answer, _)) in enumerate(cases.items(), 1):
        picture = {"photourl": {"1": {"url": url.format(cell), "width": 40, "height": 30}}}
        rows.append(row(cell, 10001, "昵称A", time, cell, pic={"picdata": [picture], "uploadnum": 1}))
        if answer:
            answers[url.format(cell)] = answer
    answer_downloads(monkeypatch, answers)
    bot = FakeBot()
    mirror = Mirror(CHAT, 600, bot, FakeQQ({"": (rows[::-1], "")}))
    assert not mirror.fetch_page()
    QzonePost.update(message_id=QzonePost.time).execute()  # sent by a version that did not start them with the time
    while mirror.date_next():
        pass

    assert [entry[1] for entry in bot.log] == [1, 2]  # the messages edited
    assert [files["p0"].input_file_content for *_, files in bot.log] == [same, other]  # Telegram gets what was checked
    recorded = [(post.dated, post.error) for post in QzonePost.select().order_by(QzonePost.time)]
    assert recorded == [(error is None, error) for _, _, error in cases.values()]


def test_saved_videos_are_sent_and_put_into_messages_sent_without_them(etm, monkeypatch, server):
    video = {"videourl": "https://photovideo.photo.qq.com/v.f20.mp4"}
    original = {"cell_userinfo": {"user": {"uin": 10002, "nickname": "原作者"}}, "cell_video": video}
    noted = row("v1", 10001, "昵称A", 1, "一个视频", video=video)
    waiting = row("v2", 10001, "昵称A", 2, "两个视频", video=video, original=original)
    answer_downloads(monkeypatch, {})  # the links have expired
    bot = FakeBot()
    bot.refuse_urls = "https://"
    mirror = Mirror(CHAT, 600, bot, FakeQQ({"": ([waiting, noted], "")}))
    mirror.saved = server.saved
    assert not mirror.fetch_page()
    QzonePost.update(message_id=7).where(QzonePost.time == 1).execute()  # sent before, with a note for its video
    for post, name, data in ((noted, "v0", b"only"), (waiting, "v0", b"own"), (waiting, "ov0", b"original")):
        saved(server.folder, post, f"{name}.mp4").write_bytes(data)
    drain(mirror)
    assert mirror.date_next() and not mirror.date_next()

    _, _, _, rich, files = bot.sends[-1]
    assert "无法加载" not in rich["html"]
    assert {key: file.input_file_content for key, file in files.items()} == {"v0": b"own", "ov0": b"original"}
    _, message_id, rich, files = bot.log[-1]
    assert message_id == 7 and files["v0"].input_file_content == b"only"
    assert rich["html"] == (
        '<p><code>1970-01-01 08:00:01</code></p><p>一个视频</p><video src="tg://video?id=v0"></video>'
    )


def test_saved_pictures_are_uploaded_or_sent_by_link_if_telegram_refuses_the_files(etm, monkeypatch, server, caplog):
    original = {"cell_userinfo": {"user": {"uin": 10002, "nickname": "原作者"}}, "cell_pic": {"picdata": [picture(0)]}}
    rows = [
        row("i1", 10001, "昵称A", 1, "一张已保存", 2),
        row("i2", 10001, "昵称A", 2, cell_left_thumb={"title": "标题", "picdata": picture(0)}, original=original),
        row("i3", 10001, "昵称A", 3, "文件被拒", 2),
        row("i4", 10001, "昵称A", 4, "文件和链接都被拒", 3),
        row("i5", 10001, "昵称A", 5, "文件被拒，另一张要下载", 3),
    ]
    links = [picture(number)["photourl"]["1"]["url"] for number in range(3)]
    answer_downloads(monkeypatch, {links[2]: ("image/jpeg", b"picture", 7)})
    for post, names in zip(rows, ("p0", "c0 o0", "p0 p1", "p0 p1 p2", "p0 p1")):
        for name in names.split():
            data = b"refused" if post in rows[2:] and name == "p1" else b"picture"
            saved(server.folder, post, f"{name}.jpg").write_bytes(data)
    bot = FakeBot()
    bot.refuse_urls = "/P2/"
    drain(Mirror(CHAT, 600, bot, FakeQQ({"": (rows[::-1], "")}), saved=server.saved))

    posts = [rich for *_, rich, _ in bot.sends[1:]]  # after the topic's first message
    assert [[item["media"]["media"] for item in rich.get("media", [])] for rich in posts] == [
        ["attach://p0", links[1]],
        ["attach://c0", "attach://o0"],
        links[:2],
        [],
        [*links[:2], "attach://p2"],
    ]
    assert "<p><i>[3 个图片或视频无法加载]</i></p>" in posts[3]["html"]
    reason = "is sent without media or custom emoji after: Rich_message_photo_no_media_found"
    assert warnings(caplog, "is sent") == [f"QQ Zone post {QzonePost.get(QzonePost.time == 4).id} {reason}"]


def test_saved_pictures_over_telegrams_limits_are_uploaded_as_documents_below_the_others(etm, monkeypatch, server):
    megabytes = 1024 * 1024
    files = [  # each picture over a limit is followed by one just within it
        png(1000, 9001),
        png(1000, 9000),
        png(2001, 100),
        png(2000, 100),
        gif(2).ljust(10 * megabytes + 1, b"\0"),  # a document although it moves
        gif(1).ljust(10 * megabytes, b"\0"),
    ]
    rows = [row("l1", 10001, "昵称A", 1, "六张", 6), row("l2", 10001, "昵称A", 2, "一张", 1)]
    for post, saved_files in zip(rows, (files, files[:1])):
        for number, data in enumerate(saved_files):
            saved(server.folder, post, f"p{number}.jpg").write_bytes(data)
    bot = FakeBot()
    mirror = Mirror(CHAT, 600, bot, FakeQQ({"": (rows[::-1], "")}), saved=server.saved)
    assert not mirror.fetch_page()
    assert all(mirror.send_next(mirror.main) for _ in range(3))  # the topic and both posts
    send = bot.do_api_request

    def refuse_files(endpoint, api_kwargs, **timeouts):
        if "p0" in api_kwargs:
            raise BadRequest("Photo_invalid_dimensions")
        return send(endpoint, api_kwargs, **timeouts)

    bot.do_api_request = refuse_files
    QzonePost.update(message_id=None).where(QzonePost.time == 1).execute()
    assert mirror.send_next(mirror.main)

    def photos(*numbers):
        return "".join(f'<img src="tg://photo?id=p{number}"/>' for number in numbers)

    def documents(*numbers):
        return "".join(f'<tg-document src="tg://document?id=p{number}"></tg-document>' for number in numbers)

    (many, uploads), (one, _), (linked, _) = [(rich, sent) for *_, rich, sent in bot.sends[1:]]
    assert many["html"].endswith(f"<tg-collage>{photos(1, 3, 5)}</tg-collage>{documents(0, 2, 4)}")
    assert [item["media"]["type"] for item in many["media"]] == ["document", "photo"] * 3
    assert [file.filename for file in uploads.values()] == ["p0.png", "p1.jpg", "p2.png", "p3.jpg", "p4.gif", "p5.jpg"]
    assert [file.input_file_content for file in uploads.values()] == files
    assert one["html"].endswith(f"<p>一张</p>{documents(0)}")
    assert linked["html"].endswith(f"<tg-collage>{photos(*range(6))}</tg-collage>")
    assert {(item["media"]["type"], item["media"]["media"][:8]) for item in linked["media"]} == {("photo", "https://")}


def test_a_saved_gif_that_moves_is_sent_as_an_animation_among_the_other_pictures(etm, server):
    small, webp = gif(2, width=20), io.BytesIO()  # Telegram takes neither as an animation
    Image.effect_noise((160, 120), 90).save(webp, "WEBP", save_all=True, append_images=[Image.new("L", (160, 120))])
    post, files = row("g1", 10001, "昵称A", 1, "动图", 4), [png(30, 20), gif(3), small, webp.getvalue()]
    for number, data in enumerate(files):
        saved(server.folder, post, f"p{number}.jpg").write_bytes(data)
    bot = FakeBot()
    drain(Mirror(CHAT, 600, bot, FakeQQ({"": ([post], "")}), saved=server.saved))

    _, _, _, rich, uploads = bot.sends[-1]
    assert rich["html"].endswith(
        '<tg-collage><img src="tg://photo?id=p0"/><video src="tg://video?id=p1"></video>'
        '<img src="tg://photo?id=p2"/><img src="tg://photo?id=p3"/></tg-collage>'
    )
    assert [item["media"]["type"] for item in rich["media"]] == ["photo", "animation", "photo", "photo"]
    assert [file.filename for file in uploads.values()] == ["p0.jpg", "p1.gif", "p2.jpg", "p3.jpg"]
    assert [file.input_file_content for file in uploads.values()] == files


def test_a_saved_gif_with_one_frame_is_sent_as_a_photo(etm, server):
    post = row("g2", 10001, "昵称A", 1, "不动的图", 1)
    saved(server.folder, post, "p0.jpg").write_bytes(gif(1))
    bot = FakeBot()
    drain(Mirror(CHAT, 600, bot, FakeQQ({"": ([post], "")}), saved=server.saved))

    rich = bot.sends[-1][3]
    assert rich["html"].endswith('<p>不动的图</p><img src="tg://photo?id=p0"/>')
    assert rich["media"] == [{"id": "p0", "media": {"type": "photo", "media": "attach://p0"}}]


@pytest.mark.parametrize(
    ("second", "links", "failure", "calls"),
    [
        (picture(1), "qpic", BadRequest("Rich_message_video_invalid"), 1),
        (clip(1), "photovideo", BadRequest("Rich_message_video_invalid"), 1),
        (clip(1), "photovideo", TimedOut(), 3),
    ],
    ids=["refused", "refused, with a video", "timed out"],
)
def test_a_post_whose_moving_gif_telegram_does_not_take_is_sent_with_all_its_pictures_still(
    etm, server, second, links, failure, calls
):
    post = row("g3", 10001, "昵称A", 1, "动图", pic={"picdata": [picture(0), second, picture(2)]})
    pictures = {"p0": gif(3), "p1": b"still", "p2": png(30, 20)}
    for name, data in pictures.items():
        saved(server.folder, post, f"{name}.jpg").write_bytes(data)
    saved(server.folder, post, "p1.mp4").write_bytes(b"refused")
    bot = FakeBot()
    bot.refuse_urls = links
    send, moving = bot.do_api_request, []

    def request(endpoint, api_kwargs, **timeouts):
        if any(item["media"]["type"] == "animation" for item in api_kwargs["rich_message"].get("media", [])):
            moving.append(api_kwargs["rich_message"])
            raise failure
        return send(endpoint, api_kwargs, **timeouts)

    bot.do_api_request = request
    mirror = Mirror(CHAT, 600, bot, FakeQQ({"": ([post], "")}), saved=server.saved)
    assert not mirror.fetch_page()
    run_send_loop(mirror)

    assert len(moving) == calls  # Telegram counts the GIFs of each call for its limit, refused or not
    _, _, _, rich, uploads = bot.sends[-1]
    assert {key: file.input_file_content for key, file in uploads.items()} == pictures
    assert [item["media"] for item in rich["media"]] == [
        {"type": "photo", "media": f"attach://{name}"} for name in pictures
    ]


def test_a_bot_sends_at_most_3_gifs_in_5_minutes_or_one_post_with_more(etm, monkeypatch, server):
    clock, starts = [0.0], []
    refusals = {1: BadRequest("Rich_message_video_invalid"), 4: RetryAfter(20)}  # by the number of GIFs, once each

    def wait(delay):
        assert delay != mirror_module.ERROR_DELAY
        clock[0] += delay
        return delay == mirror_module.IDLE_DELAY

    def request(endpoint, api_kwargs, **timeouts):
        kinds = Counter(item["media"]["type"] for item in api_kwargs["rich_message"]["media"])
        starts.append((clock[0], *kinds.items()))
        clock[0] += 10
        if refusal := refusals.pop(kinds["animation"], None):
            raise refusal
        return send(endpoint, api_kwargs, **timeouts)

    counts = (2, 1, 1, 2, 4, 3)
    rows = [row(f"g{order}", 10001, "昵称", order, "动图", count) for order, count in enumerate(counts, 1)]
    for order, post in enumerate(rows, 1):
        for number in range(len(post["pic"]["picdata"])):
            saved(server.folder, post, f"p{number}.jpg").write_bytes(gif(2 if order < 6 else 1))
    person(10001, 1)
    bot = FakeBot()
    send, bot.do_api_request = bot.do_api_request, request
    mirror = Mirror(CHAT, 600, bot, FakeQQ({"": (rows[::-1], "")}), saved=server.saved)
    assert not mirror.fetch_page()
    monkeypatch.setattr(mirror_module, "time", SimpleNamespace(monotonic=lambda: clock[0], time=lambda: 0))
    mirror.stopped = SimpleNamespace(wait=wait, is_set=lambda: False)
    mirror.send_loop(mirror.main)

    assert starts == [
        (0, ("animation", 2)),
        (10, ("animation", 1)),  # refused, but Telegram counts this GIF too
        (20, ("photo", 1)),
        (310, ("animation", 1)),  # 5 minutes after the end of the call with 2
        (320, ("animation", 2)),  # 5 minutes after the end of the refused call
        (630, ("animation", 4)),  # 5 minutes after the last GIF; refused for 20 s, so Telegram has not taken these
        (660, ("animation", 4)),
        (670, ("photo", 3)),
    ]


@pytest.mark.parametrize(("busy", "other"), [(1, 2), (2, 1)], ids=["main bot", "auxiliary bot"])
def test_a_bot_that_sent_5_gifs_in_5_minutes_counting_those_for_etm_sends_no_more(etm, server, busy, other):
    ids, now = itertools.count(100), datetime.datetime.now()

    def log(bot_id, kind, *ages):
        for age in ages:
            MsgLog.create(
                master_msg_id=f"-1001112223334.{next(ids)}",
                slave_message_id="m",
                text="",
                slave_origin_uid="milkice.qq private_10003",
                media_type=kind,
                msg_type="Image",
                sent_to="blueset.telegram",
                sender_bot_id=None if bot_id == 1 else str(bot_id),
                time=now - datetime.timedelta(seconds=age),
            )

    log(busy, "Animation", 90, 100, 60, 80)
    log(other, "Animation", 310, 320, 330, 340, 350)
    log(other, "Photo", 60, 70, 80, 90, 100)
    order = [busy, other, busy, other]
    rows = [row(f"t{time}", 10000 + bot_id, "昵称", time, "动图", 1) for time, bot_id in enumerate(order, 1)]
    for post in rows:
        saved(server.folder, post, "p0.jpg").write_bytes(gif(2))
    main = FakeBot()
    add_bots(main, 2)
    person(10001, 1)
    person(10002, 2)
    mirror = Mirror(CHAT, 600, main, FakeQQ({"": (rows[::-1], "")}), saved=server.saved)
    assert not mirror.fetch_page()
    bots = {bot.id: bot for bot in mirror.bots}

    assert mirror.send_next(bots[other]) and mirror.send_next(bots[other])
    assert mirror.send_next(bots[busy])  # its fifth GIF
    with pytest.raises(NoRoom) as error:
        mirror.send_next(bots[busy])
    assert error.value.args[0] == pytest.approx(200, abs=10)  # until 5 minutes after the first of the 5
    assert sent_by(main) == [("t2", other), ("t4", other), ("t1", busy)]

    MsgLog.delete().where(MsgLog.time == now - datetime.timedelta(seconds=100)).execute()
    assert mirror.send_next(bots[busy])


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
    drain(Mirror(CHAT, 600, bot, FakeQQ({"": ([post], "")}), saved=server.saved))

    media = {item["id"]: item["media"] for item in bot.sends[-1][3]["media"]}
    assert media.pop("p1")["type"] == "photo"
    assert media == {
        "v0": {"type": "video", "media": "attach://v0", "width": 1280, "height": 720, "duration": 2},
        "p0": {"type": "video", "media": "attach://p0", "width": 480, "height": 852, "duration": 61},
        "ov0": {"type": "video", "media": "attach://ov0"},  # the feed does not know them
    }


@pytest.mark.parametrize("trouble", [503, 404, "silent", "cut", "login"])
def test_posts_wait_while_the_server_of_saved_files_does_not_give_them(etm, monkeypatch, server, caplog, trouble):
    rows = [row("w1", 10001, "昵称A", 1, "要修改", 1), row("w2", 10001, "昵称A", 2, "要发送", 1)]
    answer_downloads(monkeypatch, {picture(0)["photourl"]["1"]["url"]: ("image/jpeg", b"linked", 6)})  # works too
    for post in rows:
        saved(server.folder, post, "p0.jpg").write_bytes(b"saved")
    bot = FakeBot()
    mirror = Mirror(CHAT, 600, bot, FakeQQ({"": (rows[::-1], "")}), saved=server.saved)
    assert not mirror.fetch_page()
    QzonePost.update(message_id=7).where(QzonePost.time == 1).execute()  # sent before, without its time
    password = Path(server.saved.password_file)
    if trouble == "login":
        password.write_text("wrong")
    else:
        server.trouble = trouble
    with pytest.raises((OSError, ValueError)):
        mirror.date_next()
    tries = []

    def wait(delay):
        if delay == mirror_module.ERROR_DELAY:
            tries.append(delay)
            assert len(tries) < 10, "the post still waits"
        if len(tries) == 9:  # the server is back
            server.trouble = None
            password.write_text("secret\n")
        return delay == mirror_module.IDLE_DELAY

    mirror.stopped = SimpleNamespace(wait=wait, is_set=lambda: False)
    mirror.send_loop(mirror.main)

    assert len(tries) == 9
    assert [entry[0] for entry in bot.log] == ["topic", "send", "pin", "send", "edit"]
    assert [files["p0"].input_file_content for *_, files in bot.log[3:]] == [b"saved"] * 2
    assert not QzonePost.select().where(QzonePost.error.is_null(False)).exists()
    assert not [text for text in ("someone", "secret", "wrong", "127.0.0.1") if text in caplog.text]


def test_nothing_is_left_of_the_copies_of_saved_files(etm, monkeypatch, server):
    answer_downloads(monkeypatch, {})
    rows = [row(f"k{time}", 10001, "昵称A", time, "图", 3 - min(time, 2)) for time in (1, 2, 3)]
    for post, name, data in ((0, "p0", b"1"), (0, "p1", b"2"), (1, "p0", b"refused"), (2, "p0", b"3")):
        saved(server.folder, rows[post], f"{name}.jpg").write_bytes(data)
    copies, seen, create = [], [], tempfile.TemporaryFile

    def temporary_file():
        copies.append(create())
        return copies[-1]

    monkeypatch.setattr(mirror_module, "TemporaryFile", temporary_file)
    bot = FakeBot()
    send = bot.do_api_request

    def request(endpoint, api_kwargs, **timeouts):
        assert not list(server.copies.iterdir())  # a kill now would leave nothing
        seen.append([copy.closed for copy in copies])
        return send(endpoint, api_kwargs, **timeouts)

    bot.do_api_request, bot.crash_at = request, 3
    mirror = Mirror(CHAT, 600, bot, FakeQQ({"": (rows[::-1], "")}), saved=server.saved)
    with pytest.raises(Crash):
        drain(mirror)
    refused = [True, True, False]
    assert seen == [[], [False, False], refused, refused, [True, True, True, False]]  # after the first message
    assert all(copy.closed for copy in copies)

    server.asked = 0
    mirror.stopped.set()  # while the two files are read
    monkeypatch.setattr(mirror, "pace", Mock(side_effect=AssertionError("both were read to the end")))
    with pytest.raises(Stopped):
        QzonePost.update(dated=None).where(QzonePost.time == 1).execute()
        mirror.date_next()
    assert server.asked == 2 and len(copies) == 6 and all(copy.closed for copy in copies)


def test_videos_among_the_pictures_are_sent_as_videos_or_else_as_their_still_pictures(etm, monkeypatch, server, caplog):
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
    answer_downloads(monkeypatch, {"https://photovideo.photo.qq.com/6.f20.mp4": ("video/mp4", b"linked", 6)})
    monkeypatch.setattr(Mirror, "max_upload", 10, raising=False)
    bot = FakeBot()
    bot.refuse_urls = "photovideo"
    mirror = Mirror(CHAT, 600, bot, FakeQQ({"": (rows[::-1], "")}), saved=server.saved)
    assert not mirror.fetch_page()
    for time, name, data in (
        (1, "p0.mp4", b"one"),
        (1, "p2.mp4", b"three"),
        (2, "p0.mp4", b"large"),
        (2, "p1.mp4", b"larger"),
        (2, "p1.jpg", b"still"),
        (2, "v0.mp4", b"own"),
        (4, "o0.jpg", b"still"),
    ):
        saved(server.folder, rows[time - 1], name).write_bytes(data)
    drain(mirror)

    def still(number):
        return picture(number)["photourl"]["1"]["url"]

    posts = [(rich, files) for _, _, _, rich, files in bot.sends[1:]]  # after the topic's first message
    assert [[(item["media"]["type"], item["media"]["media"]) for item in rich["media"]] for rich, _ in posts] == [
        [("video", "attach://p0"), ("photo", still(2)), ("video", "attach://p2")],
        [("video", "attach://v0"), ("photo", still(4)), ("photo", "attach://p1")],  # too large with all its videos
        [("video", "attach://o0")],  # not saved, but its link works
        [("photo", "attach://o0")],
    ]
    uploads = [{key: file.input_file_content for key, file in files.items()} for _, files in posts]
    assert uploads == [
        {"p0": b"one", "p2": b"three"},
        {"p1": b"still", "v0": b"own"},
        {"o0": b"linked"},
        {"o0": b"still"},
    ]
    assert [rich["html"].split("</p>", 1)[1] for rich, _ in posts[2:]] == [  # after the time
        '<blockquote>[视频]<cite>原作者</cite></blockquote><video src="tg://video?id=o0"></video>',
        '<blockquote>[图片]<cite>原作者</cite></blockquote><img src="tg://photo?id=o0"/>',
    ]
    ids = [post.id for post in QzonePost.select().order_by(QzonePost.time)]
    assert warnings(caplog, "still picture") == [
        f"QQ Zone post {ids[1]}: its videos are sent as their still pictures after: Rich_message_photo_no_media_found",
        f"QQ Zone post {ids[3]}: a video is sent as its still picture: video not readable (403)",
    ]


@pytest.mark.parametrize("under_way, answered", [(1, True), (2, True), (2, False)], ids=["intro", "post", "no answer"])
def test_efb_stops_after_the_message_under_way_is_saved(etm, monkeypatch, tmp_path, under_way, answered):
    bot, qq = FakeBot(), FakeQQ({"": ([A2, A0], "")})
    sending, answers = threading.Event(), queue.Queue()
    send = bot.do_api_request

    def slow_send(*args, **kwargs):
        message = send(*args, **kwargs)
        if len(bot.sends) == under_way:  # Telegram has the message; its answer is not here yet
            sending.set()
            if answers.get(timeout=5) == "cut off":
                raise CancelledError
        return message

    bot.do_api_request = slow_send
    master = Mock(spec=MasterChannel, bot_manager=bot, stop_polling=lambda: answers.put("cut off"))  # as ETM's does
    monkeypatch.setattr(coordinator, "master", master, raising=False)
    monkeypatch.setattr(coordinator, "slaves", {"milkice.qq": SimpleNamespace(QQClient=qq)})
    monkeypatch.setattr(efb, "exit_event", threading.Event())
    monkeypatch.setattr(efb, "signal_call_counter", 0)
    monkeypatch.setattr(mirror_module, "START_DELAY", 0)
    monkeypatch.setattr(mirror_module, "IDLE_DELAY", 0.01)
    monkeypatch.setattr(mirror_module, "STOP_WAIT", 3 if answered else 0.1, raising=False)
    monkeypatch.setenv("EFB_DATA_PATH", str(tmp_path))
    utils.get_config_path("qzone.mirror").write_text(
        f"chat: {CHAT}\nsaved_url: http://nas.example/dav\nsaved_user: someone\nsaved_password_file: /password\n"
    )
    assert QzoneMirrorMiddleware().mirror.saved == Saved("http://nas.example/dav", "someone", "/password")
    assert sending.wait(5)
    if answered:
        threading.Timer(0.2, answers.put, ["answer"]).start()
    start = monotonic()
    efb.stop_gracefully()  # on SIGTERM
    assert monotonic() - start < 2
    assert len(bot.sends) == under_way  # no other message was started

    drain(Mirror(CHAT, 600, bot, qq))  # after the restart
    assert sent_texts(bot) == ["A 的第一条"] * (1 if answered else 2) + ["A 的第二条"]
    assert len(bot.sends) == (3 if answered else 4)


@pytest.mark.parametrize("local", [True, False], ids=["local", "Telegram's own"])
def test_a_saved_video_of_more_than_50_mb_is_sent_through_a_local_bot_api_server(etm, monkeypatch, server, local):
    answer_downloads(monkeypatch, {})  # the link has expired
    video = {"videourl": "https://photovideo.photo.qq.com/v.f20.mp4"}
    bot = FakeBot()
    bot.refuse_urls, bot._local_mode = "https://", local
    post = row("v1", 10001, "昵称A", 1, "大视频", 1, video=video)
    mirror = Mirror(CHAT, 600, bot, FakeQQ({"": ([post], "")}), saved=server.saved)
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
    assert bot.timeouts == (bot.file_transfer_timeout(120, sum(sizes)),) * 2


def person(number: int, bot_id: int | None = None) -> None:
    """A person who has their topic, and their bot if it is given."""
    QzoneAuthor.create(uin=number, name="昵称", thread_id=number, intro_id=1, pinned=True, bot_id=bot_id)


def posts(uin: int, *times: int) -> list[dict]:
    return [row(f"p{time}", uin, "昵称", time, "说说") for time in times]


def test_each_person_has_one_bot_also_after_a_restart_and_their_posts_stay_in_order(etm, monkeypatch):
    rows = [*posts(11, 1, 5, 6, 7, 11, 12), *posts(12, 2, 8, 10), *posts(13, 3, 9), *posts(14, 4)]
    qq = FakeQQ({"": (rows, "")})
    main = FakeBot()
    records = add_bots(main, 2, 3)
    for bot in (main, *(record.bot for record in records)):
        send = bot.do_api_request
        bot.do_api_request = lambda *args, send=send, **kwargs: sleep(0.01) or send(*args, **kwargs)
    person(11)  # the topics of the others are made with their first posts
    mirror = Mirror(CHAT, 600, main, qq)
    assert not mirror.fetch_page()
    records[1]._membership_cache.clear()
    assert not mirror.send_next(mirror.main)  # nobody gets a bot while it is not known which ones are in the group
    records[1].update_membership(CHAT, True)
    assert mirror.send_next(mirror.bots[1]) and QzoneAuthor.get_by_id(12).bot_id == 2  # kept from the first post on
    with sending(mirror, monkeypatch):
        until(lambda: len(sent_by(main)) == len(rows))

    owners = {11: 1, 12: 2, 13: 3, 14: 3}  # the person of post 4 goes to the bot with 2 posts, not to one with 3 or 6
    assert dict(QzoneAuthor.select(QzoneAuthor.uin, QzoneAuthor.bot_id).tuples()) == owners
    for uin, owner in owners.items():
        own = [post["comm"]["ugckey"].split("_")[2] for post in rows if post["userinfo"]["user"]["uin"] == uin]
        assert [entry for entry in sent_by(main) if entry[0] in own] == [(cell, owner) for cell in own]
    assert {main.senders[author.intro_id] for author in QzoneAuthor.select().where(QzoneAuthor.uin != 11)} == {1}

    qq.pages = {"": (posts(11, 13) + posts(12, 14) + rows, "")}
    mirror = Mirror(CHAT, 600, main, qq)  # after a restart
    assert not mirror.fetch_page()
    with sending(mirror, monkeypatch):
        until(lambda: len(sent_by(main)) == len(rows) + 2)
    assert sorted(sent_by(main)[-2:]) == [("p13", 1), ("p14", 2)]


@pytest.mark.parametrize(
    ("bot_ids", "owners"),
    [((30, 200, 4), {11: 30, 12: 1, 13: 4, 14: 200}), ((30, 200), {11: 1, 12: 30, 13: 200, 14: 30})],
    ids=["two other bots", "one other bot"],
)
def test_people_with_gifs_get_none_of_the_two_bots_that_etm_uses_most_if_there_are_two_others(etm, bot_ids, owners):
    marked = {"picdata": [picture(0), picture(1) | {"type": 2}]}
    rows = [
        row("p1", 11, "昵称", 1, "说说"),
        row("p2", 12, "昵称", 2, "说说", 2),
        row("p3", 13, "昵称", 3, "转发", original={"cell_pic": marked}),
        row("p4", 14, "昵称", 4, "说说", vote={"type": 2}),
        row("p5", 11, "昵称", 5, "动图", pic=marked),
    ]
    main = FakeBot()
    add_bots(main, *bot_ids)  # ETM's order is 200, 30, 4
    mirror = Mirror(CHAT, 600, main, FakeQQ({"": (rows[::-1], "")}))
    assert not mirror.fetch_page()
    while any(mirror.send_next(bot) for bot in mirror.bots):
        pass

    assert dict(QzoneAuthor.select(QzoneAuthor.uin, QzoneAuthor.bot_id).tuples()) == owners


@pytest.mark.parametrize("gone", ["disabled", "not a member", "forbidden"])
def test_the_main_bot_sends_for_a_bot_that_is_gone_until_it_is_back(etm, monkeypatch, gone):
    main = FakeBot()
    (record,) = add_bots(main, 2)
    person(11, 2)
    mirror = Mirror(CHAT, 600, main, qq := FakeQQ({"": (posts(11, 1, 2), "")}))
    assert not mirror.fetch_page()
    send = record.bot.do_api_request
    if gone == "disabled":
        record.disabled = True
    elif gone == "not a member":
        record.update_membership(CHAT, False)
    else:
        record.bot.do_api_request = Mock(side_effect=Forbidden("bot was kicked from the supergroup chat"))
    with sending(mirror, monkeypatch):
        until(lambda: sent_by(main) == [("p1", 1), ("p2", 1)])
        assert QzoneAuthor.get_by_id(11).bot_id == 2 and not QzonePost.select().where(QzonePost.error != "").exists()

        record.disabled, record.bot.do_api_request = False, send
        record.update_membership(CHAT, True)
        qq.pages = {"": (posts(11, 3, 2), "")}
        assert not mirror.fetch_page()
        until(lambda: sent_by(main)[2:] == [("p3", 2)])


@pytest.mark.parametrize("change", ["membership not known", "another bot"])
def test_no_other_bot_sends_for_a_person_whose_post_is_under_way(etm, monkeypatch, change):
    main = FakeBot()
    first, _ = add_bots(main, 2, 3)
    person(11, 2)
    person(12, 1)
    person(13, 3)
    renamed = row("p1", 11, "新昵称", 1, "说说"), row("p2", 11, "新昵称", 2, "说说")
    mirror = Mirror(CHAT, 600, main, FakeQQ({"": ([*renamed, *posts(12, 3), *posts(13, 4)], "")}))
    assert not mirror.fetch_page()
    taken, answer = hold(first.bot)
    if change == "another bot":  # set by hand while the first post's topic is renamed

        def rename(chat_id, message_thread_id, name):
            QzoneAuthor.update(bot_id=3).where(QzoneAuthor.uin == 11).execute()

        main.edit_forum_topic = rename
    with sending(mirror, monkeypatch):
        assert taken.wait(5)
        if change == "membership not known":  # what ETM knew has expired
            first._membership_cache.clear()
        until(lambda: sorted(sent_by(main)) == [("p3", 1), ("p4", 3)])
        sleep(0.1)  # time for the others to look for more
        assert len(main.sends) == 3
        answer.set()
        if change == "membership not known":
            until(lambda: len(sent_by(main)) == 3)
            sleep(0.1)
            assert len(main.sends) == 3  # the second post waits
            first.update_membership(CHAT, True)
        until(lambda: len(sent_by(main)) == 4)
    assert [entry for entry in sent_by(main) if entry[0] in ("p1", "p2")] == [
        ("p1", 2),
        ("p2", 3 if change == "another bot" else 2),
    ]


def test_the_other_bots_go_on_while_one_waits_but_not_far_ahead_of_it(etm, monkeypatch):
    monkeypatch.setattr(mirror_module, "AHEAD", 3)
    main = FakeBot()
    (record,) = add_bots(main, 2)
    person(11, 2)
    person(12, 1)
    mirror = Mirror(CHAT, 600, main, FakeQQ({"": (posts(11, 1, 3, 5) + posts(12, 2, 4, 6), "")}))
    assert not mirror.fetch_page()
    record.bot.do_api_request = Mock(side_effect=RetryAfter(60))
    with sending(mirror, monkeypatch):
        until(lambda: len(sent_by(main)) == 2 and record.bot.do_api_request.called)
        sleep(0.1)  # time for more
    assert sent_by(main) == [("p2", 1), ("p4", 1)] and record.bot.do_api_request.call_count == 1


def test_the_log_names_the_bot_that_telegram_refuses_for_sending_too_fast(etm, caplog):
    main = FakeBot()
    (record,) = add_bots(main, 2)
    for bot, seconds in ((main, 17), (record.bot, 35)):
        bot.do_api_request = Mock(side_effect=[RetryAfter(seconds), {"message_id": seconds}])
    QzoneAuthor.create(uin=11, name="昵称", thread_id=11, bot_id=2)  # the main bot still has to send the first message
    mirror = Mirror(CHAT, 600, main, FakeQQ({"": (posts(11, 1), "")}))
    assert not mirror.fetch_page()
    run_send_loop(mirror, mirror.bots[1])

    assert QzoneAuthor.get().intro_id == 17 and QzonePost.get().message_id == 35
    assert [record.getMessage() for record in caplog.records if record.levelname == "WARNING"] == [
        "Telegram refused QQ Zone bot 1 for sending too fast; next try in 17 s",
        "Telegram refused QQ Zone bot 2 for sending too fast; next try in 35 s",
    ]


def test_efb_stops_after_the_messages_of_all_bots_are_saved(etm, monkeypatch):
    main = FakeBot()
    (record,) = add_bots(main, 2)
    person(11, 2)
    person(12, 1)
    mirror = Mirror(CHAT, 600, main, FakeQQ({"": (posts(11, 1, 3) + posts(12, 2, 4), "")}))
    assert not mirror.fetch_page()
    (taken, answer), (main_taken, main_answer) = hold(record.bot), hold(main)
    monkeypatch.setattr(mirror_module, "SEND_INTERVAL", 60)  # the bots do not wait for each other's pause
    with sending(mirror, monkeypatch):
        assert taken.wait(5) and main_taken.wait(5)
        stop = threading.Thread(target=mirror.stop)
        stop.start()
        until(mirror.stopped.is_set)
        for event in (main_answer, answer):
            sleep(0.05)
            assert stop.is_alive()  # it waits for the later answer too
            event.set()
        stop.join(5)
        assert not stop.is_alive() and sorted(sent_by(main)) == [("p1", 2), ("p2", 1)]
    assert len(main.sends) == 2


def test_the_saved_files_of_a_post_are_fetched_four_at_a_time(etm, monkeypatch, server):
    post = row("p1", 11, "昵称", 1, "九张图", 9)
    for number in range(9):
        saved(server.folder, post, f"p{number}.jpg").write_bytes(b"%d" % number)
    four, running, most, fetch = threading.Barrier(4), [], [], Saved.open

    def fetch_together(self, name):
        running.append(name)
        most.append(len(running))
        if "-p8." not in name:
            four.wait(5)
        answer = fetch(self, name)
        running.remove(name)
        return answer

    monkeypatch.setattr(Saved, "open", fetch_together)
    bot = FakeBot()
    drain(Mirror(CHAT, 600, bot, FakeQQ({"": ([post], "")}), saved=server.saved))

    assert max(most) == 4 and len(most) == 9
    files = {name: file.input_file_content for name, file in bot.sends[-1][-1].items()}
    assert files == {f"p{number}": b"%d" % number for number in range(9)}


def test_only_one_post_with_saved_videos_is_copied_and_sent_at_a_time(etm, monkeypatch, server):
    rows = [row(f"p{time}", 10 + time, "昵称", time, pic={"picdata": [clip(time)]}) for time in (1, 2)]
    rows.append(row("p3", 13, "昵称", 3, "一张图", 1))
    for post, name in zip(rows, ("p0.mp4", "p0.mp4", "p0.jpg")):
        saved(server.folder, post, name).write_bytes(b"saved")
    main = FakeBot()
    records = add_bots(main, 2, 3)
    for number in (1, 2, 3):
        person(10 + number, number)
    mirror = Mirror(CHAT, 600, main, FakeQQ({"": (rows[::-1], "")}), saved=server.saved)
    assert not mirror.fetch_page()
    held = [hold(main), hold(records[0].bot)]
    with sending(mirror, monkeypatch):
        until(lambda: ("p3", 3) in sent_by(main) and any(taken.is_set() for taken, _ in held))
        sleep(0.1)  # time for the other video
        assert server.asked == 2 and len(main.sends) == 2
        for _, answer in held:
            answer.set()
        until(lambda: sorted(sent_by(main)) == [("p1", 1), ("p2", 2), ("p3", 3)])


def forget_topic(bot: FakeBot, monkeypatch, call: str, numbers: set[int]) -> None:
    """Telegram does not know the topic at the bot's calls of this kind with these numbers, counted from 1."""
    answer, count = getattr(bot, call), itertools.count(1)

    def refuse(*args, **kwargs):
        if next(count) in numbers:
            raise BadRequest("Bad Request: message thread not found")
        return answer(*args, **kwargs)

    monkeypatch.setattr(bot, call, refuse)


@pytest.fixture
def clock(monkeypatch):
    """The plugin's clock, which only the waits in ``send_all`` move."""
    clock = SimpleNamespace(now=0, monotonic=lambda: clock.now, time=lambda: 0)
    monkeypatch.setattr(mirror_module, "time", clock)
    return clock


def send_all(mirror: Mirror, clock: SimpleNamespace, bot: Bot | None = None) -> None:
    """Run the send loop of the bot, or of the main bot, until no post waits."""
    waiting = QzonePost.select().where(QzonePost.message_id.is_null(), QzonePost.error.is_null())

    def wait(delay):
        clock.now += delay
        assert clock.now < 5000, "a post waits for ever"
        return not waiting.exists()

    mirror.stopped = SimpleNamespace(wait=wait, is_set=lambda: False)
    mirror.send_loop(bot or mirror.main)


@pytest.mark.parametrize("restart", [False, True], ids=["no restart", "restart"])
def test_nothing_is_sent_into_a_topic_in_its_first_10_seconds(etm, monkeypatch, clock, caplog, restart):
    monkeypatch.setattr(mirror_module, "TOPIC_GAP", 10)
    main = FakeBot()
    add_bots(main, 2)
    person(12, 1)  # so person 11 gets the other bot
    mirror = Mirror(CHAT, 600, main, qq := FakeQQ({"": ([*posts(11, 1, 3), *posts(12, 2)], "")}))
    assert not mirror.fetch_page() and mirror.send_next(mirror.bots[1]) and mirror.send_next(mirror.main)
    assert [entry[0] for entry in main.log] == ["topic", "send"] and sent_by(main) == [("p2", 1)]
    if restart:
        mirror = Mirror(CHAT, 600, main, qq)
        clock.now = mirror_module.START_DELAY  # before which nothing is sent
    else:
        clock.now = 9
        for bot in mirror.bots:
            bot.uin = None
        assert not any(mirror.send_next(bot) for bot in mirror.bots)
        clock.now = 10
    end = clock.now
    take_turns(mirror, clock)
    assert clock.now == end >= 10 and not warnings(caplog, "")
    assert [entry[0] for entry in main.log] == ["topic", "send", "send", "pin", "send", "send"]
    assert sent_by(main) == [("p2", 1), ("p1", 2), ("p3", 2)]


@pytest.mark.parametrize("restart", [False, True], ids=["no restart", "restart"])
@pytest.mark.parametrize(
    ("call", "number"),
    [("do_api_request", 1), ("pin_chat_message", 1), ("do_api_request", 2)],
    ids=["first message", "pin", "post"],
)
def test_a_post_waits_until_telegram_knows_its_new_topic(etm, monkeypatch, clock, caplog, call, number, restart):
    bot = FakeBot()
    forget_topic(bot, monkeypatch, call, {number})
    person(12)
    rows = [row("p1", 11, "昵称", 1, "说说", 1), *posts(12, 2), *posts(11, 3)]
    mirror = Mirror(CHAT, 600, bot, qq := FakeQQ({"": (rows, "")}))
    assert not mirror.fetch_page() and mirror.send_next(mirror.main) and mirror.send_next(mirror.main)
    if restart:
        mirror = Mirror(CHAT, 600, bot, qq)
    else:  # the other person's post goes on, and the next one in the topic waits too
        assert mirror.send_next(mirror.main) and not mirror.send_next(mirror.main)
        assert sent_by(bot) == [("p2", 1)]
    send_all(mirror, clock)

    assert clock.now == (0 if restart else mirror_module.ERROR_DELAY)
    assert [cell for cell, _ in sent_by(bot)] == (["p1", "p2", "p3"] if restart else ["p2", "p1", "p3"])
    author, post = QzoneAuthor.get_by_id(11), QzonePost.get(QzonePost.time == 1)
    assert [entry[0] for entry in bot.log].count("topic") == 1 and len(bot.sends) == 4
    assert ("pin", author.intro_id) in bot.log
    media = {message_id: len(rich.get("media", [])) for _, _, message_id, rich, _ in bot.sends}
    assert media[author.intro_id] == media[post.message_id] == 1  # with the avatar and the picture
    assert warnings(caplog, "") == [
        f"QQ Zone post {post.id} waits, as Telegram does not know its new topic {author.thread_id} yet; next try in 60 s"
    ]


def test_posts_are_left_out_if_telegram_does_not_know_their_new_topic_for_10_minutes(etm, monkeypatch, clock, caplog):
    bot, unknown = FakeBot(), set(range(1, 99))
    forget_topic(bot, monkeypatch, "do_api_request", unknown)
    answer_downloads(monkeypatch, {})
    mirror = Mirror(CHAT, 600, bot, qq := FakeQQ({"": (posts(11, 1, 2), "")}))
    assert not mirror.fetch_page()
    send_all(mirror, clock)

    assert clock.now == 600 and not bot.sends  # the second post does not wait another 10 minutes
    assert {post.error for post in QzonePost.select()} == {"Message thread not found"}
    assert len(warnings(caplog, "waits")) == 10 and len(warnings(caplog, "cannot be sent")) == 2

    unknown.clear()
    qq.pages = {"": (posts(11, 3, 2), "")}
    assert not mirror.fetch_page()
    send_all(mirror, clock)
    assert clock.now == 600 and len(bot.sends) == 2 and sent_by(bot) == [("p3", 1)]


def take_turns(mirror: Mirror, clock: SimpleNamespace) -> None:
    """All bots send, one after the other, until no post waits."""
    while QzonePost.select().where(QzonePost.message_id.is_null(), QzonePost.error.is_null()).exists():
        sent = False
        for bot in mirror.bots:
            sent = mirror.send_next(bot) or sent
            bot.uin = None
        if not sent:
            clock.now += 10
            assert clock.now < 5000, "a post waits for ever"


def refuse_new_topics(bot: FakeBot, clock: SimpleNamespace, monkeypatch) -> list[float]:
    """Telegram never knows a topic made in the test for this bot; the list gets the times of the refused calls."""
    send, times = bot.do_api_request, []

    def request(endpoint, api_kwargs, **kwargs):
        if api_kwargs.get("message_thread_id", 0) >= 1000:
            times.append(clock.now)
            raise BadRequest("Bad Request: message thread not found")
        return send(endpoint, api_kwargs, **kwargs)

    monkeypatch.setattr(bot, "do_api_request", request)
    return times


@pytest.mark.parametrize("restart", [False, True], ids=["no restart", "restart"])
def test_another_bot_sends_all_in_a_new_topic_that_the_main_bot_is_refused_in(etm, monkeypatch, clock, caplog, restart):
    main = FakeBot()
    add_bots(main, 2)
    person(12, 1)
    person(13, 2)
    main.pin_errors = [BadRequest("Bad Request: message to pin not found")]
    refused = refuse_new_topics(main, clock, monkeypatch)
    rows = [row("p1", 11, "昵称", 1, "说说", 1), *posts(12, 2, 4), *posts(13, 3, 6, 7, 8), *posts(11, 5)]
    mirror = Mirror(CHAT, 600, main, qq := FakeQQ({"": (rows, "")}))
    assert not mirror.fetch_page() and mirror.send_next(mirror.main)  # the topic is made for the main bot's person
    assert mirror.send_next(mirror.main)  # and the first message is refused
    if restart:
        mirror = Mirror(CHAT, 600, main, qq)
    mirror.main.uin = None
    take_turns(mirror, clock)

    author = QzoneAuthor.get_by_id(11)
    assert (author.bot_id, author.pinned) == (2, True)  # they keep the other bot, and the main bot keeps its own person
    assert len(refused) == (2 if restart else 1) and clock.now == 60  # the other bot does not ask at once either
    assert sorted(sent_by(main)) == [(f"p{n}", 1 if n in (2, 4) else 2) for n in range(1, 9)]
    in_topic = [
        (main.senders[message], len(rich.get("media", [])))
        for _, thread, message, rich, _ in main.sends
        if thread == author.thread_id
    ]
    assert in_topic == [(2, 1), (2, 1), (2, 0)]  # the first message with the avatar, p1 with its picture, and p5
    assert [cell for cell, _ in sent_by(main) if cell in ("p1", "p5")] == ["p1", "p5"]
    post, topic, told = QzonePost.get(QzonePost.time == 1), author.thread_id, "as Telegram does not know its new topic"
    assert warnings(caplog, "") == [
        f"QQ Zone post {post.id} goes to bot 2, {told} {topic} for bot 1; next try in 60 s"
    ] * (2 if restart else 1) + [
        f"QQ Zone topic {topic}: its first message {author.intro_id} could not be pinned: Message to pin not found"
    ]


def test_another_bot_goes_on_after_the_first_message_if_the_persons_bot_is_refused(etm, monkeypatch, clock, server):
    main = FakeBot()
    records = add_bots(main, 2, 3)
    person(12, 1)
    person(13, 2)
    person(14, 3)
    refused = refuse_new_topics(records[0].bot, clock, monkeypatch)
    animated = row("p3", 11, "昵称", 3, "动图", 3)
    for number in range(3):
        saved(server.folder, animated, f"p{number}.jpg").write_bytes(gif(2))
    rows = [*posts(12, 1, 2), animated, *posts(11, 4), *posts(13, 5), *posts(14, 6, 7)]  # person 11 gets bot 2, then 3
    main.senders[1] = 1
    for number in range(2):  # so that the main bot has the most posts
        QzonePost.create(key=f"0_0_old{number}_0", uin=12, time=0, raw="{}", message_id=1)
    mirror = Mirror(CHAT, 600, main, FakeQQ({"": (rows, "")}), saved=server.saved)
    assert not mirror.fetch_page()
    take_turns(mirror, clock)

    assert refused == [0] and clock.now == 60 and QzoneAuthor.get_by_id(11).bot_id == 3
    topic = QzoneAuthor.get_by_id(11).thread_id
    assert [main.senders[message] for _, thread, message, *_ in main.sends if thread == topic] == [1, 3, 3]
    assert sent_by(main)[-2:] == [("p3", 3), ("p4", 3)] and ("p5", 2) in sent_by(main)
    # The refused call counts no GIFs, and the other bot sends them in the post's full form
    assert [len(bot.gifs) for bot in mirror.bots] == [0, 0, 3]


@pytest.mark.parametrize("others", [2, 12])
def test_each_bot_is_asked_once_before_the_posts_of_a_new_topic_are_left_out(etm, monkeypatch, clock, caplog, others):
    main = FakeBot()
    records = add_bots(main, *range(2, 2 + others))
    asked = [refuse_new_topics(bot, clock, monkeypatch) for bot in (main, *(record.bot for record in records))]
    answer_downloads(monkeypatch, {})
    mirror = Mirror(CHAT, 600, main, FakeQQ({"": (posts(11, 1, 2), "")}))
    assert not mirror.fetch_page()
    take_turns(mirror, clock)

    assert not main.sends and {post.error for post in QzonePost.select()} == {"Message thread not found"}
    first = sorted(times[0] for times in asked)
    assert first == [60 * number for number in range(others + 1)]  # every bot has its try, a minute after the last one
    assert sorted(len(times) for times in asked)[:-1] == [1] * others and clock.now == max(600, 60 * others)
    assert len(warnings(caplog, "goes to bot")) == others


def test_a_person_with_gifs_gets_no_bot_that_etm_uses_most_when_another_is_refused(etm, monkeypatch, clock):
    main = FakeBot()
    records = add_bots(main, 2, 3, 4)
    asked = {bot.me.id: refuse_new_topics(bot, clock, monkeypatch) for bot in (main, *(each.bot for each in records))}
    answer_downloads(monkeypatch, {})
    animated = row("p1", 11, "昵称", 1, "动图", pic={"picdata": [picture(0) | {"type": 2}]})
    mirror = Mirror(CHAT, 600, main, FakeQQ({"": ([animated], "")}))
    assert not mirror.fetch_page()
    take_turns(mirror, clock)
    assert asked[1] == [0] and asked[2] == [] and {asked[3][0], asked[4][0]} == {60, 120}
    assert QzoneAuthor.get().bot_id in (3, 4)


@pytest.mark.parametrize("text", ["Message to edit not found", "Message can't be edited"])
def test_the_bot_that_sent_a_first_message_edits_it_after_a_rename(etm, monkeypatch, clock, caplog, text):
    main = FakeBot()
    (record,) = add_bots(main, 2)
    person(11, 2)
    edits = {1: Mock(side_effect=BadRequest(text)), 2: Mock(return_value={"message_id": 1})}
    for bot in (main, record.bot):
        monkeypatch.setattr(bot, "do_api_request", edits[bot.me.id])
    mirror = Mirror(CHAT, 600, main, FakeQQ({}))
    author = QzoneAuthor.get()
    mirror.rename(author, "新昵称", mirror.bots[1])
    assert [edits[bot].call_count for bot in (1, 2)] == [1, 1] and not warnings(caplog, "")
    assert edits[2].call_args.args == ("editMessageText",) and QzoneAuthor.get().name == "新昵称"

    edits[2].side_effect = BadRequest(text)
    mirror.rename(author, "第三个", mirror.bots[1])
    assert warnings(caplog, "") == [f"QQ Zone topic 11: its first message could not be edited: {text}"]


def test_a_person_gets_another_bot_if_theirs_is_gone_and_the_main_bot_was_refused(etm, monkeypatch, clock):
    main = FakeBot()
    records = add_bots(main, 2, 3)
    refused = refuse_new_topics(main, clock, monkeypatch)
    mirror = Mirror(CHAT, 600, main, FakeQQ({"": (posts(11, 1), "")}))
    assert not mirror.fetch_page()
    take_turns(mirror, clock)
    owner = QzoneAuthor.get().bot_id
    next(record for record in records if record.bot_id == owner).update_membership(CHAT, False)
    mirror.qq.pages = {"": (posts(11, 2), "")}
    assert not mirror.fetch_page()
    take_turns(mirror, clock)
    assert refused == [0] and sent_by(main) == [("p1", owner), ("p2", 5 - owner)]


def test_a_rename_waits_too_if_the_topic_is_new(etm, monkeypatch, clock):
    bot = FakeBot()
    forget_topic(bot, monkeypatch, "edit_forum_topic", {1, 3})
    mirror = Mirror(CHAT, 600, bot, qq := FakeQQ({"": (posts(11, 1), "")}))
    for now, name in ((0, "昵称"), (590, "新昵称"), (1000, "第三个")):
        clock.now = now
        qq.pages = {"": ([row(f"n{now}", 11, name, now + 1, "说说")], "")}
        assert not mirror.fetch_page()
        send_all(mirror, clock)
        assert clock.now == (650 if now == 590 else now)
    # 1000 seconds after the topic was made the answer is a refusal, after which the QQ number is tried
    assert [name for kind, _, name in (entry[:3] for entry in bot.log if entry[0] == "rename")] == ["新昵称", "11"]
    assert len(sent_by(bot)) == 3


def test_a_post_is_left_out_at_once_if_telegram_does_not_know_its_older_topic(etm, monkeypatch, clock):
    bot = FakeBot()
    person(11)
    mirror = Mirror(CHAT, 600, bot, FakeQQ({"": (posts(11, 1, 2, 3), "")}))
    assert not mirror.fetch_page()
    forget_topic(bot, monkeypatch, "do_api_request", {2})
    send_all(mirror, clock)
    assert clock.now == 0 and [cell for cell, _ in sent_by(bot)] == ["p1", "p3"]
    assert QzonePost.get(QzonePost.time == 2).error == "Message thread not found"
