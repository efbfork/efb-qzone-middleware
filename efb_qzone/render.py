"""Turn a QQ Zone feed row into the HTML of a Telegram rich message (sendRichMessage)."""

from __future__ import annotations

import datetime
import json
import re
from dataclasses import dataclass
from html import escape
from pathlib import Path
from typing import Any

from efb_telegram_master.outbound import RICH_MEDIA_SLOT

Json = dict[str, Any]  # an object of QQ Zone's JSON: a feed row, or a part of one
Faces = dict[int, dict[str, str]]  # the QQ plugin's custom emoji, by QQ face id

# Qzone face code -> [QQ face id, or the emoji itself, and the face's name], from koishijs/QFace.
FACES: dict[str, list[str]] = json.loads(Path(__file__).with_name("qzone_faces.json").read_text("utf-8"))
TOKEN_RE = re.compile(r"\[em\]e(?P<code>\d+)\[/em\]|@\{uin:\d+,nick:(?P<nick>[^}]*)\}")
AUTHOR_RE = re.compile(r"qzone\.qq\.com/(\d+)/")
LINK_RE = re.compile(r"https?://(user\.qzone\.qq\.com/\d+/(?:mood|blog|photo)/[0-9A-Za-z]+)")
BEIJING = datetime.timezone(datetime.timedelta(hours=8))
LONG_QUOTE = 300  # characters; a longer original is quoted collapsed
# The whole text of an original that QQ does not hand out ("in internal testing", "cannot be viewed for now")
STAND_INS = {"功能内测中，内容暂不支持查看。", "抱歉，此转发动态暂时无法查看。"}
# A sign that shows. The others are blanks, control signs, what Unicode calls default ignorable, U+2800 and U+FFFC, and
# the marks U+030A, U+0333 and U+033F, which Telegram takes out of every text like U+2028 to U+202E.
VISIBLE_RE = re.compile(
    r"[^\s\x00-\x1f\x7f-\x9f\xad\u030a\u0333\u033f\u034f\u061c\u115f\u1160\u17b4\u17b5\u180b-\u180f\u200b-\u200f"
    r"\u2028-\u202e\u2060-\u206f\u2800\u3164\ufe00-\ufe0f\ufeff\uffa0\ufffc\U0001bca0-\U0001bca3"
    r"\U0001d173-\U0001d17a\U000e0000-\U000e0fff]"
)


@dataclass(frozen=True)
class Media:
    id: str  # its place in the post, which also names its saved file
    kind: str  # "photo" or "video"
    url: str
    size: tuple[int, int] = (0, 0)  # width and height, of a video those of its cover; 0 when the feed has none
    still: bool = False  # a video from among the pictures: the feed also has a still picture of it
    duration: int = 0  # a video's length in seconds; 0 when the feed does not know it


def text_html(text: str, faces: Faces) -> str:
    """Escape ``text`` and turn its faces and @-mentions into emoji and bold names."""
    out: list[str] = []
    position = 0
    for match in TOKEN_RE.finditer(text):
        out.append(escape(text[position : match.start()]))
        if match["code"]:
            out.append(face_html(match["code"], faces))
        else:  # a full-width ＠, so that Telegram does not take the name for a Telegram username
            out.append(f"<b>＠{escape(match['nick'])}</b>")
        position = match.end()
    out.append(escape(text[position:]))
    return "".join(out).replace("\n", "<br/>")


def face_html(code: str, faces: Faces) -> str:
    """The bridge's custom emoji for a QQ face, else its emoji or name."""
    face, name = FACES.get(code, (None, "[表情]"))
    if face is None:
        return name
    if not face.isdigit():
        return face  # a Unicode emoji
    custom = faces.get(int(face))
    if custom is None:
        return escape(name)
    return f'<tg-emoji emoji-id="{escape(custom["custom_emoji_id"])}">{custom["emoji"]}</tg-emoji>'


def videos(media_id: str, data: Json | None, still: bool = False) -> list[Media]:
    """The video, if there is one. The feed does not have its size, but that of its cover, which has the same shape."""
    if not data or not (url := data.get("videourl")):
        return []
    cover = (data.get("coverurl") or {}).get("1") or {}
    size = (cover.get("width") or 0, cover.get("height") or 0)
    return [Media(media_id, "video", url, size, still, round((data.get("videotime") or 0) / 1000))]


def photos(picdata: list[Json] | Json | None, prefix: str, stills: frozenset[str]) -> list[Media]:
    """The pictures. One that holds a video gives the video, or its still picture if its id is in ``stills``."""
    if isinstance(picdata, dict):  # a share card has one picture
        picdata = [picdata]
    items: list[Media] = []
    for photo in picdata or []:
        sizes = photo.get("photourl") or {}
        full = sizes.get("1") or sizes.get("0") or {}  # "1" is full size on m.qpic.cn
        if url := full.get("url"):
            size = (full.get("width") or 0, full.get("height") or 0)
            item = Media(f"{prefix}{len(items)}", "photo", url, size)
            video: list[Media] = [] if item.id in stills else videos(item.id, photo.get("videodata"), still=True)
            items += video or [item]
    return items


def shown(items: list[Media], dropped: frozenset[str], documents: frozenset[str]) -> list[Media]:
    """The items without those in ``dropped``. Those in ``documents`` come last: Telegram Desktop and iOS do not show a
    document among pictures."""
    return sorted((item for item in items if item.id not in dropped), key=lambda item: item.id in documents)


def media_html(items: list[Media], dropped: frozenset[str]) -> str:
    """A place for each item that is shown, into which ETM puts the files in their order, and a note for the others."""
    lost = sum(item.id in dropped for item in items)
    return RICH_MEDIA_SLOT * (len(items) - lost) + (f"<p><i>[{lost} 个图片或视频无法加载]</i></p>" if lost else "")


def link_html(key: str | None) -> str:
    """A link to the post in QQ Zone (for an album upload, to the album) made from ``key``, the row's like key for it."""
    # A post's or blog's key is its address; an album upload's is .../batchphoto/<album>/<upload>
    link = LINK_RE.fullmatch(re.sub(r"/batchphoto/([^/]+)/.+", r"/photo/\1", key or ""))
    return f' <a href="https://{link[1]}">查看原动态</a>' if link else ""


def more_html(pic: Json | None, key: str | None) -> str:
    """The feed gives at most 9 pictures; say so when the post has more, with a link to it."""
    shown, total = len((pic or {}).get("picdata") or []), (pic or {}).get("uploadnum") or 0
    if total <= shown:
        return ""
    return f"<p><i>共 {total} 张照片，动态里只有前 {shown} 张</i>{link_html(key)}</p>"


def render(
    post: Json,
    faces: Faces,
    dated: bool = False,
    dropped: frozenset[str] = frozenset(),
    stills: frozenset[str] = frozenset(),
    documents: frozenset[str] = frozenset(),
) -> tuple[str, list[Media]]:
    """The HTML and its media, in the order of their places in it, for one feed row; ``dated`` starts it with the post's
    time, ``dropped`` media show as a note, videos in ``stills`` show as their still picture, pictures in ``documents``
    as files."""
    blocks: list[str] = []
    media: list[Media] = []

    def add_media(items: list[Media]) -> None:
        media.extend(shown(items, dropped, documents))
        blocks.append(media_html(items, dropped))

    comm = post.get("comm") or {}
    if remark := (post.get("remark") or {}).get("remark"):  # album uploads: "上传了1张照片到相册《…》"
        blocks.append(f"<p><i>{escape(remark)}</i></p>")
    if text := (post.get("summary") or {}).get("summary"):
        blocks.append(f"<p>{text_html(text, faces)}</p>")
    if card := post.get("cell_left_thumb"):  # a shared link or mini-app card
        title, url = escape(card.get("title") or ""), card.get("actionturl")
        if VISIBLE_RE.search(title):
            blocks.append(f'<h3><a href="{escape(url)}">{title}</a></h3>' if url else f"<h3>{title}</h3>")
        if card.get("summary"):
            blocks.append(f"<p>{escape(card['summary'])}</p>")
        add_media(photos(card.get("picdata"), "c", stills))
    add_media(videos("v0", post.get("video")) + photos((post.get("pic") or {}).get("picdata"), "p", stills))
    blocks.append(more_html(post.get("pic"), comm.get("curlikekey")))

    original = post.get("original") or {}
    if original.keys() & {"cell_summary", "cell_pic", "cell_video", "cell_userinfo"}:  # a repost: quote the original
        quote = ((original.get("cell_summary") or {}).get("summary") or "").removeprefix("：")
        author = ((original.get("cell_userinfo") or {}).get("user") or {}).get("nickname")
        if not author and (match := AUTHOR_RE.search(comm.get("orglikekey") or "")):
            author = f"QQ {match[1]}"  # the original is not shown in the feed; only its author's number is
        cite = f"<cite>{escape(author)}</cite>" if author else ""
        tag = "blockquote expandable" if len(quote) > LONG_QUOTE else "blockquote"
        items = videos("ov0", original.get("cell_video"))
        items += photos((original.get("cell_pic") or {}).get("picdata"), "o", stills)
        if quote.strip() in STAND_INS:
            body = f"<i>QQ 没有提供原动态的内容</i>{link_html(comm.get('orglikekey'))}"
        elif VISIBLE_RE.search(quote):
            body = text_html(quote, faces)
        else:  # Telegram refuses a quote without text
            kinds = {item.kind for item in items}
            body = "[图片]" if "photo" in kinds else "[视频]" if kinds else "[原动态没有可以显示的内容]"
        blocks.append(f"<{tag}>{body}{cite}</blockquote>")
        add_media(items)
        blocks.append(more_html(original.get("cell_pic"), comm.get("orglikekey")))

    html = "".join(blocks)
    if not media and not VISIBLE_RE.search(re.sub(r"<[^>]*>", "", html)):  # Telegram refuses a message without text
        html = "<p><i>[这条动态没有可以显示的内容]</i></p>"
    if dated:
        when = datetime.datetime.fromtimestamp(comm["time"], BEIJING)
        html = f"<p><code>{when:%Y-%m-%d %H:%M:%S}</code></p>{html}"
    return html, media


def render_intro(
    uin: int,
    name: str,
    link: tuple[str, str] | None,
    dropped: frozenset[str] = frozenset(),
    documents: frozenset[str] = frozenset(),
    **_,  # what else render() takes changes nothing here
) -> tuple[str, list[Media]]:
    """The first, pinned message of a poster's topic: avatar, nickname, QQ number and where the chat with them is."""
    avatar = Media("a0", "photo", f"https://q1.qlogo.cn/g?b=qq&nk={uin}&s=640")
    if link:
        chat = f'<p>和 TA 的聊天：<a href="{escape(link[0])}">{escape(link[1])}</a></p>'
    else:
        chat = "<p>没有找到和 TA 的聊天。</p>"
    html = f"{media_html([avatar], dropped)}<h3>{escape(name)}</h3><p>QQ：{uin}</p>{chat}"
    return html, shown([avatar], dropped, documents)
