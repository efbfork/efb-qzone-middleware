"""EFB middleware that mirrors the QQ Zone friend feed into a Telegram forum group, one topic per poster.

It runs inside the EFB process next to EFB Telegram Master (ETM) and the QQ plugin: it reads the feed through the QQ
client's ``get_qzone_feeds`` action, keeps every row in ETM's database, and hands the posts over to ETM to send.
"""

from __future__ import annotations

import logging
import threading
from typing import TYPE_CHECKING, cast, override

from ehforwarderbot import Message, coordinator, utils
from ehforwarderbot.middleware import Middleware
from ehforwarderbot.types import InstanceID, ModuleID
from ruamel.yaml import YAML

from .mirror import Mirror, Saved
from .render import Json

if TYPE_CHECKING:
    from efb_telegram_master import TelegramChannel

__version__ = "0.1.0"

log = logging.getLogger(__name__)


class QzoneMirrorMiddleware(Middleware):
    """Passes every message through unchanged; starts and stops the mirror, and gives its stored posts to other modules."""

    middleware_id = ModuleID("qzone.mirror")
    middleware_name = "QQ Zone Mirror"
    __version__ = __version__
    mirror: Mirror | None = None  # None: turned off

    def __init__(self, instance_id: InstanceID | None = None) -> None:
        super().__init__(instance_id)
        path = utils.get_config_path(self.middleware_id)
        config = (YAML(typ="safe").load(path) if path.exists() else None) or {}
        if not config.get("enabled", True) or not config.get("chat"):
            log.info("QQ Zone mirror: turned off or no chat in %s; staying idle", path)
            return
        saved = upload = None
        if config.get("saved_url"):
            saved = Saved(config["saved_url"], config.get("saved_user") or "", config.get("saved_password_file") or "")
        if config.get("upload_url"):
            login = config.get("upload_user") or "", config.get("upload_password_file") or ""
            upload = Saved(config["upload_url"], *login)
        chat, interval = int(config["chat"]), int(config.get("poll_interval", 600))
        mirror = self.mirror = Mirror(chat, interval, saved=saved, upload=upload)
        # EFB does not tell middlewares that it stops, only channels, the master first. A post that ETM has but that is
        # not marked yet would be sent again after the restart.
        master = cast("TelegramChannel", coordinator.master)
        stop_master = master.stop_polling

        def stop_polling() -> None:
            try:
                mirror.stop()
            finally:
                stop_master()

        # replacing this one object's method is the point
        master.stop_polling = stop_polling  # pyrefly: ignore[method-assign]
        threading.Thread(target=mirror.run, name="qzone mirror", daemon=True).start()

    def shared_post(self, uin: int, post_id: str) -> Json | None:
        """The stored post ``post_id`` of the QQ number ``uin`` in the shape in which QQ Zone's public page has it
        (``cell_comm``, ``cell_summary``, ...), or None if it is not stored or something of it is missing. Its saved
        pictures and videos have the address of the saved file, to be read with ``saved_headers``."""
        return self.mirror.shared_post(uin, post_id) if self.mirror else None

    def keep_shared_post(self, page: Json) -> None:
        """Store a post that was read from QQ Zone's public page, given as the page has it (``cell_comm``, ...), for
        ``shared_post``. One that is stored already stays as it is. The mirror sends it only once the feed gives it."""
        if self.mirror:
            self.mirror.keep_shared_post(page)

    def saved_headers(self, address: str) -> dict[str, str] | None:
        """The request headers, with the login if there is one, for a saved file's address; None for any other address.
        To be sent to that address only, not to one that it redirects to."""
        saved = self.mirror and self.mirror.saved
        return saved.login() if saved and address.startswith(saved.folder) else None

    @override
    def process_message(self, message: Message) -> Message | None:
        return message
