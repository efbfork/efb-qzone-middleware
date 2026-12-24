"""EFB middleware that mirrors the QQ Zone friend feed into a Telegram forum group, one topic per poster.

It runs inside the EFB process next to EFB Telegram Master (ETM) and the QQ plugin: it reads the feed through the QQ
client's ``get_qzone_feeds`` action, keeps every row in ETM's database, and posts through ETM's bots.
"""

from __future__ import annotations

import logging
import threading

from ehforwarderbot import Message, coordinator, utils
from ehforwarderbot.middleware import Middleware
from ehforwarderbot.types import InstanceID, ModuleID
from ruamel.yaml import YAML

from .mirror import Mirror, Saved

__version__ = "0.1.0"

log = logging.getLogger(__name__)


class QzoneMirrorMiddleware(Middleware):
    """Passes every message through unchanged; only starts and stops the mirror."""

    middleware_id = ModuleID("qzone.mirror")
    middleware_name = "QQ Zone Mirror"
    __version__ = __version__

    def __init__(self, instance_id: InstanceID | None = None):
        super().__init__(instance_id)
        path = utils.get_config_path(self.middleware_id)
        config = (YAML(typ="safe").load(path) if path.exists() else None) or {}
        if not config.get("enabled", True) or not config.get("chat"):
            log.info("QQ Zone mirror: turned off or no chat in %s; staying idle", path)
            return
        saved = None
        if config.get("saved_url"):
            saved = Saved(config["saved_url"], config.get("saved_user"), config.get("saved_password_file"))
        self.mirror = Mirror(int(config["chat"]), int(config.get("poll_interval", 600)), saved=saved)
        # EFB does not tell middlewares that it stops, only channels, the master first. ETM then waits a few seconds
        # for its bots' calls: too short for the upload of a video, which it would send again after the restart.
        stop_master = coordinator.master.stop_polling

        def stop_polling() -> None:
            try:
                self.mirror.stop()
            finally:
                stop_master()

        coordinator.master.stop_polling = stop_polling
        threading.Thread(target=self.mirror.run, name="qzone mirror", daemon=True).start()

    def process_message(self, message: Message) -> Message | None:
        return message
