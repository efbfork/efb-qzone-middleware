"""The plugin's tables, kept in ETM's own database next to ETM's tables."""

from __future__ import annotations

from efb_telegram_master.db import BaseModel, database
from peewee import AutoField, BigIntegerField, BooleanField, IntegerField, TextField


class QzonePost(BaseModel):
    """One row of the friend feed, as the feed returned it."""

    id = AutoField()
    key = TextField(unique=True)  # comm.ugckey
    uin = BigIntegerField()  # the poster
    time = BigIntegerField()  # comm.time, Unix seconds
    raw = TextField()  # the row's JSON
    message_id = BigIntegerField(null=True)  # 0 once ETM has the post; ETM's message log has the message's ID
    error = TextField(null=True)  # why it was left out

    class Meta:
        table_name = "qzone_post"


class QzoneAuthor(BaseModel):
    """A poster's topic in the target group."""

    uin = BigIntegerField(primary_key=True)
    name = TextField()  # the topic name last set
    refused = TextField(null=True)  # the nickname Telegram does not take as a topic name, so that name is the QQ number
    thread_id = BigIntegerField()
    intro_id = BigIntegerField(null=True)  # the pinned first message; 0 if it is not known whether it arrived
    pinned = BooleanField(default=False)  # Telegram answered the pin of the first message (pinned, or refused)

    class Meta:
        table_name = "qzone_author"


class QzoneFetch(BaseModel):
    """Where reading the feed stands; a single row with id 1."""

    id = IntegerField(primary_key=True)
    cursor = TextField(null=True)  # attach_info of the next page; None when no pass is under way
    stop_at = BigIntegerField(null=True)  # a pass ends at a page reaching this post time; None: at the end
    backfilled = BooleanField(default=False)  # the first pass reached the end of the feed

    class Meta:
        table_name = "qzone_fetch"


def create_tables() -> None:
    database.create_tables([QzonePost, QzoneAuthor, QzoneFetch], safe=True)
    QzoneFetch.get_or_create(id=1)
