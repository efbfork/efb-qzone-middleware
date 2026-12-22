"""The plugin's tables, kept in ETM's own database next to ETM's tables."""

from __future__ import annotations

from efb_telegram_master.db import BaseModel, database
from efb_telegram_master.db_runtime import current_schema
from peewee import AutoField, BigIntegerField, BooleanField, IntegerField, TextField
from playhouse.migrate import SchemaMigrator, migrate


class QzonePost(BaseModel):
    """One row of the friend feed, as the feed returned it."""

    id = AutoField()
    key = TextField(unique=True)  # comm.ugckey
    uin = BigIntegerField()  # the poster
    time = BigIntegerField()  # comm.time, Unix seconds
    raw = TextField()  # the row's JSON
    message_id = BigIntegerField(null=True)  # the Telegram message, once sent
    error = TextField(null=True)  # why Telegram refused it; once sent, why its message was not edited to show its time
    dated = BooleanField(null=True)  # the message starts with the post's time; None: not sent, or by an older version

    class Meta:
        table_name = "qzone_post"


class QzoneAuthor(BaseModel):
    """A poster's topic in the target group."""

    uin = BigIntegerField(primary_key=True)
    name = TextField()  # the topic name last set
    refused = TextField(null=True)  # the nickname Telegram does not take as a topic name, so that name is the QQ number
    thread_id = BigIntegerField()
    intro_id = BigIntegerField(null=True)  # the pinned first message
    pinned = BooleanField(default=False)  # Telegram answered the pin of the first message (pinned, or refused)
    bot_id = BigIntegerField(null=True)  # the bot that sends their posts; None: chosen when their next post is sent

    class Meta:
        table_name = "qzone_author"
        only_save_dirty = True  # so that saving a new name does not undo a change made to bot_id meanwhile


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
    for field in (QzonePost.dated, QzoneAuthor.refused, QzoneAuthor.bot_id):
        table = field.model._meta.table_name
        columns = {column.name for column in database.get_columns(table, schema=current_schema(database.obj))}
        if field.name not in columns:  # a table made by a version without it
            migrate(SchemaMigrator.from_database(database.obj).add_column(table, field.name, field))
    QzoneFetch.get_or_create(id=1)
