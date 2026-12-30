"""The plugin's tables, kept in ETM's own database next to ETM's tables."""

from __future__ import annotations

from efb_telegram_master.db import BaseModel, database
from efb_telegram_master.db_runtime import current_schema
from peewee import SQL, AutoField, BigIntegerField, BooleanField, IntegerField, TextField
from playhouse.migrate import SchemaMigrator, migrate


# peewee reads each model's Meta and takes it off the class, so it overrides nothing and cannot inherit BaseModel.Meta.
class QzonePost(BaseModel):
    """One row of the friend feed, as the feed returned it, or a shared post in the same shape."""

    id = AutoField()
    key = TextField(unique=True)  # comm.ugckey
    uin = BigIntegerField()  # the poster
    time = BigIntegerField()  # comm.time, Unix seconds
    # the row's JSON; the column's name hides peewee's Model.raw(), which nothing calls on this table
    raw = TextField()  # pyrefly: ignore[bad-override]
    # 0 once ETM has the post, -1 to have its message edited; ETM's message log has the message's ID
    message_id = BigIntegerField(null=True)
    error = TextField(null=True)  # why it was left out
    dated = BooleanField(null=True)  # the message starts with the post's time; None: not sent
    source = TextField(constraints=[SQL("DEFAULT 'feed'")])  # "share": from a share, not sent until the feed has it

    class Meta:  # pyrefly: ignore[bad-override]
        table_name = "qzone_post"


class QzoneAuthor(BaseModel):
    """A poster's topic in the target group."""

    uin = BigIntegerField(primary_key=True)
    name = TextField()  # the topic name last set
    refused = TextField(null=True)  # the nickname Telegram does not take as a topic name, so that name is the QQ number
    thread_id = BigIntegerField()
    intro_id = BigIntegerField(null=True)  # the pinned first message; 0 if it is not known whether it arrived
    pinned = BooleanField(default=False)  # Telegram answered the pin of the first message (pinned, or refused)

    class Meta:  # pyrefly: ignore[bad-override]
        table_name = "qzone_author"


class QzoneFetch(BaseModel):
    """Where reading the feed stands; a single row with id 1."""

    id = IntegerField(primary_key=True)
    cursor = TextField(null=True)  # attach_info of the next page; None when no pass is under way
    stop_at = BigIntegerField(null=True)  # a pass ends at a page reaching this post time; None: at the end
    backfilled = BooleanField(default=False)  # the first pass reached the end of the feed

    class Meta:  # pyrefly: ignore[bad-override]
        table_name = "qzone_fetch"


def create_tables() -> None:
    database.create_tables([QzonePost, QzoneAuthor, QzoneFetch], safe=True)
    for field in (QzonePost.dated, QzoneAuthor.refused):
        table = field.model._meta.table_name
        columns = {column.name for column in database.get_columns(table, schema=current_schema(database.obj))}
        if field.name not in columns:  # a table made by a version without it
            migrate(SchemaMigrator.from_database(database.obj).add_column(table, field.name, field))
    QzoneFetch.get_or_create(id=1)
