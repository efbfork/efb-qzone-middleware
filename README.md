# efb-qzone-middleware

EFB middleware that mirrors your QQ Zone friend feed into a Telegram forum group, with one topic per poster.

- Reads the feed through the QQ client's `get_qzone_feeds` action, using your own QQ login. The first run reads the
  whole feed back to its end. After that, it reads from the newest post until it reaches posts it already has, every
  `poll_interval` seconds. Pages are read 10 seconds apart.
- Stores every post (its raw JSON plus key, poster and time) in three tables in ETM's database, through ETM's own
  database connection. Where reading stopped is saved with each page, so a restart carries on from there.
- After the first full read, it hands the stored posts over to ETM, oldest first. It waits while a read is under way, so
  that posts found on a later page do not come after newer ones. Each post is one Telegram rich message: text,
  QQ faces (as the custom emoji the QQ plugin uses, or as emoji or `/name`), pictures and videos, shared links, and
  reposts shown as a quote with the original poster's name, followed by the original's pictures or video. A post with
  more pictures than the 9 the feed carries says so and links to the post in QQ Zone, or to the album if it is an
  album upload. For some originals QQ gives only a notice that they cannot be viewed; the quote then says that QQ did
  not provide the content and links to the original.
- The plugin puts each post into ETM's queue, marks it as handed over and goes on with the next one. It does not wait
  for Telegram's answer. ETM sends the posts of a topic one after the other in this order, keeps to Telegram's limits,
  tries again when there is no connection, and sends what still waits after a restart. Only after three failed tries in
  a row may the next post go first. The topics are sent side by side, so posts of different posters can arrive in
  another order.
- ETM chooses the bot for each post: the auxiliary bot that sent the poster's last one, else the main bot, else another
  auxiliary bot. It passes over a bot that is disabled, not in the group, or told by Telegram to wait. Topics, their
  first messages and pins are left to the main bot. A post is edited by the bot that sent it.
- ETM records each post in its message log, under the chat `qzone.mirror <QQ number>` and the post's key. The ID of the
  Telegram message is only there.
- A post handed over more than an hour after it was posted starts with its time in Beijing time (`YYYY-MM-DD HH:MM:SS`,
  monospace).
- Each poster gets a topic, created with their first post. Its name is their nickname, or their QQ number if Telegram
  refuses the nickname (for example one of invisible characters). The topic's first message is sent 10 seconds later, as
  Telegram may refuse a message in a topic that it has just made, and is pinned. It shows their avatar, nickname, QQ
  number and a link to the bridged chat with them (for a linked group without topics, to their newest message there), or
  says that there is none. Both keep their name when the nickname changes later. No post is handed over until Telegram
  has answered to a new topic, its first message and its pin.
- The plugin downloads the pictures and videos and uploads them; Telegram gets no links to QQ. A file that cannot be
  downloaded, or that is too large together with the others, is left out, with a note in the message and a warning in
  the log. A file that Telegram refuses is left out by ETM, and only ETM's log says so.
- QQ's links to videos expire 6 hours after the feed is read. Pictures and videos can be saved in a folder on a WebDAV
  server (`saved_url`, see [Configure](#configure)). A saved file is used instead of the one from its link. If the
  server has the folder but not the file (404), the link is used. If the folder is missing too, for example because the
  server's disk is not mounted, the post waits and is tried again a minute later, for as long as that lasts. The same
  goes for a server that does not answer, or answers with another error. It does not go for a post whose files the mirror
  saves itself: however old it is, it is sent from its links, without asking the server.
- A saved file is `<first two characters of the name>/<name>` in that folder. Its name is
  `<SHA-256 of the post's key, in hexadecimal>-<place>`, with the ending `.jpg` for a picture of any type and `.mp4` for
  a video. The place is `v0` for the post's own video, `p0`, `p1` and so on for its pictures in the feed's order, `c0`
  for the picture of a shared link, and `ov0`, `o0`, `o1` and so on for the same in the original it reposts.
- With `upload_url` (see [Configure](#configure)) the plugin saves the files of the posts it reads from the feed from
  then on, under these names, whether it can send them or not. It does so beside the sending, every `poll_interval`
  seconds: it reads each file from its link into a temporary file, whatever its size, uploads it and checks its size on
  the server. A post keeps its mark in the database until all its files are there, so a server that is down or a restart
  only puts the saving off. A video link expires after 6 hours, though: a server that is away for longer costs those
  videos. A file for which QQ answers with an error or with its placeholder for a withdrawn one is not saved, with a
  warning in the log. Posts stored before `upload_url` was set are not saved.
- A message that went without a file, for example a video over 50 MB, which is not downloaded for sending, is edited
  once the post's files are saved, if one that it lacks is there (with `saved_url`). This too happens beside the sending.
  The edit can only upload a video over 50 MB through a local Bot API server.
- One message can upload 2000 MB if ETM sends through a local Bot API server (its flag `local_tdlib_api`), else 50 MB.
- Telegram takes an uploaded picture only up to 10 MB, up to 10000 pixels in width and height together, and up to 20
  times as long as wide. For a picture over a limit that is at most 3.5 times as long as wide, ETM makes a smaller copy,
  a JPEG of at most 2560 pixels on its longer side, and only that copy is sent. Longer pictures, GIFs and pictures that
  ETM cannot make smaller are uploaded as documents if they are over a limit. The message shows these below its other
  pictures.
- A GIF with more than one frame is sent as an animation, so that it moves in Telegram too. Telegram takes no GIF under
  10 KB as an animation in such a message, and at most 10 uploaded GIFs from a bot in 5 minutes, over all its chats. So
  a smaller GIF, and any after the tenth in a message, is sent as a still picture.
- A video is sent with its length and the width and height of its cover, as far as the feed has them.
  Without them Telegram shows large videos as a square.
- For each message the plugin copies the saved files, 4 at a time, to unnamed temporary files, which are gone when ETM
  has its own copy, and also when EFB stops or is killed. A file over 1 MB is copied in parts, several at the same time,
  if the server answers range requests; there are at most 8 connections to it. Where `/tmp` is in memory the files take
  memory. What the plugin downloads from QQ it keeps in memory, up to 50 MB a file. ETM keeps its copy on the disk until
  the message is sent, so the disk needs room for the files of all posts that wait, for example after the first full
  read.
- A picture that holds a video is sent as that video, from the saved file or else downloaded from its link.
- A post that Telegram refuses is held by ETM with its files and Telegram's reason, and the later posts go on. ETM's
  `docs/delivery-recovery.md` says how to look at held messages. If Telegram's answer to a post is lost, ETM sends it
  once more, so it may come twice. If the second answer is lost too, ETM holds it.
- A post that the plugin cannot turn into a message, or whose topic or topic's first message Telegram refuses, is left
  out with the reason in `error` and a warning in the log. When a post fails in another way, for example because the
  server of saved files does not answer or ETM's disk is full, it is tried again a minute later, and the later posts
  wait for it.
- If the answer to a topic's first message is lost twice, the posts go on, and that message stays without a pin and is
  not edited.
- When EFB stops, the plugin finishes the post under way: it is in ETM's queue and marked, and its new topic has its
  first message. That is a matter of seconds, or at most 5 minutes if Telegram does not answer; the stop time limit of
  EFB's service (`TimeoutStopSec` in systemd) should allow for it. If EFB is killed just between handing over a post and
  marking it, the post is sent twice.
- Other modules in the same EFB can ask the middleware for a stored post, for example the QQ plugin when somebody shares
  one in a chat. `shared_post(uin, post_id)` returns the post in the shape that QQ Zone's public page has, or `None` if
  it is not stored or something is missing: the end of a long text, pictures after the ninth, or the original of a
  repost, its author or its content. The feed cuts the text of an original near 500 characters without saying so, and
  may show its video as a still picture without a size. So the answer is also `None` for an original of 490 characters
  or more, and for one with such a picture. A picture or video that is saved has the address of the saved file in place
  of its link. One that is not saved, or only as the placeholder that QQ sends for a withdrawn one, keeps its link if
  the link still gives the file. If it does not, the answer is `None`.
  `saved_headers(address)` returns the request headers with the login for the address of a saved file, and `None` for any
  other address. Both only read.
- `keep_shared_post(page)` stores a post that another module has read from its public page, so that `shared_post` can
  give it next time. `page` is the page's data (`cell_comm`, `cell_summary` and so on). A post that is stored already
  stays as it is, and a page without `cell_comm.ugckey` is not stored. The mirror treats such a post as one that it has
  not read yet: it is not sent, and reading does not stop at it. When the feed gives the post, the feed's version
  replaces the stored one, and the post is sent like any other.
- Every message the plugin bridges passes through unchanged.

## Requirements

- Python 3.12 or newer, ehforwarderbot 2.1.1 or newer.
- ETM from the [Ovler-Young fork](https://github.com/Ovler-Young/efb-telegram-master), branch `dev`, in a version whose
  queue sends a text with one file as a rich message (end of December 2026 or newer). The plugin uses ETM's database
  models, connection handling and queue, so the ETM release on PyPI does not work.
- The QQ plugin (`milkice.qq`), connected to a go-cqhttp build that has the `get_qzone_feeds` action
  ([Ovler-Young/go-cqhttp](https://github.com/Ovler-Young/go-cqhttp), `09eba08` or newer).
- A Telegram forum group in which ETM's main bot is an admin that can manage topics and pin messages. Auxiliary bots
  (`auxiliary_bots` in ETM's configuration) only need to be members that may send messages with pictures and videos.

## Install

Install into the same Python environment that runs EFB:

```bash
uv pip install --python /path/to/efb-venv/bin/python \
    git+https://github.com/efbfork/efb-qzone-middleware
```

## Configure

Create `<EFB data dir>/profiles/<profile>/qzone.mirror/config.yaml` (usually
`~/.ehforwarderbot/profiles/default/qzone.mirror/config.yaml`):

```yaml
chat: -1001234567890   # the forum group to post in
poll_interval: 600     # seconds between reads of new posts
enabled: true
```

Only `chat` is required. The other values above are the defaults.

To send saved pictures and videos, add the address of their folder, and the login if the server asks for one:

```yaml
saved_url: http://files.example.com/dav/qzone
saved_user: someone
saved_password_file: ~/.config/qzone-files   # readable only by you (mode 600)
```

The file holds the password, or a line `QQIMG_WEBDAV_PASSWORD=<password>` as for the upload password of
[efb_qq_image_fallback](https://github.com/efbfork/efb_qq_image_fallback). It is read again for every file, so a new
password needs no restart.

To have the files of new posts saved there, add the address at which that folder is written with WebDAV (it may be
`saved_url` itself, or another one of the same folder), and its login:

```yaml
upload_url: http://files.internal:5244/dav/qzone
upload_user: someone
upload_password_file: ~/.config/qzone-upload   # as saved_password_file
```

A `qzone_post` table made by an earlier version needs columns before you update, with or without `upload_url`; see
[Tables](#tables).

## Enable

Add `qzone.mirror` to `middlewares` in the profile's `config.yaml` and restart EFB:

```yaml
middlewares:
  - qzone.mirror
```

The plugin starts a minute after EFB does. No post is sent until the first full read of the feed has finished.

## Disable

Set `enabled: false`, or remove `qzone.mirror` from `middlewares`, and restart EFB. The stored posts stay in the
database.

## Tables

| Table | Holds |
|---|---|
| `qzone_post` | One row per post: `key`, `uin`, `time`, `raw` (the post as QQ Zone sent it), `message_id`: 0 once ETM has it (older versions put the ID of the message here), -1 while its message waits to be edited, `error`: why it was left out (a post with any text here is not handed over), `dated`: whether its message starts with its time, `source`: `feed`, or `share` for a post from `keep_shared_post` that the feed has not given yet, `to_save`: true while its files are to be saved, false once they are, empty if the plugin does not save them, `lacks_file`: the files its message went without, until the plugin has dealt with them |
| `qzone_author` | One row per poster: `uin`, the topic `name` and `thread_id`, `intro_id`, the pinned first message (0 if it is not known whether it arrived), and `pinned` once Telegram has answered the pin |
| `qzone_fetch` | One row: the saved `cursor` and `stop_at` of the read under way, and `backfilled` once the first full read is done |

The plugin creates the tables on start if they are missing. It does not change tables that are there. If your
`qzone_post` is older, add the columns it lacks before you update:
`ALTER TABLE qzone_post ADD COLUMN dated BOOLEAN;`
`ALTER TABLE qzone_post ADD COLUMN source TEXT NOT NULL DEFAULT 'feed';`
`ALTER TABLE qzone_post ADD COLUMN to_save BOOLEAN;`
`ALTER TABLE qzone_post ADD COLUMN lacks_file TEXT;`

To have the messages of posts that are out written anew, as the posts would be sent now, for example when a missing
file has been saved since:

```sql
UPDATE qzone_post SET message_id = -1 WHERE message_id IS NOT NULL AND id IN (...);
```

The plugin puts an edit of each into ETM's queue, ahead of the posts it has not handed over yet, and sets
`message_id` back to 0. No new message is sent. If a file that the message shows cannot be had any more, the edit puts
the note in its place. A picture that the message shows as a document and that would now be sent as a smaller copy
becomes a photo, so the message no longer has the file in its full size. A post that has no message in ETM's log is not
edited: the plugin logs a warning and sets its `message_id` back to 0 too.

With EFB stopped you can:

- send the posts that were left out: `UPDATE qzone_post SET error = NULL WHERE message_id IS NULL;`
- end the first full read where it is: `UPDATE qzone_fetch SET backfilled = TRUE, cursor = NULL, stop_at = NULL;`
- go back to a version without `source`, which would send the shared posts too: first
  `DELETE FROM qzone_post WHERE source = 'share';`
- move a poster to a new topic (for example after deleting theirs): `DELETE FROM qzone_author WHERE uin = <QQ number>;`
  Posts that ETM has already keep the old topic.

A post whose `message_id` is emptied is sent again, also if its message is there or it still waits in ETM's queue.

## Development

```bash
uv sync
uv run pytest
uv run pyrefly check
```

The tests run ETM's real queue and tables on SQLite and fake only the QQ client and Telegram.

## Credits

`efb_qzone/qzone_faces.json` maps QQ Zone face codes to QQ faces. It comes from
[koishijs/QFace](https://github.com/koishijs/QFace) (MIT License, Copyright (c) 2020-present Shigma); its license
notice is in [LICENSE](LICENSE).
