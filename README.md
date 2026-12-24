# efb-qzone-middleware

EFB middleware that mirrors your QQ Zone friend feed into a Telegram forum group, with one topic per poster.

- Reads the feed through the QQ client's `get_qzone_feeds` action, using your own QQ login. The first run reads the
  whole feed back to its end. After that, it reads from the newest post until it reaches posts it already has, every
  `poll_interval` seconds. Pages are read 10 seconds apart.
- Stores every post (its raw JSON plus key, poster and time) in three tables in ETM's database, through ETM's own
  database connection. Where reading stopped is saved with each page, so a restart carries on from there.
- After the first full read, it posts the stored posts oldest first, and it waits while a read is under way, so that
  posts found on a later page do not come after newer ones. Each post is one Telegram rich message: text,
  QQ faces (as the custom emoji the QQ plugin uses, or as emoji or `/name`), pictures and videos, shared links, and
  reposts shown as a quote with the original poster's name, followed by the original's pictures or video. A post with
  more pictures than the 9 the feed carries says so and links to the post in QQ Zone, or to the album if it is an
  album upload. For some originals QQ gives only a notice that they cannot be viewed; the quote then says that QQ did
  not provide the content and links to the original.
- Posts go out through ETM's queue, as messages of its lowest priority: ETM sends what comes from the bridged chats
  first, keeps to Telegram's limits and tries again when there is no connection. At most 2 posts are in the queue at a
  time, so that ETM has room for its own messages of this priority.
- ETM's main bot and all its auxiliary bots that are enabled and in the group send the posts, side by side. Each poster
  keeps one bot, so that their posts stay in order: at their next post they get the bot whose posters have the fewest
  posts. ETM sends most of its GIFs with the main bot and the first auxiliary bot in the order of their IDs as text. A
  poster with a picture that the feed marks as a GIF gets one of the other bots, if there are at least two. A bot sends
  its posters' oldest post among the 100 oldest that wait, so the topics stay close to each other in time. When a bot is
  disabled or no longer in the group, the main bot sends for its posters until it is back. While ETM is still asking
  Telegram whether a bot is in the group, the posts of its posters wait. Topics, their first messages, pins and edits
  are left to the main bot, except in a new topic that Telegram does not know for it (see below).
- ETM records each post in its message log, under the chat `qzone.mirror <QQ number>` and the post's key. The plugin
  looks for the key in ETM's queue and in its message log before it sends a post, so a post is not sent twice if EFB is
  killed before the plugin has saved the result.
- A post sent more than an hour after it was posted starts with its time in Beijing time (`YYYY-MM-DD HH:MM:SS`,
  monospace). Messages of the first full read's posts sent by a version without this line are edited to add it, one
  after the other while the main bot has no post to send, because none is left for it or because a read is under way.
  For an edit the plugin downloads the pictures and videos, checks them and uploads them, so that Telegram never
  fetches something else in their place. The message is left as it is when QQ does not give one of them, answers with
  another type of file, or gives a picture of another size than the feed says (compared only for signed `m.qpic.cn`
  links, where the feed's size is exact).
- Each poster gets a topic, created with their first post. Its name is their nickname, or their QQ number if Telegram
  refuses the nickname (for example one of invisible characters). The topic's first message is pinned. It shows their
  avatar, nickname, QQ number and a link to the bridged chat with them (for a linked group without topics, to their
  newest message there), or says that there is none. When the nickname changes, the topic is renamed and its first
  message edited to match.
- The plugin downloads the pictures and videos and uploads them; Telegram gets no links to QQ. A file that cannot be
  downloaded, or that is too large together with the others, is left out, with a note in the message and a warning in
  the log. A file that Telegram refuses is left out too, but only the log says so. If nothing is left of the message, or
  if Telegram still refuses it, it is sent as text only, with the note.
- QQ's links to videos expire 6 hours after the feed is read. Pictures and videos can be saved in a folder on a WebDAV
  server (`saved_url`, see [Configure](#configure)). A saved file is used instead of the one from its link, for new
  messages and for edits. If the server has the folder but not the file (404), the link is used. If the folder is
  missing too, for example because the server's disk is not mounted, the post waits and is tried again a minute later,
  for as long as that lasts. The same goes for a server that does not answer, or answers with another error.
- A saved file is `<first two characters of the name>/<name>` in that folder. Its name is
  `<SHA-256 of the post's key, in hexadecimal>-<place>`, with the ending `.jpg` for a picture of any type and `.mp4` for
  a video. The place is `v0` for the post's own video, `p0`, `p1` and so on for its pictures in the feed's order, `c0`
  for the picture of a shared link, and `ov0`, `o0`, `o1` and so on for the same in the original it reposts. The plugin
  does not save files there itself.
- One message can upload 2000 MB if ETM sends through a local Bot API server (its flag `local_tdlib_api`), else 50 MB.
- Telegram takes an uploaded picture only up to 10 MB, up to 10000 pixels in width and height together, and up to 20
  times as long as wide. A picture or GIF over one of these limits is uploaded as a document, which the message shows
  below its other pictures.
- A GIF with more than one frame is sent as an animation, so that it moves in Telegram too. Telegram takes no GIF under
  10 KB as an animation in such a message, and at most 10 uploaded GIFs from a bot in 5 minutes, over all its chats. So
  a smaller GIF, and any after the tenth in a message, is sent as a still picture. When Telegram makes a bot wait for
  this, its posts wait in ETM's queue. If two posts wait, the posts of the other bots wait too, until one of them is
  sent.
- A video is sent with its length and the width and height of its cover, as far as the feed has them.
  Without them Telegram shows large videos as a square.
- For each message the plugin copies the saved files, 4 at a time, to unnamed temporary files, which are gone when it is
  sent, and also when EFB stops or is killed. Where `/tmp` is in memory they take memory, so only one message with
  videos is copied and sent at a time, whichever bot sends it. What the plugin downloads from QQ it keeps in memory, up
  to 50 MB a file. ETM's queue keeps a copy of the files on the disk until the message is sent or refused.
- A picture that holds a video is sent as that video, from the saved file or else downloaded from its link. If neither
  works, its still picture is sent, which can be saved under the same place.
- A post that Telegram refuses, or whose topic or topic's first message it refuses, is left out with the reason in
  `error`, and the poster's next post is sent. When a post fails in another way, for example because the server of saved
  files does not answer, it is tried again a minute later.
- If Telegram's answer to a post is lost, for example because EFB is killed at that moment, ETM sends it once more, so
  it may come twice. If the second answer is lost too, ETM holds the post in its queue. The post is then left out like a
  refused one, and `error` has the number of its row in the queue. If the message is there, reply to it with
  `/confirm_send <number>`. Then empty `error` (see [Tables](#tables)), and the plugin finds the message in ETM's
  message log. A first message of a topic that ETM holds does not stop the posts. Once it is confirmed, it is pinned
  with the poster's next post.
- Telegram may not know a topic yet some seconds after making it, and refuse a message there with `message thread not
  found`. So the plugin sends nothing into a topic in its first 10 seconds. If a message is refused in this way all the
  same, and the topic was made less than 10 minutes ago, or still has no first message or no post, the poster's posts
  wait and are tried again a minute later. The log has a warning for each such try. The posts of the others go on.
  A bot refused in this way may be refused in that topic for as long as the Bot API server runs, while another bot is
  not. So if the refused bot has sent nothing there yet, the poster gets another bot for good, chosen as above, and each
  bot gets its try. If the main bot is the one refused, the poster's bot also sends the topic's first message, which
  then stays without a pin, as the main bot cannot pin it. Once all bots were refused and 10 minutes are over since
  the first such answer, the posts are left out, as for any other refusal. After a restart of EFB all this starts again.
- When EFB stops, the plugin puts no more posts into ETM's queue and waits until those in it are sent, while ETM goes on
  with the other messages. That is a matter of seconds, or at most 5 minutes if Telegram makes a bot wait or does not
  answer; the stop time limit of EFB's service (`TimeoutStopSec` in systemd) should allow for it. A post that is still
  in the queue then is sent after the next start.
- Every message the plugin bridges passes through unchanged.

## Requirements

- Python 3.10 or newer, ehforwarderbot 2.1.1 or newer.
- ETM from the [Ovler-Young fork](https://github.com/Ovler-Young/efb-telegram-master), branch `dev`, in a version whose
  queue takes rich messages for a named bot (end of December 2026 or newer). The plugin uses ETM's database models,
  connection handling and queue, so the ETM release on PyPI does not work.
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
| `qzone_post` | One row per post: `key`, `uin`, `time`, `raw` (the post as QQ Zone sent it), `message_id` once it is posted, `error` if it was left out, if ETM holds it, or if its message was not edited to show its time, `dated`: whether its message starts with its time (empty for messages sent by a version without this column) |
| `qzone_author` | One row per poster: `uin`, the topic `name` and `thread_id`, `refused`: the nickname Telegram refused as the name, `intro_id`, the pinned first message, `pinned` once Telegram has answered the pin, and `bot_id`, the Telegram ID of the bot that sends their posts (empty until their next post) |
| `qzone_fetch` | One row: the saved `cursor` and `stop_at` of the read under way, and `backfilled` once the first full read is done |

The plugin creates the tables on start if they are missing (and adds the columns `dated`, `refused` and `bot_id` to
older ones), and sends again the posts Telegram refused as empty (`error` is `Rich_message_content_required`). With EFB
stopped you can:

- send again the posts that were left out: `UPDATE qzone_post SET error = NULL WHERE message_id IS NULL;` A post that
  ETM still holds gets its `error` again.
- end the first full read where it is: `UPDATE qzone_fetch SET backfilled = TRUE, cursor = NULL, stop_at = NULL;`
- move a poster to a new topic (for example after deleting theirs): `DELETE FROM qzone_author WHERE uin = <QQ number>;`

A post whose `message_id` is emptied is not sent again: the plugin finds it in ETM's message log and fills in the ID.

To give a poster another bot, set `bot_id`; EFB can keep running. A post under way is still sent by the old bot, and the
next one by the new bot once that is done. If the ID is not one of ETM's bots, the main bot sends. To spread all posters
over the bots anew: `UPDATE qzone_author SET bot_id = NULL;`

To count the messages that were not edited to show their time, by reason:
`SELECT error, COUNT(*) FROM qzone_post WHERE message_id IS NOT NULL AND error IS NOT NULL GROUP BY error;`

## Tests

The tests run ETM's real queue and tables on SQLite and fake only the QQ client and Telegram.

```bash
uv venv -p 3.10 && uv pip install ehforwarderbot \
    git+https://github.com/Ovler-Young/efb-telegram-master@dev -e '.[tests]'
.venv/bin/python -m pytest
```

## Credits

`efb_qzone/qzone_faces.json` maps QQ Zone face codes to QQ faces. It comes from
[koishijs/QFace](https://github.com/koishijs/QFace) (MIT License, Copyright (c) 2020-present Shigma); its license
notice is in [LICENSE](LICENSE).
