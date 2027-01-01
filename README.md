# mautrix-locket

`mautrix-locket` is an experimental Go bridge between Locket Camera and Matrix or Beeper, using mautrix bridgev2 v0.34.0. The bridge and its `locketctl` CLI share the Locket client in the `go.mau.fi/mautrix-locket` module.

| Room | What arrives | What you can send |
| --- | --- | --- |
| **Locket Broadcast** (you and the bot) | Your own moments, plus one reply per moment that lists friends' reactions (`Alice: ❤️ ×4, 🔥`) and is edited as more arrive | **A photo or video goes to all your Locket friends** |
| **Friend DM** | That friend's moments and messages | Text, or a photo or video for that friend only. Replying to a moment attaches it to the message |
| **Locket Feed** (only with `inbound_moments_mode: feed`) | All friends' moments in one shared room | A text reply goes to the author as a private DM. **A photo or video goes to all friends** |

## Build and check

Use Go 1.27.5, a C compiler for SQLite, and FFmpeg with libwebp and libx265. Run these commands in the repository root.

```sh
umask 077
./build.sh
make check
go test -race ./...
./mautrix-locket -e -c config.example.yaml
./locketctl --help
```

The test suite uses local HTTP and WebSocket servers, a temporary SQLite database, simulated Matrix uploads and real FFmpeg when installed. The fixtures contain no private account data.

## Credentials and probes

Both processes need the Firebase client API key for Locket in `LOCKET_FIREBASE_API_KEY`. Use the value of `SessionManager.FIREBASE_API_KEY` from the [pinned session reference](https://github.com/leanhminh2104/locketlam/blob/9becbe5/locketlam/session.py). With that checkout at the path specified in [HANDOFF.md](HANDOFF.md), this shell assignment reads the constant without executing the Python client or displaying its value.

```sh
LOCKET_FIREBASE_API_KEY="$(awk -F '"' '/^    FIREBASE_API_KEY = / {print $2; exit}' /tmp/refs/locketlam/locketlam/session.py)"
export LOCKET_FIREBASE_API_KEY
test -n "$LOCKET_FIREBASE_API_KEY"
```

Use a private shell without tracing. For CLI probes only, set either `LOCKET_EMAIL` and `LOCKET_PASSWORD` or `LOCKET_REFRESH_TOKEN` through your environment. The refresh token takes precedence. The bridge obtains account credentials through Matrix login. It stores the refresh token and feed position in the bridge database. Protect config files, database files and backups with mode 0600. The CLI does not save credentials or print tokens. Feed and chat commands display private content.

```sh
./locketctl login
./locketctl feed
./locketctl feed --fields
LOCKET_LIVE=1 go test -count=1 -run '^TestLiveLoginAndFeed$' ./pkg/locket
LOCKET_LIVE=1 go test -count=1 -v -run '^TestLiveOwnProfile$' ./pkg/locket
LOCKET_LIVE=1 go test -count=1 -v -run '^TestLiveFriends$' ./pkg/locket
./locketctl watch-chat
```

The first live test logs in, refreshes the session and requests the feed twice. The second reports which fields of your own profile were found, without printing them. The third prints only how many friends were found. Use Ctrl-C to stop watching chat. The following commands **send real messages or posts**. Use only a designated test recipient. The image command requires either `--to` or an explicit `--all`.

```sh
./locketctl send-dm FRIEND_UID 'Test DM'
./locketctl send-dm --moment MOMENT_ID FRIEND_UID 'Test reply'
./locketctl post-image --to FRIEND_UID --caption 'Test photo' photo.jpg
```

If Locket rejects a request, `locketctl` prints the HTTP status and response body. After the friend has reacted to the test photo several times, check how Locket stores repeated taps. `--fields` prints field names without content, so its output is safe to share.

```sh
./locketctl reactions MOMENT_ID
./locketctl reactions --fields MOMENT_ID
```

Start without `LOCKET_APP_CHECK`. On an App Check refusal, stop testing writes. Record the operation, HTTP status and response body, and check the body for private data before sharing it. Never paste passwords, signed URLs or tokens into logs or issues. The optional `LOCKET_APP_CHECK` environment variable supplies a valid token if you have one. The bridge cannot mint or renew iOS attestations. A successful login or read does not prove that writes are allowed.

## Beeper

Use a fresh directory or back up your existing config first. Sign into bbctl with `bbctl login`. The config command below registers a self-hosted appservice on your account. Choose a unique name. Skip this step if you already have its config.

```sh
umask 077
bbctl config --type bridgev2 --output config.yaml sh-locket
```

Add the following top-level block to the generated file, preserving the Beeper appservice tokens, double-puppet secrets and WebSocket settings.

```yaml
network:
    poll_interval_seconds: 45
    inbound_moments_mode: dm
    ffmpeg_path: ffmpeg
```

Set these values in the existing top-level `backfill` block and keep its other keys. The queue needs Beeper, since other servers can't insert older messages.

```yaml
backfill:
    enabled: true
    max_initial_messages: 30
    max_catchup_messages: 100
    queue:
        enabled: true
        batch_size: 25
        batch_delay: 5
```

`queue.max_batches` must be `-1`, or `queue.max_batches_override.dm` must be, as in the config from bbctl. Locket Broadcast follows `dm` unless you add a `broadcast` entry.

### Historical moments

On Beeper, the bridge reads your Locket archive in the background on connect and on `!locket sync`. Friends’ posts go to their DMs by default, including friends with no text history. In `feed` mode they go to Locket Feed. Existing bridged posts stay where they were. Your own posts appear in Locket Broadcast unless Locket identifies a single recipient. Importing history sends nothing to Locket.

The archive uses the enabled backfill queue’s batch size (up to 250) and delay. Set `queue.max_batches_override.moments` to `-1` for full history, `0` to disable the archive, or a positive page limit across the account. It defaults to the DM limit. Large archives can take hours and transfer substantial media. The bridge saves its position after each successful page and checks for newer posts on reconnect. Check `Saved Locket archive progress` in the logs for cumulative entries scanned, including previously bridged posts, and the completion flag.

### Starting the bridge

Run `./mautrix-locket -c config.yaml` directly with the Firebase key in its environment. Do **not** generate a replacement registration with `-g` for Beeper. Check `bbctl whoami` for `sh-locket`. With this registration, the default bot is `@sh-locketbot:beeper.local` and the database is `sh-locket.db`. For a systemd user unit, use the name `mautrix-locket-bridge`. The local bridge-manager template was tested offline with placeholder values. Account registration and a running Beeper connection require separate verification.

## Standalone Matrix

1. Generate a new config with `umask 077` and `./mautrix-locket -e -c config.yaml`.
2. Set `homeserver.address`, `homeserver.domain`, the reachable appservice address and bind settings. Replace the example permissions with your Matrix ID as admin. Set `bridge.split_portals: true` on a fresh install to isolate accounts.
3. Configure PostgreSQL or use `database.type: sqlite3-fk-wal` with `database.uri: file:locket.db?_txlock=immediate`.
4. Run `./mautrix-locket -g -c config.yaml -r registration.yaml`. Install that registration on your homeserver, reload its configuration, and run `./mautrix-locket -c config.yaml`.

## Login and behavior

Open a private management chat with the configured bot and run `!locket login`. Choose email and password or a Firebase refresh token. Apple or phone sign-in requires an existing refresh token from your own authorized session: the `refresh_token` that Firebase returned to an app or tool where you signed in (locketlam saves it as `refreshToken` in its session file). The bridge has no native SSO flow, and can't extract the token from the iOS app. Disconnecting stops local sync. It does not revoke the Firebase session remotely.

* The first successful feed poll creates **Locket Broadcast** and records a baseline. To test inbound delivery, have a friend post a **new** captioned photo, then wait one poll. The default is 45 seconds. Values below 30 use the default. Restart with the same database and check for duplicates.
* The bridge saves the feed position after Matrix records new posts. If an upload fails, check logs and media access. A persistent failure prevents the cursor advancing. Only HTTPS media from Firebase Storage is accepted. The client uses the newest canonical ID when no explicit sync token is returned. On a live account, Locket answered 304 to that ID and returned one moment per request, so the client asks again without the authors it has seen. If one friend posts several times within one poll interval, the live feed can miss earlier posts. Reconnect or run `!locket sync` to check the archive for gaps.
* `inbound_moments_mode` is `dm` (default) or `feed`. Your own moments always go to Locket Broadcast, except one that Locket reports as sent to a single friend, which goes to that DM. When upgrading, an existing Locket Feed room stays, and media sent there still goes to all friends.
* Posts accept JPEG, PNG, WebP or MP4 up to 64 MiB subject to Matrix limits. FFmpeg encodes WebP images, extracts a poster frame and retries HEVC compression to get below 6 MiB. Shorten videos that still exceed the limit. Redacting your own moment deletes it on Locket. Deleting DMs is unsupported.
* You can add several emojis to a moment or to a friend's message. Locket keeps one reaction per person on a DM, so the bridge sends your emojis as one string (`🔥🥰`) and updates it when you remove one. Removing a moment reaction only affects Matrix, since Locket has no such call. Locket doesn't allow reactions to your own DMs.
* Reaction summaries cover broadcasts from the last 24 hours. Reactions to a photo you sent to one friend, and friends' reactions to your DMs, are not bridged.
* A friend's comment on your broadcast arrives in their DM, with a link to the moment.
* Names and avatars come from Locket profiles. A friend's change shows up with their next event, up to 20 minutes late. Your own name, username, email and picture appear on the account in Beeper, and refresh on connect and every 30 minutes.
* Start a text DM from Beeper's contact list, or with `!locket start-chat USERNAME_OR_UID`. Friends are found through your friend list. Looking up anyone else by username depends on their public invite page. Friends' names and pictures load in the background after startup, without creating rooms. The list of conversations is checked every 15 seconds, and a new or changed conversation is read from Firestore. Each peer also gets a WebSocket, where any frame prompts the same read. On a live account the socket stayed silent for a new DM, so expect DMs within about 15 seconds. If chat is silent, check Firestore access and WebSocket errors independently of feed status.
* With `backfill.enabled`, connecting creates a room for **every existing Locket conversation**, filled with its latest messages and that friend's moments, and marked as read if it is read in Locket. Older history follows in the background. DMs and moments sent while the bridge was down arrive after a restart, up to `max_catchup_messages` per room. Without backfill, no extra rooms are created and DMs sent during downtime are lost.
* Old photos and videos that Locket no longer serves appear as `[Expired Locket photo]` with their caption. Backfill only reads from Locket.
* Send `!locket sync` to the bot, or `sync` in your chat with it, to sync everything at once.
* For a live smoke test, verify a new photo, its caption, a text reply, an emoji reaction, both DM directions and a restart. Confirm the audience before testing a Matrix feed upload. A test account with only consenting contacts is recommended.

## References

The protocol implementation follows [locketlam](https://github.com/leanhminh2104/locketlam/tree/9becbe5) (see [MIT notice](LICENSE.locketlam)), [Locket_API](https://github.com/Epchannel/Locket_API/tree/244c33f), the [Firebase Auth REST API](https://firebase.google.com/docs/reference/rest/auth) and [Firestore document listing](https://firebase.google.com/docs/firestore/reference/rest/v1/projects.databases.documents/list). Connector patterns follow [mautrix-twilio](https://github.com/mautrix/twilio/tree/18579cd). This repository is independent of the Zalo bridge.
