# HANDOFF.md: `mautrix-locket` (Matrix / Beeper `bridgev2` bridge for Locket Camera)

## 1. Objective
Build a self-hostable Matrix/Beeper bridge for **Locket Camera** in Go using `maunium.net/go/mautrix/bridgev2`, compatible with `beeper/bridge-manager` (`bbctl`) and standalone Matrix homeservers.

## 2. Reference repositories (clone into `/tmp/refs/`)
Do **not** guess endpoints, headers, or Firebase keys. Port directly from:
1. **`https://github.com/leanhminh2104/locketlam`** (Python, primary): Firebase auth, iOS headers, `getLatestMomentV2`, `postMomentV2` (with `recipients`), `sendChatMessageV2`, Firebase Storage upload, moment reactions, DM `send_reaction`/`remove_reaction`, deletes, and `wss_v2/chat`.
2. **`https://github.com/Epchannel/Locket_API`** (secondary): raw headers (`X-Firebase-AppCheck`, GMPID, bundle ID) and payloads.
3. **`https://github.com/mautrix/twilio`**: canonical `bridgev2` connector, config, login, and event patterns.

## 3. Build
```bash
./build.sh
make check
```

Reconcile `bridgev2` signature changes against the `mautrix/go` version in `go.mod` whenever it is upgraded.

## 4. Room topology and invariants (do not violate)

* **Broadcast self-chat (`PortalID: "broadcast"`)**
  * Contains only the logged-in user and the bridge bot (`RoomTypeDefault`). Created on the first successful sync.
  * Outbound image/video: `postMomentV2` with `recipients: []` (all friends).
  * Friends' reactions are aggregated by the bot into one live-edited reply (`m.in_reply_to`, then `m.replace`) per moment (`Alice: ❤️ ×4, 🔥`). `ReactionSummaryEventID` and `Reactions` persist in `MessageMetadata`.
  * Friends' text comments go to that friend's 1:1 DM, never into `"broadcast"`.
* **1:1 friend DM (`PortalID: "<friend_uid>"`)**
  * `RoomTypeDM` with the user and the friend's ghost.
  * Inbound: the friend's moments by default (`inbound_moments_mode: dm`) and `wss_v2/chat` DMs. `inbound_moments_mode: feed` routes moments to `"feed"` instead.
  * Outbound text: `sendChatMessageV2`, with `moment_uid` when replying to a bridged moment.
  * Outbound image/video: `postMomentV2` with `recipients: [friend_uid]`.
* **Reactions**
  * Always set `database.Reaction.EmojiID` and leave `ReactionCount` unset, so users can send several emojis.
  * Removing a moment reaction is a no-op. Removing a DM reaction calls `RemoveChatReaction`, or `SendChatReaction` with the emojis that remain.
* **State and auth**
  * Persist `SyncToken` and `LastFetchMs` in `UserLoginMetadata` via `userLogin.Save(ctx)`.
  * Refresh the Firebase `idToken` (60 minute TTL) at 55 minutes or on HTTP 401. Never commit credentials.

## 5. Status

Confirmed on a live account: login, feed checks, the owner's profile and a photo post from Locket Broadcast. Everything else is tested against local fakes only.

| Task | Code | Open |
| --- | --- | --- |
| 1. `pkg/locket`, `locketctl`, unit tests | Done | **Blocker check** and live response shapes, see below |
| 2. Inbound media, profiles, reaction poller | Done | Live check |
| 3. Outbound media | Done | Live check |
| 4. Chat socket, reply context, `ResolveIdentifier` | Done | Live check |
| 5. `bbctl` integration | Config and README done | Run on a Beeper account |
| 6. Sync and backfill | Done | Live check |

### Profiles
* `GetUserInfo` (`pkg/connector/userinfo.go`) serves friends and the owner, with a 20 minute cache. `syncOwnerProfile` runs on every connect and then every 30 minutes. It updates the owner's ghost, `RemoteName`, `RemoteProfile` and the Locket Broadcast room avatar. A failure never blocks the connection.
* `fetchUserV2` is used for both friends and the owner. As in `locketlam`, the owner's email and current photo come from a second call, Firebase `accounts:lookup`.
* `Avatar.ID` is a hash of the image, not of its URL. Locket stores a profile picture at a fixed path and replaces it in place, so a URL hash without the query would miss new pictures, and one with it would change whenever the token does.

### Contacts (`pkg/connector/contacts.go`, `pkg/locket/friends.go`)
* `GetFriends` lists Firestore `users/{uid}/friends`, then calls `fetchUserV2` for each friend, as `locketlam` does. It is cached for 12 minutes, or 1 minute if a profile is missing.
* `ResolveIdentifier` checks friends first, then the public invite page (username) or `fetchUserV2` (UID).
* `syncFriendGhosts` runs in the background after the first successful sync and never creates rooms. It downloads each picture once per start and uploads only changed ones. `GetContactList` downloads no pictures.

### Sync and backfill (`pkg/connector/sync.go`, `backfill.go`, `pkg/locket/history.go`)
* `SyncAll` runs on connect and for the `sync` command: chats, feed, owner profile and reactions, then friends' profiles in the background. Chats go first, because bridgev2 skips missed DMs that are older than the newest bridged message in a room.
* `FetchMessages` merges DMs with moments. Each page covers a different time range, so a batch stops where the shorter one ends. The cursor stores the place in both histories. Older moments are never dropped for lying outside the DMs' time range.
* A reply to a moment in a later batch already points to it, since batch sending has predictable event IDs. Replies to unknown moments quote "Locket moment" instead.
* Media errors 403 and 404 and unusable files become a text placeholder. Other failures are retried, then fail the batch, and bridgev2 repeats it an hour later. The feed position never passes a moment that wasn't bridged.
* Media is uploaded by the bot. The event sender is still the moment's author.
* DM history is Firestore `conversations/{id}/messages` by `created_at desc` with `pageToken`. `locketlam` reads only its first page, so the paging comes from the Firestore API.
* `getLatestMomentV2` returned a single post per author on the live account. The separate archive reader in `pkg/locket/archive.go` queries `history/{signed-in UID}/entries` on the named Firestore database `locket`. See [@doi2523/locket-sdk](https://www.npmjs.com/package/@doi2523/locket-sdk) for the collection layout. The live read verified exclusive pagination by descending date and document name.
* `pkg/connector/archive.go` imports the account timeline after login, including in rooms whose older DM tasks have completed. The regular backwards queue discards posts newer than the oldest DM. The archive uses bridgev2’s batch sender to fill those gaps, verifies saved event IDs and checkpoints each page in the login metadata. Failed pages resume after a delay. A separate newest boundary covers gaps on reconnect or manual sync.
* Reaction summaries are not backfilled for posts older than 24 hours.

### Live checks for backfill
1. In the log, `Queued Locket chat sync` shows the number of conversations. `Fetched Locket history` shows `found`, `new`, `chat_done` and `moments_done` for each batch. Those fields describe the room queue. Check `Saved Locket archive progress` for archive pages and completion.
2. The feed returned only the newest moment (live, 2027-01-01), and 304 when `sync_token` was that moment. `otherNewMoments` therefore asks again without the authors seen so far. Still to confirm: a new moment arriving live.
3. The chat WebSocket did not announce a live DM (one sample), which then waited for the hourly reconnect. `WatchChat` now also reads a chat when its entry in the conversation list changes.

### Live checks for Task 1
See the README for the commands.
1. **Blocker:** `send-dm` and `post-image --to` succeed without an App Attest token. If Firebase App Check rejects them, stop and report the exact HTTP status and body.
2. `feed --fields`: do moments include reactions, and do phone-sent 1:1 moments have `recipients` or `sent_to_all`? The bridge uses those names if they are present.
3. `reactions --fields`: how are repeated taps stored? The bridge counts documents and repeated emojis in one string. An intensity field would need a code change.
4. React to a DM with two emojis. The bridge assumes a second call replaces the first one.
5. Run `TestLiveOwnProfile`: does `fetchUserV2` return the owner, and does `accounts:lookup` return the email and photo?
6. Run `TestLiveFriends`: is `users/{uid}/friends` readable, and does the count match the app?

## 6. Definition of done

* [x] `go test ./...`, `go vet ./...`, and `go build ./cmd/mautrix-locket` pass.
* [ ] An image in Locket Broadcast posts to all friends, and repeated reactions appear in a single live-edited reply.
* [ ] Friends' moments appear in their DMs, an image in a DM posts a targeted moment, and replying to a moment sends `moment_uid`.
* [ ] Several emoji reactions work per user, and restarting preserves `SyncToken` and `ReactionSummaryEventID` with no duplicates.

The unchecked items pass in `TestBridgeEndToEnd` and need a live run.
