# HANDOFF.md — `locketbridge` (Matrix / Beeper `bridgev2` Bridge for Locket Camera)

## 1. Objective
Finish building a self-hostable Matrix/Beeper bridge for **Locket Camera** in Go using `maunium.net/go/mautrix/bridgev2`, compatible with `beeper/bridge-manager` (`bbctl`) and standalone Matrix homeservers.

## 2. Ground-Truth Reference Repositories
Clone these into `/tmp/refs/` (outside this repo) before writing protocol code. Do **not** guess request payloads, headers, or Firebase keys—port them directly from verified sources:
1. **Protocol reference (primary):** `https://github.com/leanhminh2104/locketlam` (Python, Dec 2026) — Firebase auth, iOS headers, `getLatestMomentV2`, `postMomentV2`, `sendChatMessageV2`, Firebase Storage upload, reactions, deletes, and `wss_v2/chat`.
2. **Protocol reference (secondary):** `https://github.com/Epchannel/Locket_API` — raw HTTP headers (`X-Firebase-AppCheck`, GMPID, bundle ID) and schemas.
3. **Bridge framework reference:** `https://github.com/mautrix/twilio` — canonical `bridgev2` connector, config, login, and event patterns.

## 3. Repository Bootstrap & Verification Commands
```bash
go mod init [github.com/youruser/locketbridge](https://github.com/youruser/locketbridge)
go get maunium.net/go/mautrix@latest
go get go.mau.fi/util@latest
go get [github.com/gorilla/websocket@latest](https://github.com/gorilla/websocket@latest)   # or nhooyr.io/websocket / coder/websocket
go mod tidy
go build ./cmd/locketbridge

```

*Note:* Because `mautrix/go` evolves rapidly, verify interface compliance immediately with `go build ./...` and adjust any updated `bridgev2` method signatures against the installed version in `go.mod`.

## 4. Architecture & Invariants (Do Not Violate)

* **Portal Mapping:**
* `PortalKey{ID: "feed", Receiver: userLogin.ID}` → Single group room (`RoomTypeDefault`) receiving all friends' moments and accepting outbound photo/video moments.
* `PortalKey{ID: "<friend_uid>", Receiver: userLogin.ID}` → 1:1 DM room (`RoomTypeDM`) mapped to `sendChatMessageV2` and `wss_v2/chat`.


* **Moment Replies:** Replying (`m.in_reply_to`) to a moment inside `"feed"` must look up `MessageMetadata{MomentUID, AuthorUID}` and call `sendChatMessageV2` with `moment_uid` set.
* **Persistence:** Always persist `SyncToken` and `LastFetchMs` inside `UserLoginMetadata` via `userLogin.Save(ctx)` after each successful poll so restarts do not duplicate historical moments.
* **Token Lifecycle:** Firebase `idToken` expires every 60 minutes. Wrap all `pkg/locket` HTTP/WS calls in an automatic token-refresh helper triggered when `time.Now().After(session.ExpiresAt.Add(-5 * time.Minute))` or on HTTP 401.
* **No Secrets Committed:** Credentials (`LOCKET_EMAIL`, `LOCKET_PASSWORD`, `LOCKET_REFRESH_TOKEN`) must only be read via env vars in local integration tests.

## 5. Ordered Execution Plan

### Task 1 — Port & Probe `pkg/locket` (Gatekeeper Milestone)

1. Inspect `locketlam` HTTP client, headers, Firebase Web/iOS API key, and `X-Firebase-AppCheck` handling.
2. Implement all methods in `pkg/locket/client.go` (`LoginWithEmail`, `RefreshSession`, `GetProfile`, `GetLatestMoments`, `UploadMedia`, `PostMoment`, `SendChatMessage`, `ReactToMoment`, `DeleteMoment`, `ListenChat`).
3. Add a small CLI test harness `cmd/locketctl/main.go` (commands: `login`, `feed`, `watch-chat`, `send-dm`, `post-image`) and unit tests with `httptest.Server` fixtures copied from real responses.
4. **Blocker check:** Verify whether `sendChatMessageV2` and `postMomentV2` succeed without a live iOS App Attest token. If App Check is rejected, document the exact HTTP status/body and stop to report before continuing.

### Task 2 — Inbound Media & Profiles (`pkg/connector/client.go`)

1. Implement `ConvertMessageFunc` in `syncOnce`:
* Download `moment.ThumbnailURL` (or `moment.VideoURL` when present).
* Upload to Matrix via `intent.UploadMedia(ctx, portal.MXID, data, filename, mimeType)`.
* Build `event.MessageEventContent` (`MsgImage` or `MsgVideo`) with `Body` = caption (or filename) and `FileName`, plus `Extra` metadata storing `MessageMetadata{MomentUID: data.ID, AuthorUID: data.AuthorUID}` on the `ConvertedMessagePart`.


2. Implement `GetUserInfo` avatar fetching (`bridgev2.Avatar{ID, Get}`) with an in-memory TTL cache for `GetProfile` to avoid redundant API calls.
3. Deduplicate inbound messages using `bridgev2`'s DB (`portal.Bridge.DB.Message.GetPartByID`) if `getLatestMomentV2` replays boundary items.

### Task 3 — Outbound Media & Moment Uploads (`pkg/connector/client.go`)

1. In `HandleMatrixMessage` for `FeedPortalID`:
* Download Matrix media via `lc.connector.br.Bot.DownloadMedia(ctx, msg.Content.URL, msg.Content.File)`.
* **Images:** Resize/encode to `.webp` (or JPEG if accepted by Locket—verify against `locketlam`), upload via `UploadMedia`, call `PostMoment` with `msg.Content.Body` as caption (only if `Body != FileName`).
* **Videos:** Transcode via `ffmpeg` (`Config.FFmpegPath`) to HEVC MP4 under 6 MB + extract a JPEG/WebP thumbnail frame, upload both, call `PostMoment`.
* Return `bridgev2.MatrixMessageResponse` with `DB.ID = networkid.MessageID(momentUID)` and `DB.Metadata = &MessageMetadata{MomentUID: momentUID, AuthorUID: meta.UID}`.



### Task 4 — Chat WS Resilience & DM History

1. Ensure `ListenChat` handles ping/pong heartbeats, JWT expiration (re-authenticating WS URL/headers on reconnect), and exponential backoff (`1s` → `60s`).
2. When a DM reply arrives with `moment_uid != ""`, optionally format or link it as a quote/context in the DM portal.
3. Add `bridgev2.IdentifierResolvingNetworkAPI` (`ResolveIdentifier`) so users can start a DM by Locket username or UID.

### Task 5 — `bbctl` End-to-End Integration

1. Build binary: `go build -o locketbridge ./cmd/locketbridge`.
2. Test config generation: `./locketbridge -e -c config.yaml`.
3. Verify `bbctl` compatibility:
```bash
bbctl config --type bridgev2 sh-locket
# Merge the `network:` block into config.yaml
./locketbridge -c config.yaml

```


4. Document setup steps, known limitations (e.g., polling delay, Apple SSO token extraction), and troubleshooting in `README.md`.

## 6. Definition of Done

* [ ] `go test ./...` and `go vet ./...` pass cleanly.
* [ ] `go build ./cmd/locketbridge` compiles with zero warnings against current `mautrix/go`.
* [ ] Live smoke test confirms: login (email + refresh token), inbound moment with image/caption in `Locket Feed`, outbound image moment from Matrix, reaction bridging, and bidirectional 1:1 DM via `wss_v2/chat`.
* [ ] Restarting the bridge preserves `SyncToken` and produces zero duplicate moments.
