package connector

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"go.mau.fi/mautrix-locket/pkg/locket"
	"go.mau.fi/util/dbutil"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/bridgeconfig"
	"maunium.net/go/mautrix/bridgev2/commands"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/bridgev2/simplevent"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

// batchMatrix adds Beeper's batch sending to the fake homeserver.
type batchMatrix struct {
	*fakeMatrix
	batches []*mautrix.ReqBeeperBatchSend
}

func (m *batchMatrix) GetCapabilities() *bridgev2.MatrixCapabilities {
	return &bridgev2.MatrixCapabilities{BatchSending: true}
}
func (m *batchMatrix) GenerateDeterministicEventID(room id.RoomID, _ networkid.PortalKey, msg networkid.MessageID, _ networkid.PartID) id.EventID {
	return id.EventID(fmt.Sprintf("$%s-%s", room, msg))
}
func (m *batchMatrix) GenerateReactionEventID(_ id.RoomID, target *database.Message, sender networkid.UserID, emoji networkid.EmojiID) id.EventID {
	return id.EventID(fmt.Sprintf("$%s-%s-%s", target.ID, sender, emoji))
}
func (m *batchMatrix) BatchSend(_ context.Context, room id.RoomID, req *mautrix.ReqBeeperBatchSend, _ []*bridgev2.MatrixSendExtra) (*mautrix.RespBeeperBatchSend, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.batches = append(m.batches, req)
	for _, e := range req.Events {
		sent := sentEvent{id: e.ID, room: room, sender: e.Sender, kind: e.Type, raw: e.Content.Parsed}
		sent.content, _ = e.Content.Parsed.(*event.MessageEventContent)
		m.events = append(m.events, sent)
	}
	return &mautrix.RespBeeperBatchSend{}, nil
}

type oldMessage struct {
	id, sender, body, moment, token, reaction string
	at                                        int // seconds after base
}

type oldMoment struct {
	id, author, media string
	at                int
}

// historyLocket serves a chat with "ann" and a feed, one moment per request.
type historyLocket struct {
	mu      sync.Mutex
	base    time.Time
	chat    []oldMessage
	moments []oldMoment
	archive []oldMoment // newest first
	posted  []string    // paths that must never be requested
	fail    int         // failing media downloads left
}

func (h *historyLocket) RoundTrip(r *http.Request) (*http.Response, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	resp := &http.Response{StatusCode: 200, Header: make(http.Header)}
	out := `{}`
	ts := func(at int) string { return h.base.Add(time.Duration(at) * time.Second).Format(time.RFC3339) }
	switch path := r.URL.Path; {
	case strings.HasSuffix(path, "/users/me/conversations"):
		last := 0
		for _, m := range h.chat {
			last = max(last, m.at)
		}
		out = fmt.Sprintf(`{"documents":[{"name":"x/documents/users/me/conversations/conv","fields":{"is_read":{"booleanValue":true},"members":{"arrayValue":{"values":[{"stringValue":"me"},{"stringValue":"ann"}]}},"latest_message":{"mapValue":{"fields":{"created_at":{"timestampValue":%q}}}}}}]}`, ts(last))
	case strings.HasSuffix(path, "/conversations/conv/messages"):
		rows := slices.Clone(h.chat)
		slices.SortFunc(rows, func(a, b oldMessage) int { return cmp.Compare(b.at, a.at) })
		var docs []string
		for _, m := range rows {
			reactions := ""
			if m.reaction != "" {
				reactions = fmt.Sprintf(`,"reactions":{"arrayValue":{"values":[{"mapValue":{"fields":{"sender":{"stringValue":"me"},"emoji":{"stringValue":%q}}}}]}}`, m.reaction)
			}
			docs = append(docs, fmt.Sprintf(`{"name":"x/documents/conversations/conv/messages/%s","fields":{"sender":{"stringValue":%q},"body":{"stringValue":%q},"reply_moment":{"stringValue":%q},"client_token":{"stringValue":%q},"created_at":{"timestampValue":%q}%s}}`, m.id, m.sender, m.body, m.moment, m.token, ts(m.at), reactions))
		}
		out = `{"documents":[` + strings.Join(docs, ",") + `]}`
	case strings.HasSuffix(path, "/friends"):
		out = `{"documents":[{"name":"x/documents/users/me/friends/ann"}]}`
	case strings.HasSuffix(path, "/databases/locket/documents/history/me:runQuery"):
		var req struct {
			StructuredQuery struct {
				Limit   int
				StartAt struct {
					Values []struct{ ReferenceValue string }
				}
			}
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		rows := h.archive
		if values := req.StructuredQuery.StartAt.Values; len(values) == 2 {
			idx := slices.IndexFunc(rows, func(m oldMoment) bool { return strings.HasSuffix(values[1].ReferenceValue, "/"+m.id) })
			if idx < 0 {
				resp.StatusCode = 400
				break
			}
			rows = rows[idx+1:]
		}
		var docs []string
		for _, m := range rows[:min(len(rows), req.StructuredQuery.Limit)] {
			docs = append(docs, fmt.Sprintf(`{"document":{"name":"projects/locket-4252a/databases/locket/documents/history/me/entries/%s","fields":{"canonical_uid":{"stringValue":%q},"date":{"timestampValue":%q},"user":{"stringValue":%q},"thumbnail_url":{"stringValue":"https://firebasestorage.googleapis.com/%s"}}}}`, m.id, m.id, ts(m.at), m.author, cmp.Or(m.media, "image")))
		}
		if len(docs) == 0 {
			docs = append(docs, `{"readTime":"2026-01-01T00:00:00Z"}`)
		}
		out = "[" + strings.Join(docs, ",") + "]"
	case path == "/getLatestMomentV2":
		var v struct{ Data map[string]any }
		_ = json.NewDecoder(r.Body).Decode(&v)
		token, _ := v.Data["sync_token"].(string)
		_, live := v.Data["last_fetch"]
		i := slices.IndexFunc(h.moments, func(m oldMoment) bool { return m.id == token })
		var rows []oldMoment
		switch {
		case live:
			rows = h.moments[i+1:]
		case token == "" && len(h.moments) > 0:
			rows = h.moments[len(h.moments)-1:]
		case i > 0:
			rows = h.moments[i-1 : i]
		}
		var docs []string
		for _, m := range rows {
			docs = append(docs, fmt.Sprintf(`{"canonical_uid":%q,"user":%q,"caption":%q,"thumbnail_url":"https://firebasestorage.googleapis.com/%s","date":{"_seconds":%d}}`, m.id, m.author, "caption "+m.id, cmp.Or(m.media, "image"), h.base.Unix()+int64(m.at)))
		}
		out = `{"result":{"data":[` + strings.Join(docs, ",") + `]}}`
	case path == "/image":
		out = "RIFFxxxxWEBPVP8 "
		if h.fail > 0 {
			h.fail--
			resp.StatusCode = 503
		}
	case path == "/gone":
		resp.StatusCode = 403
	case path == "/fetchUserV2":
		var v struct{ Data map[string]any }
		_ = json.NewDecoder(r.Body).Decode(&v)
		out = fmt.Sprintf(`{"result":{"data":{"uid":%q,"first_name":"Ann"}}}`, v.Data["user_uid"])
	case strings.HasSuffix(path, "/reactions"):
	case path == "/wss_v2/chat", strings.HasPrefix(path, "/v1/accounts"):
		resp.StatusCode = 404
	default:
		h.posted = append(h.posted, path)
		resp.StatusCode = 404
	}
	resp.Body = io.NopCloser(strings.NewReader(out))
	return resp, nil
}

func (h *historyLocket) change(fn func()) {
	h.mu.Lock()
	defer h.mu.Unlock()
	fn()
}

type historyBridge struct {
	*testing.T
	ctx    context.Context
	br     *bridgev2.Bridge
	lc     *LocketClient
	matrix *batchMatrix
	remote *historyLocket
}

func newHistoryBridge(t *testing.T, remote *historyLocket) *historyBridge {
	log := zerolog.New(zerolog.NewTestWriter(t))
	ctx, stop := context.WithTimeout(log.WithContext(t.Context()), 10*time.Second)
	t.Cleanup(stop)
	previous, delay := http.DefaultTransport, retryDelay
	http.DefaultTransport, retryDelay = remote, time.Millisecond
	t.Cleanup(func() { http.DefaultTransport, retryDelay = previous, delay })
	h := &historyBridge{T: t, ctx: ctx, remote: remote,
		matrix: &batchMatrix{fakeMatrix: &fakeMatrix{rooms: map[id.RoomID]string{}, statuses: make(chan *bridgev2.MessageStatus, 100)}}}
	raw, err := dbutil.NewWithDialect(t.TempDir()+"/bridge.db", "sqlite3")
	h.check(err)
	raw.RawDB.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = raw.Close() })
	conn := &LocketConnector{}
	config := &bridgeconfig.BridgeConfig{
		CommandPrefix: "!locket", SplitPortals: true, PortalEventBuffer: 64,
		Permissions: bridgeconfig.PermissionConfig{string(testUser): &bridgeconfig.PermissionLevelAdmin},
	}
	config.Backfill.Enabled = true
	config.Backfill.MaxInitialMessages, config.Backfill.MaxCatchupMessages = 4, 100
	config.Backfill.Queue.Enabled, config.Backfill.Queue.BatchSize = true, 3
	config.Backfill.Queue.MaxBatchesOverride = map[string]int{"dm": -1}
	h.br = bridgev2.NewBridge("locket", raw, log, config, h.matrix, conn, commands.NewProcessor)
	h.check(h.br.StartConnectors(ctx))
	user, err := h.br.GetUserByMXID(ctx, testUser)
	h.check(err)
	login, err := user.NewLogin(ctx, &database.UserLogin{ID: "me", Metadata: &UserLoginMetadata{UID: "me", RefreshToken: "token"}}, &bridgev2.NewLoginParams{
		LoadUserLogin: func(_ context.Context, ul *bridgev2.UserLogin) error {
			ul.Client = newClient(conn, ul, locket.Session{UID: "me", IDToken: "test", RefreshToken: "token", ExpiresAt: time.Now().Add(time.Hour)})
			return nil
		},
	})
	h.check(err)
	h.lc = login.Client.(*LocketClient)
	return h
}

func (h *historyBridge) check(err error) {
	h.Helper()
	if err != nil {
		h.Fatal(err)
	}
}

// settle waits until the room has handled everything queued so far.
func (h *historyBridge) settle(room networkid.PortalID) id.RoomID {
	h.Helper()
	done := make(chan struct{})
	h.lc.userLogin.QueueRemoteEvent(&simplevent.ChatInfoChange{
		EventMeta: simplevent.EventMeta{Type: bridgev2.RemoteEventUnknown, PortalKey: h.lc.key(room), CreatePortal: false,
			PreHandleFunc: func(context.Context, *bridgev2.Portal) { close(done) }},
	})
	select {
	case <-done:
	case <-h.ctx.Done():
		h.Fatal("room is stuck")
	}
	portal, err := h.br.GetExistingPortalByKey(h.ctx, h.lc.key(room))
	h.check(err)
	if portal == nil {
		return ""
	}
	return portal.MXID
}

// backfillAll runs the background queue for a room to its end.
func (h *historyBridge) backfillAll(room networkid.PortalID) (batches int) {
	h.Helper()
	for range 20 {
		task, err := h.br.DB.BackfillTask.GetNextForPortal(h.ctx, h.lc.key(room), false)
		h.check(err)
		if task == nil {
			return
		}
		task.FromQueue = true
		if h.br.DoBackfillTask(h.ctx, task) {
			h.Fatal("backfill failed")
		}
		batches++
	}
	h.Fatal("backfill doesn't end")
	return
}

// timeline lists a room's message IDs by time, and checks for duplicates.
func (h *historyBridge) timeline(room networkid.PortalID, want string) {
	h.Helper()
	var ids []string
	rows, err := h.br.DB.Message.GetMessagesBetweenTimeQuery(h.ctx, h.lc.key(room), time.Unix(0, 0), time.Now().Add(time.Hour))
	h.check(err)
	slices.SortStableFunc(rows, func(a, b *database.Message) int { return a.Timestamp.Compare(b.Timestamp) })
	for _, row := range rows {
		ids = append(ids, string(row.ID))
	}
	if got := strings.Join(ids, " "); got != want {
		h.Fatalf("%s has %q, want %q", room, got, want)
	}
	portal, err := h.br.GetExistingPortalByKey(h.ctx, h.lc.key(room))
	h.check(err)
	if sent := h.matrix.messages(portal.MXID); len(sent) != len(rows) {
		h.Fatalf("%d Matrix messages for %d rows", len(sent), len(rows))
	}
	h.remote.mu.Lock()
	defer h.remote.mu.Unlock()
	if len(h.remote.posted) != 0 {
		h.Fatal("unexpected Locket calls", h.remote.posted)
	}
}

func (h *historyBridge) sent(room id.RoomID, msg string) sentEvent {
	h.Helper()
	for _, e := range h.matrix.messages(room) {
		if e.id == h.matrix.GenerateDeterministicEventID(room, networkid.PortalKey{}, networkid.MessageID(msg), "") {
			return e
		}
	}
	h.Fatal("not sent", msg)
	return sentEvent{}
}

func testHistory() *historyLocket {
	return &historyLocket{
		base: time.Now().Add(-48 * time.Hour).Truncate(time.Second),
		chat: []oldMessage{
			{id: "t1", sender: "ann", body: "first", at: 10},
			{id: "t2", sender: "me", body: "cute", moment: "p2", at: 21},
			{id: "t3", sender: "ann", body: "thanks", reaction: "🔥🥰", at: 30},
			{id: "t4", sender: "me", body: "again", moment: "p2", at: 50},
			{id: "t5", sender: "ann", body: "old one", moment: "unknown", at: 60},
		},
		moments: []oldMoment{
			{id: "p1", author: "ann", media: "gone", at: 5},
			{id: "p2", author: "ann", at: 20},
			{id: "mine1", author: "me", at: 25},
			{id: "p3", author: "ann", at: 40},
			{id: "mine2", author: "me", at: 45},
			{id: "p4", author: "ann", at: 70}, // newer than the last DM
		},
	}
}

func TestBackfill(t *testing.T) {
	h := newHistoryBridge(t, testHistory())
	h.check(h.lc.SyncAll(h.ctx))

	// The first batch has the newest items of both histories, already read.
	dm := h.settle("ann")
	h.timeline("ann", "p3 t4 t5 p4")
	h.matrix.mu.Lock()
	for _, b := range h.matrix.batches {
		if b.SendNotification || b.MarkReadBy == "" {
			t.Error("history causes notifications")
		}
	}
	h.matrix.mu.Unlock()
	// p2 comes with a later batch, and the reply to it already points there.
	eventID := func(msg string) id.EventID {
		return h.matrix.GenerateDeterministicEventID(dm, networkid.PortalKey{}, networkid.MessageID(msg), "")
	}
	if e := h.sent(dm, "t4"); e.content.RelatesTo.GetReplyTo() != eventID("p2") {
		t.Errorf("reply lost its moment: %+v", e.content)
	}
	if e := h.sent(dm, "t5"); e.content.RelatesTo.GetReplyTo() != "" || !strings.HasPrefix(e.content.Body, "> Locket moment") {
		t.Errorf("wrong reply to an unknown moment: %+v", e.content)
	}
	if n := h.backfillAll("ann"); n != 2 {
		t.Error("batches:", n)
	}
	h.timeline("ann", "p1 t1 p2 t2 t3 p3 t4 t5 p4")
	if e := h.sent(dm, "t2"); e.content.RelatesTo.GetReplyTo() != eventID("p2") {
		t.Errorf("reply lost its moment: %+v", e.content)
	}
	if e := h.sent(dm, "p1"); e.content.Body != "[Expired Locket photo] caption p1" || e.sender != "@locket_ann:test" {
		t.Errorf("wrong placeholder: %+v", e)
	}
	if e := h.sent(dm, "p2"); e.content.MsgType != event.MsgImage || e.sender != "@locket_ann:test" {
		t.Errorf("wrong moment: %+v", e)
	}
	reactions, err := h.br.DB.Reaction.GetAllToMessageBySender(h.ctx, "me", "t3", "me")
	h.check(err)
	if others, err := h.lc.otherReactions(h.ctx, "t3", "🔥"); err != nil || len(reactions) != 2 || others != "🥰" {
		t.Error("wrong reactions", reactions, others, err)
	}

	h.settle(BroadcastPortalID)
	h.backfillAll(BroadcastPortalID)
	h.timeline(BroadcastPortalID, "mine1 mine2")
	if len(h.matrix.rooms) != 2 {
		t.Error("wrong rooms", h.matrix.rooms)
	}

	// Syncing again changes nothing.
	h.check(h.lc.SyncAll(h.ctx))
	h.settle("ann")
	h.timeline("ann", "p1 t1 p2 t2 t3 p3 t4 t5 p4")
	h.timeline(BroadcastPortalID, "mine1 mine2")

	// After downtime, missed DMs and moments arrive once and in order. The
	// account's own DM that was saved under its client token isn't repeated.
	h.check(h.br.DB.Message.Insert(h.ctx, &database.Message{ID: "token", MXID: "$token", Room: h.lc.key("ann"), SenderID: "me", Timestamp: h.remote.base.Add(75 * time.Second), Metadata: &MessageMetadata{}}))
	h.matrix.mu.Lock()
	h.matrix.events = append(h.matrix.events, sentEvent{id: "$token", room: dm, kind: event.EventMessage})
	h.matrix.mu.Unlock()
	h.remote.change(func() {
		h.remote.chat = append(h.remote.chat, oldMessage{id: "t6", sender: "me", body: "sent", token: "token", at: 76}, oldMessage{id: "t7", sender: "ann", body: "missed", at: 80}, oldMessage{id: "t8", sender: "me", body: "nice", moment: "p5", at: 95})
		h.remote.moments = append(h.remote.moments, oldMoment{id: "p5", author: "ann", at: 90}, oldMoment{id: "mine3", author: "me", at: 91})
	})
	h.check(h.lc.SyncAll(h.ctx))
	h.settle("ann")
	h.settle(BroadcastPortalID)
	h.timeline("ann", "p1 t1 p2 t2 t3 p3 t4 t5 p4 token t7 p5 t8")
	h.timeline(BroadcastPortalID, "mine1 mine2 mine3")
	if e := h.sent(dm, "t8"); e.content.RelatesTo.GetReplyTo() != eventID("p5") {
		t.Errorf("missed reply lost its moment: %+v", e.content)
	}
}

// A room from before backfill continues from its oldest message.
func TestBackfillExistingRoom(t *testing.T) {
	h := newHistoryBridge(t, testHistory())
	h.br.Config.Backfill.Enabled = false
	h.check(h.lc.SyncAll(h.ctx))
	if len(h.matrix.rooms) != 1 {
		t.Fatal("created empty rooms")
	}
	h.remote.change(func() {
		h.remote.moments = append(h.remote.moments, oldMoment{id: "p5", author: "ann", at: 90}, oldMoment{id: "mine3", author: "me", at: 91})
	})
	h.check(h.lc.SyncAll(h.ctx))
	h.settle("ann")
	h.count("ann", 1)
	h.br.Config.Backfill.Enabled = true
	h.check(h.lc.SyncAll(h.ctx))
	h.settle("ann")
	h.settle(BroadcastPortalID)
	// A passing failure keeps the place in the history.
	h.remote.change(func() { h.remote.fail = 2 })
	h.backfillAll("ann")
	h.backfillAll(BroadcastPortalID)
	h.timeline("ann", "p1 t1 p2 t2 t3 p3 t4 t5 p4 p5")
	h.timeline(BroadcastPortalID, "mine1 mine2 mine3")
	if !t.Failed() && len(h.matrix.rooms) != 2 {
		t.Error("wrong rooms", h.matrix.rooms)
	}
}

func (h *historyBridge) count(room networkid.PortalID, want int) {
	h.Helper()
	if n, err := h.br.DB.Message.CountMessagesInPortal(h.ctx, h.lc.key(room)); err != nil || n != want {
		h.Fatal(room, n, err)
	}
}

func TestBackfillTransientFailure(t *testing.T) {
	h := newHistoryBridge(t, testHistory())
	h.check(h.lc.SyncAll(h.ctx))
	h.settle("ann")
	h.remote.change(func() { h.remote.fail = 1000 })
	task, err := h.br.DB.BackfillTask.GetNextForPortal(h.ctx, h.lc.key("ann"), false)
	h.check(err)
	cursor := task.Cursor
	if !h.br.DoBackfillTask(h.ctx, task) {
		t.Fatal("media outage was ignored")
	}
	task, err = h.br.DB.BackfillTask.GetNextForPortal(h.ctx, h.lc.key("ann"), false)
	h.check(err)
	if task.Cursor != cursor || task.IsDone {
		t.Fatal("skipped history")
	}

	// A failed moment also holds back the feed position.
	h.remote.change(func() { h.remote.moments = append(h.remote.moments, oldMoment{id: "p5", author: "ann", at: 90}) })
	if h.lc.syncMoments(h.ctx) == nil || h.lc.userLogin.Metadata.(*UserLoginMetadata).SyncToken != "p4" {
		t.Fatal("feed position passed a failed moment")
	}
	h.remote.change(func() { h.remote.fail = 0 })
	h.check(h.lc.syncMoments(h.ctx))
	h.backfillAll("ann")
	h.count("ann", 10)
}

func TestConnectAndSyncCommand(t *testing.T) {
	h := newHistoryBridge(t, testHistory())
	h.lc.Connect(h.ctx)
	defer h.lc.Disconnect()
	for n := 0; n < 4; time.Sleep(5 * time.Millisecond) {
		var err error
		n, err = h.br.DB.Message.CountMessagesInPortal(h.ctx, h.lc.key("ann"))
		h.check(err)
	}
	h.settle("ann")
	h.timeline("ann", "p3 t4 t5 p4")
	h.remote.change(func() {
		h.remote.chat = append(h.remote.chat, oldMessage{id: "t6", sender: "ann", body: "new", at: 80})
	})
	h.br.Commands.Handle(h.ctx, "!management:test", "$command", h.lc.userLogin.User, "sync", "")
	h.settle("ann")
	h.timeline("ann", "p3 t4 t5 p4 t6")
	if got := h.matrix.messages("!management:test"); len(got) != 1 || !strings.HasPrefix(got[0].content.Body, "Locket is synced.") {
		t.Fatal("wrong reply", got)
	}
}

func TestArchiveResumesAndFillsGapsInCompletedChats(t *testing.T) {
	remote := testHistory()
	remote.archive = []oldMoment{
		{id: "p4", author: "ann", at: 70}, // already bridged by the initial chat sync
		{id: "gap", author: "ann", at: 39},
		{id: "own", author: "me", at: 35},
		{id: "old", author: "ann", at: 3},
	}
	h := newHistoryBridge(t, remote)
	h.check(h.lc.SyncAll(h.ctx))
	dm := h.settle("ann")
	h.settle(BroadcastPortalID)
	h.backfillAll("ann")
	h.backfillAll(BroadcastPortalID)
	meta := h.lc.userLogin.Metadata.(*UserLoginMetadata)
	remote.change(func() { remote.fail = 3 })
	if err := h.lc.syncArchive(h.ctx, 2, 1, 0); err == nil || meta.Archive.Pages != 0 {
		t.Fatal("failed upload advanced archive")
	}
	h.check(h.lc.syncArchive(h.ctx, 2, 1, 0))
	if meta.Archive.Pages != 1 || meta.Archive.Done || meta.Archive.Oldest.ID != "gap" {
		t.Fatal("did not checkpoint first page")
	}
	h.timeline("ann", "p1 t1 p2 t2 t3 gap p3 t4 t5 p4")
	if e := h.sent(dm, "gap"); e.content.MsgType != event.MsgImage || e.sender != "@locket_ann:test" {
		t.Fatal("incorrect archived media or author")
	}
	// More than one page arrived while the bridge was down.
	remote.change(func() {
		remote.archive = append([]oldMoment{
			{id: "n3", author: "ann", at: 103}, {id: "n2", author: "ann", at: 102}, {id: "n1", author: "ann", at: 101},
		}, remote.archive...)
	})
	h.check(h.lc.syncArchive(h.ctx, 2, -1, 0))
	if !meta.Archive.Done || meta.Archive.Newest.ID != "n3" || meta.Archive.Oldest.ID != "old" {
		t.Fatal("incomplete archive")
	}
	h.check(h.lc.syncArchive(h.ctx, 2, -1, 0))
	h.timeline("ann", "old p1 t1 p2 t2 t3 gap p3 t4 t5 p4 n1 n2 n3")
	h.timeline(BroadcastPortalID, "mine1 own mine2")
	for _, batch := range h.matrix.batches {
		if batch.SendNotification {
			t.Fatal("history would notify")
		}
	}
}

func TestArchiveCreatesMomentOnlyDM(t *testing.T) {
	remote := testHistory()
	remote.archive = []oldMoment{{id: "first", author: "bob", at: 5}}
	h := newHistoryBridge(t, remote)
	err := h.lc.syncArchive(h.ctx, 3, -1, 0)
	if errors.Is(err, errChatPending) {
		h.settle("bob")
		h.backfillAll("bob")
		err = h.lc.syncArchive(h.ctx, 3, -1, 0)
	}
	h.check(err)
	dm := h.settle("bob")
	h.timeline("bob", "first")
	if h.sent(dm, "first").sender != "@locket_bob:test" {
		t.Fatal("wrong moment author")
	}
}
