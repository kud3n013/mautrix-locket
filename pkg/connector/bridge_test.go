package connector

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os/exec"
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
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/bridgev2/status"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

const testUser = id.UserID("@me:test")

type sentEvent struct {
	id      id.EventID
	room    id.RoomID
	sender  id.UserID
	kind    event.Type
	content *event.MessageEventContent
	raw     any
}

// fakeMatrix is a homeserver stand-in that outlives bridge restarts.
type fakeMatrix struct {
	bridgev2.MatrixConnector
	mu       sync.Mutex
	n        int
	events   []sentEvent
	rooms    map[id.RoomID]string
	statuses chan *bridgev2.MessageStatus
}

func (m *fakeMatrix) Init(*bridgev2.Bridge)       {}
func (m *fakeMatrix) Start(context.Context) error { return nil }
func (m *fakeMatrix) PreStop()                    {}
func (m *fakeMatrix) Stop()                       {}
func (m *fakeMatrix) ServerName() string          { return "test" }
func (m *fakeMatrix) GetCapabilities() *bridgev2.MatrixCapabilities {
	return &bridgev2.MatrixCapabilities{}
}
func (m *fakeMatrix) ParseGhostMXID(u id.UserID) (networkid.UserID, bool) {
	name, ok := strings.CutPrefix(u.Localpart(), "locket_")
	return networkid.UserID(name), ok
}
func (m *fakeMatrix) FormatGhostMXID(u networkid.UserID) id.UserID {
	return id.NewUserID("locket_"+string(u), "test")
}
func (m *fakeMatrix) GhostIntent(u networkid.UserID) bridgev2.MatrixAPI {
	return &fakeIntent{m: m, mxid: m.FormatGhostMXID(u)}
}
func (m *fakeMatrix) BotIntent() bridgev2.MatrixAPI { return &fakeIntent{m: m, mxid: "@bot:test"} }
func (m *fakeMatrix) NewUserIntent(context.Context, id.UserID, string) (bridgev2.MatrixAPI, string, error) {
	return nil, "", nil
}
func (m *fakeMatrix) SendBridgeStatus(context.Context, *status.BridgeState) error { return nil }
func (m *fakeMatrix) SendMessageStatus(_ context.Context, s *bridgev2.MessageStatus, _ *bridgev2.MessageStatusEventInfo) {
	m.statuses <- s
}
func (m *fakeMatrix) GetPowerLevels(context.Context, id.RoomID) (*event.PowerLevelsEventContent, error) {
	return &event.PowerLevelsEventContent{}, nil
}
func (m *fakeMatrix) GetMembers(context.Context, id.RoomID) (map[id.UserID]*event.MemberEventContent, error) {
	return map[id.UserID]*event.MemberEventContent{}, nil
}
func (m *fakeMatrix) GetMemberInfo(context.Context, id.RoomID, id.UserID) (*event.MemberEventContent, error) {
	return nil, nil
}
func (m *fakeMatrix) GenerateDeterministicRoomID(networkid.PortalKey) id.RoomID { return "" }
func (m *fakeMatrix) GenerateReactionEventID(id.RoomID, *database.Message, networkid.UserID, networkid.EmojiID) id.EventID {
	return ""
}
func (m *fakeMatrix) next(prefix string) string { m.n++; return fmt.Sprintf("%s%d", prefix, m.n) }

func (m *fakeMatrix) messages(room id.RoomID) (out []sentEvent) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, e := range m.events {
		if e.room == room && e.kind == event.EventMessage {
			out = append(out, e)
		}
	}
	return
}

type fakeIntent struct {
	bridgev2.MatrixAPI
	m    *fakeMatrix
	mxid id.UserID
}

func (i *fakeIntent) GetMXID() id.UserID   { return i.mxid }
func (i *fakeIntent) IsDoublePuppet() bool { return false }
func (i *fakeIntent) SendMessage(_ context.Context, room id.RoomID, kind event.Type, c *event.Content, _ *bridgev2.MatrixSendExtra) (*mautrix.RespSendEvent, error) {
	i.m.mu.Lock()
	defer i.m.mu.Unlock()
	e := sentEvent{id: id.EventID(i.m.next("$e")), room: room, sender: i.mxid, kind: kind, raw: c.Parsed}
	e.content, _ = c.Parsed.(*event.MessageEventContent)
	i.m.events = append(i.m.events, e)
	return &mautrix.RespSendEvent{EventID: e.id}, nil
}
func (i *fakeIntent) SendState(context.Context, id.RoomID, event.Type, string, *event.Content, time.Time) (*mautrix.RespSendEvent, error) {
	return &mautrix.RespSendEvent{EventID: "$state"}, nil
}
func (i *fakeIntent) DownloadMedia(ctx context.Context, u id.ContentURIString, f *event.EncryptedFileInfo) ([]byte, error) {
	return fakeUpload{}.DownloadMedia(ctx, u, f)
}
func (i *fakeIntent) UploadMedia(context.Context, id.RoomID, []byte, string, string) (id.ContentURIString, *event.EncryptedFileInfo, error) {
	return "mxc://test/file", nil, nil
}
func (i *fakeIntent) SetDisplayName(context.Context, string) error                     { return nil }
func (i *fakeIntent) SetAvatarURL(context.Context, id.ContentURIString) error          { return nil }
func (i *fakeIntent) SetExtraProfileMeta(context.Context, any) error                   { return nil }
func (i *fakeIntent) SetProfile(context.Context, any) error                            { return nil }
func (i *fakeIntent) EnsureInvited(context.Context, id.RoomID, id.UserID) error        { return nil }
func (i *fakeIntent) MarkRead(context.Context, id.RoomID, id.EventID, time.Time) error { return nil }
func (i *fakeIntent) EnsureJoined(context.Context, id.RoomID, ...bridgev2.EnsureJoinedParams) error {
	return nil
}
func (i *fakeIntent) CreateRoom(_ context.Context, req *mautrix.ReqCreateRoom) (id.RoomID, error) {
	i.m.mu.Lock()
	defer i.m.mu.Unlock()
	room := id.RoomID(i.m.next("!r") + ":test")
	i.m.rooms[room] = ""
	for _, e := range req.InitialState {
		if name, ok := e.Content.Parsed.(*event.RoomNameEventContent); ok {
			i.m.rooms[room] = name.Name
		}
	}
	return room, nil
}

type fakeCommands struct{}

func (fakeCommands) Handle(context.Context, id.RoomID, id.EventID, *bridgev2.User, string, id.EventID) {
}

// fakeLocket serves a feed and reactions, and records what the bridge sends.
type fakeLocket struct {
	mu        sync.Mutex
	feed      []string
	reactions map[string][]string // moment -> emoji per tap, all from "peer"
	calls     []string
	posts     int
}

func (f *fakeLocket) RoundTrip(r *http.Request) (*http.Response, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	resp := &http.Response{StatusCode: 200, Header: make(http.Header)}
	var body struct{ Data map[string]any }
	if r.Body != nil && strings.Contains(r.URL.Host, "api.locketcamera.com") {
		_ = json.NewDecoder(r.Body).Decode(&body)
	}
	d, out := body.Data, `{"result":{"status":200,"data":{}}}`
	record := func(keys ...string) {
		call := strings.TrimPrefix(r.URL.Path, "/")
		for _, k := range keys {
			call += fmt.Sprintf(" %s=%v", k, d[k])
		}
		f.calls = append(f.calls, call)
	}
	switch path := r.URL.Path; {
	case path == "/getLatestMomentV2":
		out = `{"result":{"status":200,"data":[` + strings.Join(f.feed, ",") + `]}}`
	case path == "/image":
		out = "RIFFxxxxWEBPVP8 "
	case path == "/fetchUserV2":
		out = fmt.Sprintf(`{"result":{"data":{"uid":%q,"first_name":"Sam"}}}`, d["user_uid"])
	case path == "/postMomentV2":
		f.posts++
		record("sent_to_all", "recipients")
		out = fmt.Sprintf(`{"result":{"data":{"canonical_uid":"mine%d"}}}`, f.posts)
		// The feed can show the post before the bridge has saved it.
		f.feed = append(f.feed, moment(fmt.Sprintf("mine%d", f.posts), "me"))
	case path == "/sendChatMessageV2":
		record("receiver_uid", "msg", "moment_uid")
		out = `{"result":{"data":{"msg_id":"sent"}}}`
	case path == "/sendChatMessageReaction", path == "/removeChatMessageReaction":
		record("conversation_id", "message_id", "emoji")
	case path == "/reactToMoment":
		record("moment_uid", "reaction")
	case strings.HasSuffix(path, "/users/me/conversations"):
		out = `{"documents":[{"name":"x/documents/users/me/conversations/conv","fields":{"members":{"arrayValue":{"values":[{"stringValue":"me"},{"stringValue":"peer"}]}}}}]}`
	case strings.HasSuffix(path, "/reactions"):
		parts := strings.Split(path, "/")
		var docs []string
		for _, e := range f.reactions[parts[len(parts)-2]] {
			docs = append(docs, fmt.Sprintf(`{"fields":{"user":{"stringValue":"peer"},"string":{"stringValue":%q}}}`, e))
		}
		out = `{"documents":[` + strings.Join(docs, ",") + `]}`
	case strings.HasPrefix(path, "/v0/b/locket-img/"):
		resp.Header.Set("X-Goog-Upload-URL", "https://firebasestorage.googleapis.com/upload")
	case path == "/upload":
		out = `{"downloadTokens":"fixture"}`
	default:
		return nil, fmt.Errorf("unexpected request %s", path)
	}
	resp.Body = io.NopCloser(strings.NewReader(out))
	return resp, nil
}

func moment(uid, author string) string {
	return fmt.Sprintf(`{"canonical_uid":%q,"user":%q,"thumbnail_url":"https://firebasestorage.googleapis.com/image","date":{"_seconds":%d}}`, uid, author, time.Now().Unix())
}

func TestBridgeEndToEnd(t *testing.T) {
	if _, err := exec.LookPath("ffmpeg"); err != nil {
		t.Skip("requires ffmpeg")
	}
	ctx, stop := context.WithTimeout(t.Context(), time.Minute)
	defer stop()
	log := zerolog.New(zerolog.NewTestWriter(t))
	ctx = log.WithContext(ctx)
	remote := &fakeLocket{feed: []string{moment("old", "peer")}, reactions: map[string][]string{}}
	previous := http.DefaultTransport
	http.DefaultTransport = remote
	t.Cleanup(func() { http.DefaultTransport = previous })
	matrix := &fakeMatrix{rooms: map[id.RoomID]string{}, statuses: make(chan *bridgev2.MessageStatus, 100)}
	path := t.TempDir() + "/bridge.db"
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}

	var br *bridgev2.Bridge
	var lc *LocketClient
	var raw *dbutil.Database
	start := func() {
		var err error
		raw, err = dbutil.NewWithDialect(path, "sqlite3")
		check(err)
		raw.RawDB.SetMaxOpenConns(1)
		conn := &LocketConnector{}
		br = bridgev2.NewBridge("locket", raw, log, &bridgeconfig.BridgeConfig{
			CommandPrefix: "!locket", SplitPortals: true, PortalEventBuffer: 64,
			Permissions: bridgeconfig.PermissionConfig{string(testUser): &bridgeconfig.PermissionLevelAdmin},
		}, matrix, conn, func(*bridgev2.Bridge) bridgev2.CommandProcessor { return fakeCommands{} })
		check(br.StartConnectors(ctx))
		user, err := br.GetUserByMXID(ctx, testUser)
		check(err)
		login, err := br.GetExistingUserLoginByID(ctx, "me")
		check(err)
		session := locket.Session{UID: "me", IDToken: "test", RefreshToken: "token", ExpiresAt: time.Now().Add(time.Hour)}
		if login == nil {
			login, err = user.NewLogin(ctx, &database.UserLogin{ID: "me", Metadata: &UserLoginMetadata{UID: "me", RefreshToken: "token"}}, &bridgev2.NewLoginParams{
				LoadUserLogin: func(_ context.Context, ul *bridgev2.UserLogin) error {
					ul.Client = newClient(conn, ul, session)
					return nil
				},
			})
			check(err)
		} else {
			login.Client = newClient(conn, login, session)
		}
		lc = login.Client.(*LocketClient)
	}
	poll := func() {
		t.Helper()
		check(lc.syncOnce(ctx))
		lc.syncReactions(ctx)
	}
	room := func(key networkid.PortalID) id.RoomID {
		t.Helper()
		p, err := br.GetExistingPortalByKey(ctx, lc.key(key))
		check(err)
		if p == nil {
			return ""
		}
		return p.MXID
	}
	n := 0
	send := func(room id.RoomID, kind event.Type, content any) id.EventID {
		t.Helper()
		n++
		evt := &event.Event{ID: id.EventID(fmt.Sprintf("$user%d", n)), RoomID: room, Sender: testUser, Type: kind, Timestamp: time.Now().UnixMilli(), Content: event.Content{Parsed: content}}
		if red, ok := content.(*event.RedactionEventContent); ok {
			evt.Redacts = red.Redacts
		}
		br.QueueMatrixEvent(ctx, evt)
		select {
		case s := <-matrix.statuses:
			if s.Status != event.MessageStatusSuccess {
				t.Fatalf("Matrix event failed: %+v", s)
			}
		case <-ctx.Done():
			t.Fatal("no status for Matrix event")
		}
		return evt.ID
	}
	expectCalls := func(want ...string) {
		t.Helper()
		remote.mu.Lock()
		defer remote.mu.Unlock()
		if strings.Join(remote.calls, "\n") != strings.Join(want, "\n") {
			t.Fatalf("Locket calls:\n%s\nwant:\n%s", strings.Join(remote.calls, "\n"), strings.Join(want, "\n"))
		}
		remote.calls = nil
	}
	waitMessages := func(room id.RoomID, count int) []sentEvent {
		t.Helper()
		for {
			got := matrix.messages(room)
			if len(got) >= count || ctx.Err() != nil {
				if len(got) != count {
					t.Fatalf("got %d messages, want %d", len(got), count)
				}
				return got
			}
			time.Sleep(10 * time.Millisecond)
		}
	}

	// The first poll creates only the broadcast room and skips old moments.
	start()
	poll()
	broadcast := room(BroadcastPortalID)
	if broadcast == "" || len(matrix.rooms) != 1 || matrix.rooms[broadcast] != "Locket Broadcast" {
		t.Fatal("unexpected rooms", matrix.rooms)
	}

	// A friend's moment lands in their DM, once.
	remote.feed = append(remote.feed, moment("new", "peer"))
	poll()
	poll()
	dm := room("peer")
	got := waitMessages(dm, 1)
	if got[0].content.MsgType != event.MsgImage || got[0].sender != "@locket_peer:test" {
		t.Fatalf("wrong moment event %+v", got[0])
	}
	momentEvent := got[0].id

	// A broadcast goes to everyone and isn't echoed back by the feed.
	photo := func(caption string) *event.MessageEventContent {
		return &event.MessageEventContent{MsgType: event.MsgImage, Body: caption, FileName: "a.png", URL: "mxc://test/image"}
	}
	post := send(broadcast, event.EventMessage, photo("Coffee"))
	expectCalls("postMomentV2 sent_to_all=true recipients=[]")
	poll()
	waitMessages(broadcast, 0)

	// Reactions become one reply, then edits of it, also after a restart.
	remote.reactions["mine1"] = []string{"❤️", "❤️", "❤️", "❤️", "🔥"}
	poll()
	poll()
	got = waitMessages(broadcast, 1)
	summary := got[0]
	if summary.sender != "@bot:test" || summary.content.Body != "Sam: ❤️ ×4, 🔥" || summary.content.RelatesTo.GetReplyTo() != post {
		t.Fatalf("wrong summary %+v", summary.content)
	}
	check(raw.Close())
	start()
	poll()
	waitMessages(broadcast, 1)
	waitMessages(dm, 1)
	remote.reactions["mine1"] = append(remote.reactions["mine1"], "🔥")
	poll()
	got = waitMessages(broadcast, 2)
	if got[1].content.RelatesTo.GetReplaceID() != summary.id || got[1].content.NewContent.Body != "Sam: ❤️ ×4, 🔥 ×2" {
		t.Fatalf("wrong edit %+v", got[1].content)
	}

	// In the DM, media targets one friend and replies carry the moment.
	send(dm, event.EventMessage, photo("a.png"))
	reply := &event.MessageEventContent{MsgType: event.MsgText, Body: "nice"}
	reply.RelatesTo = (&event.RelatesTo{}).SetReplyTo(momentEvent)
	send(dm, event.EventMessage, reply)
	expectCalls("postMomentV2 sent_to_all=false recipients=[peer]", "sendChatMessageV2 receiver_uid=peer msg=nice moment_uid=new")
	poll()
	waitMessages(dm, 1)
	waitMessages(broadcast, 2)

	// A comment on a broadcast arrives in the DM with context.
	lc.queueChat(locket.ChatMessage{ID: "comment", SenderUID: "peer", ReceiverUID: "me", Body: "<yum>", MomentUID: "mine1", Timestamp: time.Now()})
	got = waitMessages(dm, 2)
	if c := got[1].content; c.Body != "> Your Locket: Coffee\n\n<yum>" || !strings.Contains(c.FormattedBody, string(post[1:])) || !strings.HasSuffix(c.FormattedBody, "&lt;yum&gt;") || c.RelatesTo.GetReplyTo() != "" {
		t.Fatalf("wrong comment %+v", c)
	}
	comment := got[1].id
	lc.queueChat(locket.ChatMessage{ID: "comment2", SenderUID: "me", ReceiverUID: "peer", Body: "wow", MomentUID: "new", Timestamp: time.Now()})
	if got = waitMessages(dm, 3); got[2].content.RelatesTo.GetReplyTo() != momentEvent || got[2].content.Body != "wow" {
		t.Fatalf("wrong reply %+v", got[2].content)
	}

	// Several emojis work on DMs and moments, and each can be removed.
	react := func(target id.EventID, emoji string) id.EventID {
		t.Helper()
		return send(dm, event.EventReaction, &event.ReactionEventContent{RelatesTo: event.RelatesTo{Type: event.RelAnnotation, EventID: target, Key: emoji}})
	}
	unreact := func(target id.EventID) {
		t.Helper()
		send(dm, event.EventRedaction, &event.RedactionEventContent{Redacts: target})
	}
	fire := react(comment, "🔥")
	love := react(comment, "🥰")
	unreact(fire)
	unreact(love)
	expectCalls(
		"sendChatMessageReaction conversation_id=conv message_id=comment emoji=🔥",
		"sendChatMessageReaction conversation_id=conv message_id=comment emoji=🔥🥰",
		"sendChatMessageReaction conversation_id=conv message_id=comment emoji=🥰",
		"removeChatMessageReaction conversation_id=conv message_id=comment emoji=<nil>",
	)
	fire = react(momentEvent, "🔥")
	react(momentEvent, "🥰")
	unreact(fire)
	react(momentEvent, "🔥")
	expectCalls("reactToMoment moment_uid=new reaction=🔥", "reactToMoment moment_uid=new reaction=🥰", "reactToMoment moment_uid=new reaction=🔥")
	check(raw.Close())
}
