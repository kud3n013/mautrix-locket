package connector

import (
	"bytes"
	"context"
	"encoding/json"
	"image"
	"image/png"
	"io"
	"net/http"
	"os/exec"
	"strings"
	"testing"
	"time"

	_ "github.com/mattn/go-sqlite3"
	"go.mau.fi/mautrix-locket/pkg/locket"
	"go.mau.fi/util/dbutil"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

func TestGetName(t *testing.T) {
	name := (&LocketConnector{}).GetName()
	if name.DisplayName != "Locket" || name.NetworkID != "locket" || name.BeeperBridgeType != "locket" || name.DefaultCommandPrefix != "!locket" {
		t.Fatalf("unexpected Locket identity: %+v", name)
	}
}

func TestLoginFlows(t *testing.T) {
	lc := &LocketConnector{}
	for _, flow := range lc.GetLoginFlows() {
		process, err := lc.CreateLogin(t.Context(), nil, flow.ID)
		if err != nil {
			t.Fatal(err)
		}
		step, err := process.Start(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if !strings.HasPrefix(step.StepID, "fi.mau.locket.") {
			t.Fatalf("unexpected login step ID: %q", step.StepID)
		}
		fields := step.UserInputParams.Fields
		if fields[len(fields)-1].Type != bridgev2.LoginInputFieldTypePassword {
			t.Fatal("unmasked credential field")
		}
		if (flow.ID == LoginFlowIDRefreshToken) != (fields[0].ID == "refresh_token") {
			t.Error("wrong login field")
		}
	}
}

func TestRouting(t *testing.T) {
	login := &bridgev2.UserLogin{UserLogin: &database.UserLogin{ID: "me"}}
	lc := newClient(&LocketConnector{}, login, locket.Session{UID: "me"})
	for _, tc := range []struct{ from, to, peer string }{{"me", "bob", "bob"}, {"alice", "me", "alice"}, {"other", "alice", ""}, {"", "me", ""}, {"me", "feed", ""}, {"me", "me", ""}} {
		evt := lc.chatEvent(locket.ChatMessage{ID: "dm", SenderUID: tc.from, ReceiverUID: tc.to, Body: "text"})
		if tc.peer == "" {
			if evt != nil {
				t.Error("misrouted", tc)
			}
			continue
		}
		if evt == nil || evt.PortalKey != lc.key(networkid.PortalID(tc.peer)) || evt.Sender.IsFromMe != (tc.from == "me") || !evt.CreatePortal || evt.Sender.SenderLogin != "" && tc.from != "me" {
			t.Error("wrong attribution", tc)
		}
	}
	lc.connector.Config.InboundMomentsMode = InboundModeDM
	for _, tc := range []struct {
		m    locket.Moment
		feed bool
		want networkid.PortalID
	}{
		{locket.Moment{AuthorUID: "alice"}, false, "alice"},
		{locket.Moment{AuthorUID: "alice"}, true, FeedPortalID},
		{locket.Moment{AuthorUID: "me"}, false, BroadcastPortalID},
		{locket.Moment{AuthorUID: "me"}, true, BroadcastPortalID},
		{locket.Moment{AuthorUID: "me", Recipients: []string{"alice"}}, false, "alice"},
		{locket.Moment{AuthorUID: "me", Recipients: []string{"alice", "bob"}}, false, BroadcastPortalID},
		{locket.Moment{AuthorUID: "broadcast"}, false, ""},
	} {
		lc.connector.Config.InboundMomentsMode = InboundModeDM
		if tc.feed {
			lc.connector.Config.InboundMomentsMode = InboundModeFeed
		}
		if got, ok := lc.momentPortal(tc.m); got != tc.want || ok != (tc.want != "") {
			t.Errorf("%+v went to %q", tc, got)
		}
	}
	portal := &bridgev2.Portal{Portal: &database.Portal{PortalKey: lc.key(FeedPortalID)}}
	target := &database.Message{ID: "post", Room: portal.PortalKey, Metadata: &MessageMetadata{MomentUID: "post", AuthorUID: "alice"}}
	if meta, err := lc.target(portal, target); err != nil || meta == nil {
		t.Fatal(err)
	}
	del := &bridgev2.MatrixMessageRemove{TargetMessage: target}
	del.Portal = portal
	if err := lc.HandleMatrixMessageRemove(t.Context(), del); err == nil {
		t.Fatal("allowed deleting another author's moment")
	}
	msg := &bridgev2.MatrixMessage{ReplyTo: target}
	msg.Portal = portal
	msg.Content = &event.MessageEventContent{MsgType: event.MsgImage}
	if _, err := lc.HandleMatrixMessage(t.Context(), msg); err == nil {
		t.Fatal("broadcast a reply")
	}
	msg.Portal = &bridgev2.Portal{Portal: &database.Portal{PortalKey: lc.key(BroadcastPortalID)}}
	msg.Content = &event.MessageEventContent{MsgType: event.MsgText, Body: "text"}
	if _, err := lc.HandleMatrixMessage(t.Context(), msg); err == nil {
		t.Fatal("accepted text in the broadcast room")
	}
	target.Room.Receiver = "other"
	if _, err := lc.target(portal, target); err == nil {
		t.Fatal("accepted another login's moment")
	}
}

func TestValidateConfig(t *testing.T) {
	for mode, ok := range map[string]bool{"": true, "dm": true, "feed": true, "Feed": false} {
		if err := (&LocketConnector{Config: Config{InboundMomentsMode: mode}}).ValidateConfig(); (err == nil) != ok {
			t.Errorf("mode %q: %v", mode, err)
		}
	}
}

func TestSQLiteRestartAndReplay(t *testing.T) {
	ctx := t.Context()
	path := t.TempDir() + "/test.db"
	conn := &LocketConnector{}
	open := func() *dbutil.Database {
		raw, err := dbutil.NewWithDialect(path, "sqlite3")
		if err != nil {
			t.Fatal(err)
		}
		raw.RawDB.SetMaxOpenConns(1)
		conn.br = &bridgev2.Bridge{DB: database.New("test", conn.GetDBMetaTypes(), raw)}
		if err = conn.br.DB.Upgrade(ctx); err != nil {
			t.Fatal(err)
		}
		return raw
	}
	db := open()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	row := &database.UserLogin{ID: "me", UserMXID: "@test:localhost", Metadata: &UserLoginMetadata{UID: "me", RefreshToken: "example"}}
	check(conn.br.DB.User.Insert(ctx, &database.User{MXID: row.UserMXID}))
	check(conn.br.DB.UserLogin.Insert(ctx, row))
	login := &bridgev2.UserLogin{UserLogin: row, Bridge: conn.br}
	lc := newClient(conn, login, locket.Session{UID: "me"})
	check(lc.applyBatch(ctx, &locket.FeedBatch{Moments: []locket.Moment{{ID: "historical"}}, SyncToken: "baseline", LastFetch: 123}))
	room := lc.key(FeedPortalID)
	check(conn.br.DB.Portal.Insert(ctx, &database.Portal{PortalKey: room, MXID: "!feed:test"}))
	check(conn.br.DB.Message.Insert(ctx, &database.Message{Room: room, MXID: "$example", ID: "posted", Metadata: &MessageMetadata{MomentUID: "posted", AuthorUID: "me"}, Timestamp: time.Now()}))
	check(db.Close())
	db = open()
	defer db.Close()
	restored, err := conn.br.DB.UserLogin.GetByID(ctx, "me")
	check(err)
	meta := restored.Metadata.(*UserLoginMetadata)
	if meta.SyncToken != "baseline" || meta.LastFetchMs != 123 {
		t.Fatal("lost cursor")
	}
	login = &bridgev2.UserLogin{UserLogin: restored, Bridge: conn.br}
	check(conn.LoadUserLogin(ctx, login))
	lc = login.Client.(*LocketClient)
	// Existing events should never reach the queue (no Matrix transport in this test).
	check(lc.applyBatch(ctx, &locket.FeedBatch{Moments: []locket.Moment{{ID: "historical"}, {ID: "baseline"}, {ID: "posted"}}, SyncToken: "posted", LastFetch: 456}))
	if meta.LastFetchMs != 456 || meta.SyncToken != "posted" {
		t.Fatal("cursor did not advance")
	}
	msg, err := conn.br.DB.Message.GetPartByID(ctx, "me", "posted", "")
	check(err)
	if msg.Metadata.(*MessageMetadata).AuthorUID != "me" {
		t.Fatal("lost moment metadata")
	}
}

type fakeUpload struct{ bridgev2.MatrixAPI }

func (fakeUpload) UploadMedia(context.Context, id.RoomID, []byte, string, string) (id.ContentURIString, *event.EncryptedFileInfo, error) {
	return "mxc://test/file", nil, nil
}

func (fakeUpload) DownloadMedia(context.Context, id.ContentURIString, *event.EncryptedFileInfo) ([]byte, error) {
	var buf bytes.Buffer
	err := png.Encode(&buf, image.NewRGBA(image.Rect(0, 0, 96, 96)))
	return buf.Bytes(), err
}

type fixtureTransport func(*http.Request) (*http.Response, error)

func (fn fixtureTransport) RoundTrip(r *http.Request) (*http.Response, error) { return fn(r) }

func TestMatrixFeedRoundTrip(t *testing.T) {
	if _, err := exec.LookPath("ffmpeg"); err != nil {
		t.Skip("requires ffmpeg")
	}
	ctx := t.Context()
	t.Setenv("LOCKET_APP_CHECK", "")
	previous := http.DefaultTransport
	t.Cleanup(func() { http.DefaultTransport = previous })
	const imageLink = "https://firebasestorage.googleapis.com/image"
	profiles := 0
	http.DefaultTransport = fixtureTransport(func(r *http.Request) (*http.Response, error) {
		resp := &http.Response{StatusCode: 200, Header: make(http.Header)}
		data := ""
		switch {
		case r.URL.Path == "/image":
			data = "RIFFxxxxWEBPVP8 "
		case r.URL.Path == "/fetchUserV2":
			profiles++
			data = `{"result":{"data":{"uid":"peer","first_name":"Sam","profile_picture_url":"` + imageLink + `"}}}`
		case r.URL.Path == "/sendChatMessageV2":
			var p struct{ Data map[string]any }
			if json.NewDecoder(r.Body).Decode(&p) != nil || p.Data["receiver_uid"] != "peer" || p.Data["moment_uid"] != "original" || p.Data["msg"] != "nice" {
				t.Error("wrong private reply")
			}
			data = `{"result":{"data":{"msg_id":"reply"}}}`
		case strings.HasPrefix(r.URL.Path, "/v0/b/locket-img/"):
			resp.Header.Set("X-Goog-Upload-URL", "https://firebasestorage.googleapis.com/upload")
		case r.URL.Path == "/upload":
			b, _ := io.ReadAll(r.Body)
			if http.DetectContentType(b) != "image/webp" {
				t.Error("wrong upload type")
			}
			data = `{"downloadTokens":"fixture"}`
		case r.URL.Path == "/postMomentV2":
			var p struct{ Data map[string]any }
			if json.NewDecoder(r.Body).Decode(&p) != nil || p.Data["sent_to_all"] != true || len(p.Data["overlays"].([]any)) != 0 {
				t.Error("filename leaked into caption or wrong audience")
			}
			data = `{"result":{"data":{"canonical_uid":"newPost"}}}`
		default:
			t.Fatal("unexpected request")
		}
		resp.Body = io.NopCloser(strings.NewReader(data))
		return resp, nil
	})
	conn := &LocketConnector{br: &bridgev2.Bridge{Bot: fakeUpload{}}}
	login := &bridgev2.UserLogin{UserLogin: &database.UserLogin{ID: "me"}}
	lc := newClient(conn, login, locket.Session{IDToken: "test", UID: "me", ExpiresAt: time.Now().Add(time.Hour)})
	portal := &bridgev2.Portal{Portal: &database.Portal{PortalKey: lc.key(FeedPortalID), MXID: "!feed:test"}}
	for range 2 {
		info, err := lc.GetUserInfo(ctx, &bridgev2.Ghost{Ghost: &database.Ghost{ID: "peer"}})
		if err != nil || info.Avatar == nil || info.Avatar.MXC != "mxc://test/file" || *info.Name != "Sam" {
			t.Fatal("profile upload", err)
		}
	}
	if profiles != 1 {
		t.Fatal("profile not cached")
	}
	converted, err := lc.convertMoment(ctx, portal, fakeUpload{}, locket.Moment{Caption: "a caption", ID: "original", AuthorUID: "peer", ThumbnailURL: imageLink})
	if err != nil {
		t.Fatal(err)
	}
	part := converted.Parts[0]
	if part.Content.MsgType != event.MsgImage || part.Content.Body != "a caption" || part.Content.URL != "mxc://test/file" || part.Content.FileName != "moment.webp" {
		t.Fatal("incorrect Matrix content")
	}
	msg := &bridgev2.MatrixMessage{ReplyTo: &database.Message{Room: portal.PortalKey, ID: "original", Metadata: part.DBMetadata}}
	msg.Portal = portal
	msg.Content = &event.MessageEventContent{MsgType: event.MsgText, Body: "nice"}
	sent, err := lc.HandleMatrixMessage(ctx, msg)
	if err != nil || sent.DB.ID != "reply" {
		t.Fatal("moment reply", err)
	}
	msg.ReplyTo = nil
	msg.Content = &event.MessageEventContent{MsgType: event.MsgImage, Body: "photo.png", FileName: "photo.png", URL: "mxc://test/image"}
	sent, err = lc.HandleMatrixMessage(ctx, msg)
	if err != nil || sent.DB.ID != "newPost" || sent.DB.Metadata.(*MessageMetadata).AuthorUID != "me" {
		t.Fatal("outbound post", err)
	}
}
