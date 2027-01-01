package connector

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"go.mau.fi/mautrix-locket/pkg/locket"
	"go.mau.fi/util/dbutil"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/bridgeconfig"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

type countingBot struct {
	bridgev2.MatrixAPI
	uploads int
}

func (b *countingBot) UploadMedia(context.Context, id.RoomID, []byte, string, string) (id.ContentURIString, *event.EncryptedFileInfo, error) {
	b.uploads++
	return id.ContentURIString(fmt.Sprintf("mxc://test/%d", b.uploads)), nil, nil
}

func TestProfileSync(t *testing.T) {
	log := zerolog.New(zerolog.NewTestWriter(t))
	ctx := log.WithContext(t.Context())
	t.Setenv("LOCKET_FIREBASE_API_KEY", "fixture")
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}

	// Locket serves every picture at a fixed path. Only the token and bytes change.
	token, picture, lookupStatus, fetches := 1, "one", 200, 0
	previous := http.DefaultTransport
	t.Cleanup(func() { http.DefaultTransport = previous })
	http.DefaultTransport = fixtureTransport(func(r *http.Request) (*http.Response, error) {
		resp := &http.Response{StatusCode: 200, Header: make(http.Header)}
		link := fmt.Sprintf("https://firebasestorage.googleapis.com/avatar?token=%d", token)
		out := ""
		switch r.URL.Path {
		case "/fetchUserV2":
			fetches++
			var v struct{ Data map[string]any }
			_ = json.NewDecoder(r.Body).Decode(&v)
			if v.Data["user_uid"] == "me" {
				link = ""
			}
			out = fmt.Sprintf(`{"result":{"data":{"uid":%q,"first_name":"Sam","last_name":"Lee","username":"sam","profile_picture_url":%q}}}`, v.Data["user_uid"], link)
		case "/v1/accounts:lookup":
			resp.StatusCode = lookupStatus
			photo := link
			if picture == "" {
				photo = ""
			}
			out = fmt.Sprintf(`{"users":[{"localId":"me","email":"me@example.test","photoUrl":%q}]}`, photo)
		case "/avatar":
			out = "RIFFxxxxWEBPVP8 " + picture
			if picture == "broken" {
				out = "not an image"
			}
		default:
			return nil, fmt.Errorf("unexpected request %s", r.URL.Path)
		}
		resp.Body = io.NopCloser(strings.NewReader(out))
		return resp, nil
	})

	raw, err := dbutil.NewWithDialect(t.TempDir()+"/bridge.db", "sqlite3")
	check(err)
	raw.RawDB.SetMaxOpenConns(1)
	conn := &LocketConnector{}
	matrix := &fakeMatrix{rooms: map[id.RoomID]string{}}
	br := bridgev2.NewBridge("locket", raw, log, &bridgeconfig.BridgeConfig{SplitPortals: true, PortalEventBuffer: 64}, matrix, conn,
		func(*bridgev2.Bridge) bridgev2.CommandProcessor { return fakeCommands{} })
	bot := &countingBot{MatrixAPI: br.Bot}
	br.Bot = bot
	check(br.StartConnectors(ctx))
	user, err := br.GetUserByMXID(ctx, testUser)
	check(err)
	login, err := user.NewLogin(ctx, &database.UserLogin{ID: "me", RemoteName: "me", Metadata: &UserLoginMetadata{UID: "me", RefreshToken: "token"}}, &bridgev2.NewLoginParams{
		LoadUserLogin: func(_ context.Context, ul *bridgev2.UserLogin) error {
			ul.Client = newClient(conn, ul, locket.Session{UID: "me", IDToken: "test", RefreshToken: "token", ExpiresAt: time.Now().Add(time.Hour)})
			return nil
		},
	})
	check(err)
	lc := login.Client.(*LocketClient)
	broadcast, err := br.GetPortalByKey(ctx, lc.key(BroadcastPortalID))
	check(err)
	check(broadcast.CreateMatrixRoom(ctx, login, nil))
	sync := func(wantOK bool, wantAvatar id.ContentURIString, wantUploads int) {
		t.Helper()
		if lc.syncOwnerProfile(ctx) != wantOK {
			t.Fatal("unexpected sync result")
		}
		ghost, err := br.GetGhostByID(ctx, "me")
		check(err)
		if ghost.Name != "Sam Lee" || ghost.AvatarMXC != wantAvatar || bot.uploads != wantUploads {
			t.Fatalf("wrong ghost %q %q after %d uploads", ghost.Name, ghost.AvatarMXC, bot.uploads)
		}
		saved, err := br.DB.UserLogin.GetByID(ctx, "me")
		check(err)
		if p := saved.RemoteProfile; saved.RemoteName != "Sam Lee" || p.Name != "Sam Lee" || p.Username != "sam" || p.Email != "me@example.test" || p.Avatar != wantAvatar {
			t.Fatalf("wrong remote profile %q %+v", saved.RemoteName, p)
		}
	}

	sync(true, "mxc://test/1", 1)
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		row, err := br.DB.Portal.GetByKey(ctx, broadcast.PortalKey)
		check(err)
		if row.AvatarMXC == "mxc://test/1" && row.AvatarSet {
			break
		} else if time.Now().After(deadline) {
			t.Fatal("broadcast room has no avatar")
		}
	}
	token++ // same picture behind a new token
	sync(true, "mxc://test/1", 1)
	picture = "two"
	sync(true, "mxc://test/2", 2)
	picture = "broken"
	sync(false, "mxc://test/2", 2)
	lookupStatus = 500 // an unknown photo and email must not count as removed
	sync(false, "mxc://test/2", 2)
	lookupStatus, picture = 200, ""
	sync(true, "", 2)

	// A friend's changed picture is picked up after the cache expires.
	picture, fetches = "friend", 0
	ghost, err := br.GetGhostByID(ctx, "peer")
	check(err)
	update := func(want id.ContentURIString, wantFetches int) {
		t.Helper()
		ghost.UpdateInfoIfNecessary(ctx, login, bridgev2.RemoteEventMessage)
		if ghost.Name != "Sam Lee" || ghost.AvatarMXC != want || fetches != wantFetches {
			t.Fatalf("wrong friend %q %q after %d fetches", ghost.Name, ghost.AvatarMXC, fetches)
		}
	}
	update("mxc://test/3", 1)
	info, err := lc.GetUserInfo(ctx, ghost)
	check(err)
	if !slices.Equal(info.Identifiers, []string{"locket-username:sam", "locket:peer"}) {
		t.Fatal("wrong identifiers", info.Identifiers)
	}
	picture = "friend2"
	update("mxc://test/3", 1)
	lc.profiles["peer"] = cachedProfile{}
	update("mxc://test/4", 2)
}
