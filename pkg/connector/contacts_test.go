package connector

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"go.mau.fi/mautrix-locket/pkg/locket"
	"go.mau.fi/util/dbutil"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/bridgeconfig"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/provisionutil"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

type lockedBot struct {
	bridgev2.MatrixAPI
	mu      sync.Mutex
	uploads int
}

func (b *lockedBot) UploadMedia(context.Context, id.RoomID, []byte, string, string) (id.ContentURIString, *event.EncryptedFileInfo, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.uploads++
	return id.ContentURIString(fmt.Sprintf("mxc://test/%d", b.uploads)), nil, nil
}

func TestContacts(t *testing.T) {
	log := zerolog.New(zerolog.NewTestWriter(t))
	ctx := log.WithContext(t.Context())
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	const strangerUID = "abcdefghijklmnopqrstuvwxyz12"
	var mu sync.Mutex
	downloads, invites := 0, 0
	previous := http.DefaultTransport
	t.Cleanup(func() { http.DefaultTransport = previous })
	http.DefaultTransport = fixtureTransport(func(r *http.Request) (*http.Response, error) {
		mu.Lock()
		defer mu.Unlock()
		resp := &http.Response{StatusCode: 200, Header: make(http.Header)}
		user := func(uid string) string {
			return fmt.Sprintf(`{"uid":%q,"first_name":%q,"username":%q,"profile_picture_url":"https://firebasestorage.googleapis.com/avatar/%s?token=1"}`, uid, "Name "+uid, "user."+uid, uid)
		}
		out := ""
		switch path := r.URL.Path; {
		case strings.HasSuffix(path, "/users/me/friends"):
			out = `{"documents":[{"name":"x/documents/users/me/friends/alice"},{"name":"x/documents/users/me/friends/bob"}]}`
		case path == "/fetchUserV2":
			var v struct{ Data map[string]any }
			_ = json.NewDecoder(r.Body).Decode(&v)
			uid := v.Data["user_uid"].(string)
			if uid != "alice" && uid != "bob" && uid != strangerUID {
				resp.StatusCode = 404
			}
			out = `{"result":{"data":` + user(uid) + `}}`
		case path == "/stranger":
			invites++
			out = "https://locket.camera/invites/token"
		case path == "/fetchUserForInviteToken":
			out = `{"result":{"data":{"user":` + user(strangerUID) + `}}}`
		case strings.HasPrefix(path, "/avatar/"):
			downloads++
			out = "RIFFxxxxWEBPVP8 " + path
		default:
			resp.StatusCode = 404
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
	bot := &lockedBot{MatrixAPI: br.Bot}
	br.Bot = bot
	check(br.StartConnectors(ctx))
	user, err := br.GetUserByMXID(ctx, testUser)
	check(err)
	session := locket.Session{UID: "me", IDToken: "test", RefreshToken: "token", ExpiresAt: time.Now().Add(time.Hour)}
	login, err := user.NewLogin(ctx, &database.UserLogin{ID: "me", Metadata: &UserLoginMetadata{UID: "me", RefreshToken: "token"}}, &bridgev2.NewLoginParams{
		LoadUserLogin: func(_ context.Context, ul *bridgev2.UserLogin) error {
			ul.Client = newClient(conn, ul, session)
			return nil
		},
	})
	check(err)
	transfers := func(wantDown, wantUp int) {
		t.Helper()
		mu.Lock()
		defer mu.Unlock()
		if downloads != wantDown || bot.uploads != wantUp {
			t.Fatalf("%d downloads and %d uploads, want %d and %d", downloads, bot.uploads, wantDown, wantUp)
		}
	}

	// The contact list works before the startup sync, without touching avatars.
	list := func(wantAvatars bool) {
		t.Helper()
		contacts, err := provisionutil.GetContactList(ctx, login)
		check(err)
		if len(contacts.Contacts) != 2 {
			t.Fatal("wrong contacts", contacts.Contacts)
		}
		for i, uid := range []string{"alice", "bob"} {
			c := contacts.Contacts[i]
			if string(c.ID) != uid || c.Name != "Name "+uid || len(c.Identifiers) != 2 || (c.AvatarURL != "") != wantAvatars {
				t.Fatalf("wrong contact %+v", c)
			}
		}
	}
	list(false)
	transfers(0, 0)
	check(login.Client.(*LocketClient).syncFriendGhosts(ctx))
	transfers(2, 2)
	check(login.Client.(*LocketClient).syncFriendGhosts(ctx))
	list(true)
	transfers(2, 2)
	// After a restart, pictures are compared but not uploaded again.
	login.Client = newClient(conn, login, session)
	check(login.Client.(*LocketClient).syncFriendGhosts(ctx))
	transfers(4, 2)
	if len(matrix.rooms) != 0 {
		t.Fatal("created rooms")
	}

	for query, want := range map[string]string{
		"alice": "alice", " user.ALICE ": "alice", "@user.bob": "bob", "locket:bob": "bob", "uid:bob": "bob",
		"locket-username:user.alice": "alice", "@stranger": strangerUID, "stranger": strangerUID, strangerUID: strangerUID,
		"@alice": "", "nobody": "", "@": "", "": "", "locket:": "", "locket:me": "",
	} {
		got, err := provisionutil.ResolveIdentifier(ctx, login, query, false)
		if want == "" {
			if err == nil {
				t.Errorf("%q resolved to %s", query, got.ID)
			}
		} else if err != nil || string(got.ID) != want || got.Name != "Name "+want || got.AvatarURL == "" {
			t.Errorf("%q: got %+v, %v", query, got, err)
		}
	}
	if invites != 2 {
		t.Errorf("friends used the invite page, %d requests", invites)
	}
	if len(matrix.rooms) != 0 {
		t.Fatal("lookup created a room")
	}
	dm, err := provisionutil.ResolveIdentifier(ctx, login, "@user.alice", true)
	check(err)
	if !dm.JustCreated || dm.DMRoomID == "" {
		t.Fatal("no DM created")
	}
	contacts, err := provisionutil.GetContactList(ctx, login)
	check(err)
	if contacts.Contacts[0].DMRoomID != dm.DMRoomID || contacts.Contacts[1].DMRoomID != "" {
		t.Fatal("contact list doesn't show the existing DM")
	}
}
