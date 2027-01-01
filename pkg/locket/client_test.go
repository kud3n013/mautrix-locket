package locket

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
)

// Reference-shaped fixtures only. No account data or captured credentials.
type redirectToTest struct{ server *url.URL }

func (rt redirectToTest) RoundTrip(req *http.Request) (*http.Response, error) {
	r := req.Clone(req.Context())
	r.URL.Scheme = rt.server.Scheme
	r.URL.Host = rt.server.Host
	return http.DefaultTransport.RoundTrip(r)
}

func testClient(t *testing.T, handler http.HandlerFunc) *Client {
	t.Helper()
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)
	dest, _ := url.Parse(srv.URL)
	c := NewClient(Session{UID: "me", IDToken: "current", RefreshToken: "old", ExpiresAt: time.Now().Add(time.Hour)})
	c.key, c.appCheck = "fixture", ""
	c.httpClient.Transport = redirectToTest{dest}
	return c
}

func TestLoginRefreshRetry(t *testing.T) {
	var refreshes atomic.Int32
	c := testClient(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/accounts:signInWithPassword":
			if r.URL.Query().Get("key") != "fixture" || r.Header.Get("X-Ios-Bundle-Identifier") != bundle {
				t.Error("wrong login headers")
			}
			fmt.Fprint(w, `{"localId":"me","idToken":"first","refreshToken":"one+two","expiresIn":"3600"}`)
		case "/v1/token":
			refreshes.Add(1)
			if r.FormValue("grant_type") != "refresh_token" || r.FormValue("refresh_token") != "one+two" {
				t.Error("bad refresh form")
			}
			fmt.Fprint(w, `{"user_id":"me","id_token":"second","refresh_token":"rotated","expires_in":"3600"}`)
		case "/fetchUserV2":
			if r.Header.Get("Authorization") != "Bearer second" {
				w.WriteHeader(401)
				return
			}
			fmt.Fprint(w, `{"result":{"data":{"uid":"peer","first_name":"Example"}}}`)
		default:
			t.Error("unexpected endpoint")
		}
	})
	s, err := c.LoginWithEmail(t.Context(), "user@example.test", "example")
	if err != nil || s.UID != "me" || time.Until(s.ExpiresAt) < 59*time.Minute {
		t.Fatal("login failed", err)
	}
	var saves atomic.Int32
	c.OnRefresh = func(_ context.Context, s Session) error {
		if s.RefreshToken != "rotated" {
			t.Error("wrong rotation")
		}
		saves.Add(1)
		return nil
	}
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			p, err := c.GetProfile(t.Context(), "peer")
			if err != nil || p.FirstName != "Example" {
				t.Error("profile failed", err)
			}
		})
	}
	wg.Wait()
	if refreshes.Load() != 1 || saves.Load() != 1 {
		t.Fatal("refresh was not serialized")
	}
}

func TestEarlyRefreshAndFeed(t *testing.T) {
	c := testClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/token" {
			fmt.Fprint(w, `{"user_id":"me","id_token":"new","refresh_token":"old","expires_in":"3600"}`)
			return
		}
		var v struct {
			Data struct {
				Sync string            `json:"sync_token"`
				Last map[string]string `json:"last_fetch"`
			}
		}
		if r.Header.Get("Authorization") != "Bearer new" || json.NewDecoder(r.Body).Decode(&v) != nil || v.Data.Sync != "oldID" || v.Data.Last["value"] != "1234" || v.Data.Last["@type"] != int64Value(0)["@type"] {
			t.Error("bad feed request")
		}
		fmt.Fprint(w, `{"result":{"status":200,"data":[{"canonical_uid":"newID","user":"author","date":{"_seconds":1234},"overlays":[{"overlay_type":"caption","alt_text":"hi"}]},{"canonical_uid":"missingSender"},{"canonical_uid":"oldID","user":"author","date":{"_seconds":1233}}]}}`)
	})
	c.session.ExpiresAt = time.Now().Add(time.Minute)
	b, err := c.GetLatestMoments(t.Context(), "oldID", 1234)
	if err != nil || len(b.Moments) != 2 || b.SyncToken != "newID" || b.Moments[1].Caption != "hi" || b.Moments[1].CreatedAt.Unix() != 1234 {
		t.Fatal("bad batch", err)
	}
}

func TestUploadPostReplyReactionDelete(t *testing.T) {
	for _, mime := range []string{"image/webp", "video/mp4"} {
		t.Run(mime, func(t *testing.T) {
			folder := "thumbnails"
			if mime == "video/mp4" {
				folder = "videos"
			}
			c := testClient(t, func(w http.ResponseWriter, r *http.Request) {
				if r.Method == "PUT" {
					b, _ := io.ReadAll(r.Body)
					if r.URL.Path != "/upload" || r.Header.Get("Authorization") != "" || r.Header.Get("X-Goog-Upload-Command") != "upload, finalize" || string(b) != "media" {
						t.Error("bad finalize")
					}
					fmt.Fprint(w, `{"downloadTokens":"first,second"}`)
					return
				}
				if strings.HasPrefix(r.URL.Path, "/v0/") {
					if !strings.Contains(r.URL.Query().Get("name"), "users/me/moments/"+folder+"/") || r.Header.Get("Authorization") != "Firebase current" || r.Header.Get("X-Goog-Upload-Content-Type") != mime {
						t.Error("bad upload start")
					}
					w.Header().Set("X-Goog-Upload-URL", "https://"+storageHost+"/upload")
					return
				}
				var v struct{ Data object }
				if json.NewDecoder(r.Body).Decode(&v) != nil || v.Data["analytics"] == nil || r.Header.Get("X-Firebase-AppCheck") != "" {
					t.Error("invalid callable")
				}
				d := v.Data
				switch r.URL.Path {
				case "/postMomentV2":
					if d["sent_to_all"] != false || d["overlays"].([]any)[0].(map[string]any)["alt_text"] != "sample" {
						t.Error("incorrect audience or caption")
					}
					fmt.Fprint(w, `{"result":{"data":{"canonical_uid":"moment"}}}`)
					return
				case "/sendChatMessageV2":
					if d["receiver_uid"] != "peer" || d["msg"] != "hi" || !regexp.MustCompile(`^[A-F0-9]{8}-[A-F0-9]{4}-4[A-F0-9]{3}-[89AB][A-F0-9]{3}-[A-F0-9]{12}$`).MatchString(d["client_token"].(string)) {
						t.Error("bad DM")
					}
				case "/reactToMoment":
					if d["reaction"] != "🔥" {
						t.Error("wrong reaction")
					}
				case "/deleteMomentV2":
					if d["canonical_uid"] != "moment" {
						t.Error("bad delete")
					}
				default:
					t.Error("unexpected endpoint")
				}
				if d["moment_uid"] != "moment" {
					t.Error("wrong target")
				}
				fmt.Fprint(w, `{"result":{"status":200,"data":{"msg_id":"sent"}}}`)
			})
			ctx := t.Context()
			link, err := c.UploadMedia(ctx, []byte("media"), mime)
			if err != nil || !strings.HasSuffix(link, "token=first") {
				t.Fatal("upload", err)
			}
			if mime == "video/mp4" {
				return
			}
			id, err := c.PostMoment(ctx, PostMomentRequest{ThumbnailURL: link, Recipients: []string{"peer"}, Caption: "sample"})
			if err != nil || id != "moment" {
				t.Fatal("post", err)
			}
			sent, err := c.SendChatMessage(ctx, "peer", "hi", id)
			if err != nil || sent != "sent" {
				t.Fatal("send", err)
			}
			if err = c.ReactToMoment(ctx, id, "🔥"); err != nil {
				t.Fatal(err)
			}
			if err = c.DeleteMoment(ctx, id); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestRejectionIsRedacted(t *testing.T) {
	c := testClient(t, func(w http.ResponseWriter, r *http.Request) { http.Error(w, "App Check invalid secret", 403) })
	_, err := c.SendChatMessage(t.Context(), "peer", "hi", "")
	var he *HTTPError
	if !errors.As(err, &he) || he.Status != 403 || he.Body != "App Check invalid secret\n" || !strings.Contains(err.Error(), "App Check") || strings.Contains(err.Error(), "secret") {
		t.Fatal("rejection handling")
	}
	for _, bad := range []string{"http://" + storageHost, "https://" + storageHost + "@localhost", "https://" + storageHost + ":8999", "https://localhost"} {
		if trustedStorage(bad) {
			t.Error("unexpectedly trusted storage URL")
		}
	}
}

func TestWatchChat(t *testing.T) {
	var reads atomic.Int32
	c := testClient(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/users/me/conversations"):
			fmt.Fprint(w, `{"documents":[{"name":"projects/x/databases/(default)/documents/users/me/conversations/abc","fields":{"members":{"arrayValue":{"values":[{"stringValue":"me"},{"stringValue":"peer"}]}}}}]}`)
		case r.URL.Path == "/wss_v2/chat":
			if r.URL.Query().Get("otherUserId") != "peer" || r.URL.Query().Get("userId") != "me" || r.Header.Get("Authorization") != "Bearer current" {
				t.Error("wrong socket peer")
			}
			ws, err := websocket.Accept(w, r, nil)
			if err != nil {
				t.Error(err)
				return
			}
			defer ws.CloseNow()
			_ = ws.Write(r.Context(), websocket.MessageText, []byte("notification"))
			_, _, _ = ws.Read(r.Context())
		case strings.HasSuffix(r.URL.Path, "/conversations/abc/messages"):
			if reads.Add(1) == 1 {
				fmt.Fprint(w, "{}")
				return
			}
			fmt.Fprintf(w, `{"documents":[{"name":"projects/x/databases/(default)/documents/conversations/abc/messages/dm","fields":{"sender":{"stringValue":"peer"},"body":{"stringValue":"hi"},"created_at":{"timestampValue":%q},"reply_moment":{"stringValue":"m"}}}]}`, time.Now().UTC().Format(time.RFC3339Nano))
		default:
			t.Error("unexpected endpoint")
		}
	})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var got ChatMessage
	err := c.WatchChat(ctx, time.Now(), func(m ChatMessage) { got = m; cancel() }, func(err error) { t.Error(err); cancel() })
	if !errors.Is(err, context.Canceled) || got.ID != "dm" || got.SenderUID != "peer" || got.ReceiverUID != "me" || got.MomentUID != "m" {
		t.Fatal("chat delivery failed", err)
	}
}

func TestNotModifiedPreservesBoundary(t *testing.T) {
	for _, status := range []int{200, 304} {
		c := testClient(t, func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(status)
			if status == 200 {
				fmt.Fprint(w, `{"result":{"status":304}}`)
			}
		})
		b, err := c.GetLatestMoments(t.Context(), "keep", 42)
		if err != nil || b.SyncToken != "keep" || b.LastFetch <= 42 || len(b.Moments) != 0 {
			t.Fatal("empty poll", err)
		}
	}
}

func TestReactions(t *testing.T) {
	var calls []string
	lookups := 0
	c := testClient(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/documents/moments/post/reactions"):
			doc := `{"name":"x","fields":{"user":{"stringValue":%q},"string":{"stringValue":%q},"created_at":{"timestampValue":"2027-01-01T00:00:00Z"}}}`
			if r.URL.Query().Get("pageToken") == "" {
				fmt.Fprintf(w, `{"nextPageToken":"more","documents":[`+doc+`,`+doc+`]}`, "alice", "❤️", "bob", "🔥")
			} else {
				fmt.Fprintf(w, `{"documents":[`+doc+`,`+doc+`]}`, "alice", "❤️❤️🫶🏽", "", "🔥")
			}
		case strings.HasSuffix(r.URL.Path, "/users/me/conversations"):
			lookups++
			fmt.Fprint(w, `{"documents":[{"name":"projects/x/databases/(default)/documents/users/me/conversations/abc","fields":{"members":{"arrayValue":{"values":[{"stringValue":"peer"},{"stringValue":"me"}]}}}}]}`)
		default:
			var v struct{ Data object }
			if json.NewDecoder(r.Body).Decode(&v) != nil {
				t.Error("bad body")
			}
			calls = append(calls, fmt.Sprint(r.URL.Path, v.Data["conversation_id"], v.Data["message_id"], v.Data["emoji"]))
			fmt.Fprint(w, `{"result":{"status":200}}`)
		}
	})
	ctx := t.Context()
	got, err := c.GetMomentReactions(ctx, "post")
	want := []MomentReaction{{"post", "alice", "❤️", 3}, {"post", "bob", "🔥", 1}, {"post", "alice", "🫶🏽", 1}}
	if err != nil || !slices.Equal(got, want) {
		t.Fatal("reactions", got, err)
	}
	names, err := c.MomentReactionFields(ctx, "post")
	if err != nil || !slices.Equal(names, []string{"created_at", "string", "user"}) {
		t.Fatal("fields", names, err)
	}
	if err = c.SendChatReaction(ctx, "peer", "dm", "🔥🥰"); err != nil {
		t.Fatal(err)
	}
	if err = c.RemoveChatReaction(ctx, "peer", "dm", "🔥"); err != nil {
		t.Fatal(err)
	}
	if err = c.SendChatReaction(ctx, "stranger", "dm", "🔥"); err == nil {
		t.Fatal("reacted without a conversation")
	}
	if !slices.Equal(calls, []string{"/sendChatMessageReactionabcdm🔥🥰", "/removeChatMessageReactionabcdm<nil>"}) || lookups != 2 {
		t.Fatal("wrong calls", calls, lookups)
	}
}

func TestFeedRecipients(t *testing.T) {
	c := testClient(t, func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"result":{"data":[
			{"canonical_uid":"one","user":"me","recipients":["peer"]},
			{"canonical_uid":"all","user":"me","recipients":["peer"],"sent_to_all":true},
			{"canonical_uid":"odd","user":"me","recipients":{"peer":true}}]}}`)
	})
	b, err := c.GetLatestMoments(t.Context(), "", 0)
	if err != nil || len(b.Moments) != 3 || len(b.Moments[0].Recipients) != 1 || b.Moments[1].Recipients != nil || b.Moments[2].Recipients != nil {
		t.Fatal("recipients", b, err)
	}
	names, err := c.FeedFields(t.Context())
	if err != nil || !slices.Equal(names, []string{"canonical_uid", "recipients", "sent_to_all", "user"}) {
		t.Fatal("fields", names, err)
	}
}

func TestMyProfile(t *testing.T) {
	const own = "https://" + storageHost + "/v0/b/locket-img/o/own?token=b"
	for _, tc := range []struct {
		lookup string
		want   UserProfile
	}{
		{`{"users":[{"localId":"me","email":"me@example.test","photoUrl":"` + own + `"}]}`, UserProfile{Email: "me@example.test", AvatarURL: own}},
		{`{"users":[{"localId":"me","photoUrl":"https://elsewhere.test/a"}]}`, UserProfile{AvatarURL: "old"}},
		{`{"users":[{"localId":"other","email":"x@example.test"}]}`, UserProfile{AvatarURL: "old", Partial: true}},
		{"", UserProfile{AvatarURL: "old", Partial: true}},
	} {
		c := testClient(t, func(w http.ResponseWriter, r *http.Request) {
			var v struct {
				IDToken string
				Data    map[string]any
			}
			_ = json.NewDecoder(r.Body).Decode(&v)
			switch r.URL.Path {
			case "/fetchUserV2":
				if v.Data["user_uid"] != "me" {
					t.Error("wrong user")
				}
				fmt.Fprint(w, `{"result":{"data":{"uid":"me","username":"mine","profile_picture_url":"old"}}}`)
			case "/v1/accounts:lookup":
				if v.IDToken != "current" || r.URL.Query().Get("key") != "fixture" || r.Header.Get("X-Ios-Bundle-Identifier") != bundle {
					t.Error("wrong lookup request")
				}
				if tc.lookup == "" {
					w.WriteHeader(500)
				}
				fmt.Fprint(w, tc.lookup)
			default:
				t.Error("unexpected endpoint")
			}
		})
		tc.want.UID, tc.want.Username = "me", "mine"
		p, err := c.GetMyProfile(t.Context())
		if err != nil || *p != tc.want {
			t.Errorf("got %+v, %v, want %+v", p, err, tc.want)
		}
	}
}

func TestDownloadBytes(t *testing.T) {
	size := maxAvatarBytes
	c := testClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "" {
			t.Error("leaked session token")
		}
		_, _ = w.Write(make([]byte, size))
	})
	if b, err := c.DownloadBytes(t.Context(), "https://"+storageHost+"/a"); err != nil || len(b) != size {
		t.Fatal("download", err)
	}
	size++
	if _, err := c.DownloadBytes(t.Context(), "https://"+storageHost+"/a"); err == nil {
		t.Fatal("accepted an oversized avatar")
	}
	if _, err := c.DownloadBytes(t.Context(), "https://localhost/a"); err == nil {
		t.Fatal("accepted another host")
	}
}
