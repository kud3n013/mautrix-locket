package locket

import (
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestGetFriends(t *testing.T) {
	var lists, fetches atomic.Int32
	var broken atomic.Value
	broken.Store("bob")
	c := testClient(t, func(w http.ResponseWriter, r *http.Request) {
		const path = "/v1/projects/locket-4252a/databases/(default)/documents/users/me/friends"
		switch r.URL.Path {
		case path:
			lists.Add(1)
			if r.URL.Query().Get("pageToken") == "" {
				fmt.Fprint(w, `{"documents":[{"name":"x/documents/users/me/friends/alice"},{"name":"x/documents/users/me/friends/bob"}],"nextPageToken":"two"}`)
			} else {
				fmt.Fprint(w, `{"documents":[{"name":"x/documents/users/me/friends/carol"}]}`)
			}
		case "/fetchUserV2":
			fetches.Add(1)
			var v struct{ Data map[string]any }
			_ = json.NewDecoder(r.Body).Decode(&v)
			if b := broken.Load(); b == "all" || v.Data["user_uid"] == b {
				w.WriteHeader(500)
				return
			}
			fmt.Fprintf(w, `{"result":{"data":{"uid":%q}}}`, v.Data["user_uid"])
		default:
			t.Error("unexpected endpoint", r.URL.Path)
		}
	})
	get := func(want ...string) {
		t.Helper()
		friends, err := c.GetFriends(t.Context())
		if err != nil || len(friends) != len(want) {
			t.Fatal("friends", friends, err)
		}
		for i, uid := range want {
			if friends[i].UID != uid {
				t.Fatal("wrong order", friends)
			}
		}
	}
	// A missing profile shortens the cache instead of failing the list.
	get("alice", "carol")
	if left := time.Until(c.friendsExpire); left > friendsRetryTTL {
		t.Fatal("partial list cached for", left)
	}
	c.friendsExpire = time.Time{}
	broken.Store("")
	lists.Store(0)
	fetches.Store(0)
	var wg sync.WaitGroup
	for range 5 {
		wg.Go(func() { _, _ = c.GetFriends(t.Context()) })
	}
	wg.Wait()
	get("alice", "bob", "carol")
	if lists.Load() != 2 || fetches.Load() != 3 {
		t.Fatalf("not cached: %d lists, %d fetches", lists.Load(), fetches.Load())
	}
	c.friendsExpire = time.Time{}
	broken.Store("all")
	if _, err := c.GetFriends(t.Context()); err == nil {
		t.Fatal("total failure looked like an empty list")
	}
}
