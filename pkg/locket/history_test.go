package locket

import (
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

var historyStart = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

const conversationDocs = `{"documents":[
	{"name":"x/documents/users/me/conversations/a","fields":{"members":{"arrayValue":{"values":[{"stringValue":"me"},{"stringValue":"ann"}]}},"is_read":{"booleanValue":false},"unread_count":{"integerValue":"2"},"latest_message":{"mapValue":{"fields":{"created_at":{"timestampValue":"2026-01-01T00:00:00Z"}}}}}},
	{"name":"x/documents/users/me/conversations/b","fields":{"members":{"arrayValue":{"values":[{"stringValue":"bob"},{"stringValue":"me"}]}},"is_read":{"booleanValue":true},"latest_message":{"mapValue":{"fields":{"created_at":{"timestampValue":"2026-01-02T00:00:00Z"}}}}}},
	{"name":"x/documents/users/me/conversations/c","fields":{"members":{"arrayValue":{"values":[{"stringValue":"me"},{"stringValue":"empty"}]}}}},
	{"name":"x/documents/users/me/conversations/d","fields":{"members":{"arrayValue":{"values":[{"stringValue":"me"},{"stringValue":"dan"}]}}}}]}`

func TestListChats(t *testing.T) {
	c := testClient(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/conversations"):
			fmt.Fprint(w, conversationDocs)
		case strings.HasSuffix(r.URL.Path, "/conversations/c/messages"):
			fmt.Fprint(w, `{}`)
		case strings.HasSuffix(r.URL.Path, "/conversations/d/messages"):
			fmt.Fprint(w, `{"documents":[{"name":"x"}]}`)
		default:
			t.Error("unexpected request", r.URL.Path)
		}
	})
	got, err := c.ListChats(t.Context())
	want := []ChatSummary{{"bob", historyStart.AddDate(0, 0, 1), true, false}, {"ann", historyStart, false, true}, {PeerUID: "dan"}}
	if err != nil || !slices.Equal(got, want) {
		t.Fatalf("got %+v, %v", got, err)
	}
}

func TestChatHistoryPages(t *testing.T) {
	// 250 messages, where neighbors share a timestamp, in pages of 100.
	c := testClient(t, func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/users/me/conversations") {
			fmt.Fprint(w, conversationDocs)
			return
		}
		q := r.URL.Query()
		if !strings.HasSuffix(r.URL.Path, "/conversations/a/messages") || q.Get("orderBy") != "created_at desc" {
			t.Error("wrong request", r.URL)
		}
		first, _ := strconv.Atoi(q.Get("pageToken"))
		var docs []string
		for i := first; i < min(first+100, 250); i++ {
			docs = append(docs, fmt.Sprintf(`{"name":"x/documents/conversations/a/messages/m%03d","fields":{"sender":{"stringValue":"ann"},"body":{"stringValue":"hi"},"created_at":{"timestampValue":%q},
				"reactions":{"arrayValue":{"values":[{"mapValue":{"fields":{"sender":{"stringValue":"me"},"emoji":{"stringValue":"🔥🥰"}}}},{"mapValue":{"fields":{"sender":{"stringValue":"stranger"},"emoji":{"stringValue":"🔥"}}}}]}}}}`,
				249-i, historyStart.Add(time.Duration((249-i)/2)*time.Second).Format(time.RFC3339)))
		}
		next := ""
		if first+100 < 250 {
			next = strconv.Itoa(first + 100)
		}
		fmt.Fprintf(w, `{"documents":[%s],"nextPageToken":%q}`, strings.Join(docs, ","), next)
	})
	read := func(since time.Time) (ids []string) {
		t.Helper()
		cursor := ""
		for range 20 {
			msgs, next, more, err := c.GetChatHistory(t.Context(), "ann", cursor, 30, since)
			if err != nil || len(msgs) > 30 {
				t.Fatal(len(msgs), err)
			}
			for _, m := range msgs {
				ids = append(ids, m.ID)
				if len(m.Reactions) != 2 || m.Reactions[1].Emoji != "🥰" || m.Reactions[1].UserUID != "me" || m.ReceiverUID != "me" {
					t.Fatalf("wrong message %+v", m)
				}
			}
			if !more {
				return
			}
			cursor = next
		}
		t.Fatal("history doesn't end")
		return
	}
	check := func(ids []string, count int) {
		t.Helper()
		if len(ids) != count {
			t.Fatalf("read %d messages, want %d", len(ids), count)
		}
		for i, id := range ids {
			if id != fmt.Sprintf("m%03d", 249-i) {
				t.Fatalf("message %d is %s", i, id)
			}
		}
	}
	check(read(time.Time{}), 250)
	check(read(historyStart.Add(60*time.Second)), 130)

	// A cursor can move to any position.
	msgs, _, _, err := c.GetChatHistory(t.Context(), "ann", CursorBefore("", HistoryPosition{historyStart.Add(10 * time.Second), "m021"}), 1, time.Time{})
	if err != nil || len(msgs) != 1 || msgs[0].ID != "m020" {
		t.Fatal(msgs, err)
	}
	if msgs, _, more, err := c.GetChatHistory(t.Context(), "stranger", "", 30, time.Time{}); err != nil || more || msgs != nil {
		t.Fatal("history without a conversation", err)
	}
}

func TestMomentHistoryPages(t *testing.T) {
	type post struct{ id, author, to string }
	var posts []post // oldest first
	for i := range 30 {
		p := post{id: fmt.Sprintf("p%02d", i), author: "ann"}
		switch i % 3 {
		case 1:
			p.author = "bob"
		case 2:
			p.author, p.to = "me", "ann"
		}
		posts = append(posts, p)
	}
	mode := "older"
	requests := 0
	c := testClient(t, func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/friends") {
			fmt.Fprint(w, `{"documents":[{"name":"x/documents/users/me/friends/ann"},{"name":"x/documents/users/me/friends/bob"}]}`)
			return
		}
		requests++
		var v struct{ Data map[string]any }
		_ = json.NewDecoder(r.Body).Decode(&v)
		if _, ok := v.Data["last_fetch"]; ok || fmt.Sprint(v.Data["excluded_users"]) != "[bob]" {
			t.Error("wrong request", v.Data)
		}
		i := len(posts) - 1
		if token, ok := v.Data["sync_token"]; ok {
			i = slices.IndexFunc(posts, func(p post) bool { return p.id == token })
			switch mode {
			case "older":
				i--
			case "newer":
				i++
			case "empty object":
				fmt.Fprint(w, `{"result":{"status":200,"data":{}}}`)
				return
			}
		}
		if i < 0 || i >= len(posts) {
			fmt.Fprint(w, `{"result":{"status":304}}`)
			return
		}
		fmt.Fprintf(w, `{"result":{"data":[{"canonical_uid":%q,"user":%q,"recipients":[%q],"date":{"_seconds":%d}}]}}`, posts[i].id, posts[i].author, posts[i].to, historyStart.Unix()+int64(i))
	})
	read := func() (ids []string) {
		t.Helper()
		cursor := ""
		for range 20 {
			moments, next, more, err := c.GetMomentHistory(t.Context(), "ann", cursor, 3, time.Time{})
			if err != nil {
				t.Fatal(err)
			}
			for _, m := range moments {
				ids = append(ids, m.ID)
			}
			if !more {
				return
			}
			cursor = next
		}
		t.Fatal("history doesn't end")
		return
	}
	// One moment per page, with another friend's moments in between.
	if ids := read(); len(ids) != 20 || ids[0] != "p29" || ids[1] != "p27" || ids[19] != "p00" {
		t.Fatal("wrong moments", ids)
	}
	// Any other meaning of sync_token ends the history.
	for _, mode = range []string{"same", "newer", "empty object"} {
		requests = 0
		if ids := read(); !slices.Equal(ids, []string{"p29"}) || requests > 2 {
			t.Fatal(mode, ids, requests)
		}
	}
}
