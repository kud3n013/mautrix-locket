package locket

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"net/url"
	"slices"
	"strconv"
	"time"
)

// HistoryPosition orders items from the chat and moment histories on one timeline.
type HistoryPosition struct {
	Time time.Time
	ID   string
}

// Compare sorts oldest first. IDs separate items with equal timestamps.
func (p HistoryPosition) Compare(o HistoryPosition) int {
	return cmp.Or(p.Time.Compare(o.Time), cmp.Compare(p.ID, o.ID))
}

// historyCursor resumes a newest-first history at a page, skipping everything
// that isn't older than the given position. The position alone would be enough,
// but the page avoids rereading the whole history.
type historyCursor struct {
	Page   string `json:"p,omitempty"`
	Before int64  `json:"t,omitempty"` // unix nanoseconds
	ID     string `json:"i,omitempty"`
}

func (c historyCursor) position() HistoryPosition {
	return HistoryPosition{time.Unix(0, c.Before), c.ID}
}

func (c historyCursor) before(p HistoryPosition) historyCursor {
	c.Before, c.ID = p.Time.UnixNano(), p.ID
	return c
}

func (c historyCursor) String() string {
	b, _ := json.Marshal(c)
	return string(b)
}

func parseHistoryCursor(raw string) (c historyCursor, err error) {
	if raw != "" && json.Unmarshal([]byte(raw), &c) != nil {
		err = errors.New("invalid history cursor")
	}
	return
}

// CursorBefore changes a history cursor to continue with items older than p.
// An empty cursor starts at the newest item.
func CursorBefore(cursor string, p HistoryPosition) string {
	c, _ := parseHistoryCursor(cursor)
	return c.before(p).String()
}

// CursorPosition returns how far back a history has been read completely.
func CursorPosition(cursor string) HistoryPosition {
	c, _ := parseHistoryCursor(cursor)
	return c.position()
}

// Locket may return a single moment per page, or mostly other friends' moments.
const maxHistoryPages = 40

type historyPage[T any] struct {
	items  []T
	oldest HistoryPosition // of everything on the page, including skipped items
	next   string
}

// readHistory returns up to limit items, newest first, that are older than the
// cursor and not older than since. It can return fewer even if there are more.
func readHistory[T any](cursor string, limit int, since time.Time, key func(T) HistoryPosition, fetch func(page string) (historyPage[T], error)) (out []T, next string, more bool, err error) {
	cur, err := parseHistoryCursor(cursor)
	if err != nil {
		return nil, "", false, err
	}
	for range maxHistoryPages {
		page, err := fetch(cur.Page)
		if err != nil {
			return nil, "", false, err
		}
		slices.SortFunc(page.items, func(a, b T) int { return key(b).Compare(key(a)) })
		for _, item := range page.items {
			pos := key(item)
			if cur.Before != 0 && pos.Compare(cur.position()) >= 0 {
				continue
			}
			if pos.Time.Before(since) {
				return out, "", false, nil
			}
			if len(out) == limit {
				return out, cur.String(), true, nil
			}
			out = append(out, item)
			cur = cur.before(pos)
		}
		scanned := !page.oldest.Time.IsZero()
		if page.next == "" || scanned && page.oldest.Time.Before(since) {
			return out, "", false, nil
		}
		cur.Page = page.next
		if scanned && (cur.Before == 0 || page.oldest.Compare(cur.position()) < 0) {
			cur = cur.before(page.oldest)
		}
		if len(out) == limit {
			break
		}
	}
	return out, cur.String(), true, nil
}

// ChatSummary describes a DM conversation in the account's inbox.
type ChatSummary struct {
	PeerUID string
	// LastMessageTime is zero if the inbox doesn't say.
	LastMessageTime time.Time
	// Both are false if the inbox doesn't say.
	Read, Unread bool
}

// ListChats returns the DM conversations that have messages, most recent first.
func (c *Client) ListChats(ctx context.Context) ([]ChatSummary, error) {
	s, err := c.valid(ctx, "")
	if err != nil {
		return nil, err
	}
	convs, err := c.listConversations(ctx, s.UID)
	if err != nil {
		return nil, err
	}
	var chats []ChatSummary
	for _, conv := range convs {
		f := conv.fields
		chat := ChatSummary{PeerUID: conv.peer, LastMessageTime: f["latest_message"].Map.Fields["created_at"].Time}
		if chat.LastMessageTime.IsZero() {
			p, err := c.list(ctx, "conversations/"+conv.id+"/messages", url.Values{"pageSize": {"1"}})
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			if err == nil && len(p.Documents) == 0 {
				continue
			}
		}
		unread, err := strconv.Atoi(f["unread_count"].Integer)
		isRead := f["is_read"].Bool
		chat.Unread = unread > 0 || isRead != nil && !*isRead
		chat.Read = !chat.Unread && (isRead != nil || err == nil)
		chats = append(chats, chat)
	}
	slices.SortStableFunc(chats, func(a, b ChatSummary) int { return b.LastMessageTime.Compare(a.LastMessageTime) })
	return chats, nil
}

// GetChatHistory returns DMs with a friend, newest first. The cursor is empty
// at first, then the returned one. A non-zero since stops at that time.
func (c *Client) GetChatHistory(ctx context.Context, peerUID, cursor string, limit int, since time.Time) (msgs []ChatMessage, nextCursor string, hasMore bool, err error) {
	conv, err := c.conversationWith(ctx, peerUID)
	if errors.Is(err, errNoConversation) {
		return nil, "", false, nil
	} else if err != nil {
		return nil, "", false, err
	}
	s, err := c.valid(ctx, "")
	if err != nil {
		return nil, "", false, err
	}
	path := "conversations/" + conv + "/messages"
	key := func(m ChatMessage) HistoryPosition { return HistoryPosition{m.Timestamp, m.ID} }
	return readHistory(cursor, limit, since, key, func(token string) (out historyPage[ChatMessage], err error) {
		q := url.Values{"pageSize": {"100"}, "orderBy": {"created_at desc"}}
		if token != "" {
			q.Set("pageToken", token)
		}
		p, err := c.list(ctx, path, q)
		if err != nil {
			return out, err
		}
		for _, d := range p.Documents {
			if m, ok := d.chatMessage(path, s.UID, peerUID); ok {
				out.items = append(out.items, m)
			}
			if ts := d.Fields["created_at"].Time; !ts.IsZero() {
				out.oldest = HistoryPosition{ts, d.id(path)}
			}
		}
		out.next = p.NextPageToken
		return out, nil
	})
}

// GetMomentHistory returns moments that authorUID posted, newest first, plus the
// account's own moments that went only to authorUID. The cursor and since work
// as in GetChatHistory.
//
// Locket has no documented history call. This pages getLatestMomentV2 like
// locketlam's get_shared_moments_by_user: without last_fetch, and with the last
// moment's ID as the next sync_token. If Locket answers with anything but older
// moments, the history ends there.
func (c *Client) GetMomentHistory(ctx context.Context, authorUID, cursor string, limit int, since time.Time) (moments []Moment, nextCursor string, hasMore bool, err error) {
	if !ValidID(authorUID) {
		return nil, "", false, errors.New("invalid Locket UID")
	}
	s, err := c.valid(ctx, "")
	if err != nil {
		return nil, "", false, err
	}
	excluded := []string{}
	// Only narrows the pages. The author is checked below in any case.
	if friends, err := c.friendUIDs(ctx, s.UID); err == nil {
		for _, uid := range friends {
			if uid != authorUID {
				excluded = append(excluded, uid)
			}
		}
	} else if ctx.Err() != nil {
		return nil, "", false, ctx.Err()
	}
	position := func(m Moment) HistoryPosition { return HistoryPosition{m.CreatedAt, m.ID} }
	var previous HistoryPosition
	return readHistory(cursor, limit, since, position, func(token string) (out historyPage[Moment], err error) {
		p := object{"should_count_missed_moments": true, "excluded_users": excluded}
		if token != "" {
			p["sync_token"] = token
		}
		r, err := c.call(ctx, "getLatestMomentV2", p)
		if err != nil || r.Status == 304 {
			return out, err
		}
		page, err := parseMoments(r)
		if err != nil {
			if token != "" {
				return out, nil // An empty object instead of a list, for example.
			}
			return out, err
		}
		for _, m := range page {
			if m.CreatedAt.IsZero() {
				continue
			}
			if pos := position(m); out.oldest.Time.IsZero() || pos.Compare(out.oldest) < 0 {
				out.oldest = pos
			}
			if m.AuthorUID == authorUID || m.AuthorUID == s.UID && len(m.Recipients) == 1 && m.Recipients[0] == authorUID {
				out.items = append(out.items, m)
			}
		}
		progress := !out.oldest.Time.IsZero() && (previous.Time.IsZero() || out.oldest.Compare(previous) < 0)
		previous = out.oldest
		if progress && page[len(page)-1].ID != token {
			out.next = page[len(page)-1].ID
		}
		return out, nil
	})
}
