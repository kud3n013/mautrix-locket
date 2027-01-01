package locket

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"
	"github.com/rivo/uniseg"
)

func (c *Client) SendChatMessage(ctx context.Context, receiver, body, moment string) (string, error) {
	if !ValidID(receiver) || body == "" && moment == "" {
		return "", errors.New("invalid message or recipient")
	}
	var ref any
	if moment != "" {
		ref = moment
		if body == "" {
			body = "\u200b"
		}
	}
	u := strings.ToUpper(randomHex())
	token := u[:8] + "-" + u[8:12] + "-" + u[12:16] + "-" + u[16:20] + "-" + u[20:]
	r, err := c.call(ctx, "sendChatMessageV2", object{"receiver_uid": receiver, "msg": body, "moment_uid": ref, "from_memory": false, "intensity": int64Value(0), "client_token": token})
	if err != nil {
		return "", err
	}
	var v struct {
		ID           string `json:"msg_id"`
		Conversation string `json:"conversation_uid"`
	}
	if json.Unmarshal(r.Data, &v) != nil {
		return "", errors.New("invalid chat response")
	}
	if v.ID != "" {
		return v.ID, nil
	}
	if v.Conversation == "" {
		return "", errors.New("missing conversation confirmation")
	}
	return token, nil
}

// conversationWith returns the conversation ID that reaction calls need.
func (c *Client) conversationWith(ctx context.Context, peer string) (string, error) {
	c.convMu.Lock()
	defer c.convMu.Unlock()
	if id := c.conversationOf[peer]; id != "" {
		return id, nil
	}
	s, err := c.valid(ctx, "")
	if err != nil {
		return "", err
	}
	peers, err := c.conversations(ctx, s.UID)
	if err != nil {
		return "", err
	}
	c.conversationOf = make(map[string]string, len(peers))
	for id, uid := range peers {
		c.conversationOf[uid] = id
	}
	if id := c.conversationOf[peer]; id != "" {
		return id, nil
	}
	return "", errNoConversation
}

var errNoConversation = errors.New("no Locket conversation with this friend")

// SendChatReaction sets the account's reaction on a friend's message. Locket
// keeps one reaction per person, which may hold several emojis ("🔥🥰").
func (c *Client) SendChatReaction(ctx context.Context, peerUID, messageID, emoji string) error {
	if !ValidID(peerUID) || !ValidID(messageID) || emoji == "" {
		return errors.New("invalid reaction")
	}
	conv, err := c.conversationWith(ctx, peerUID)
	if err != nil {
		return err
	}
	_, err = c.call(ctx, "sendChatMessageReaction", object{"conversation_id": conv, "message_id": messageID, "emoji": emoji})
	return err
}

// RemoveChatReaction clears the account's whole reaction. The endpoint takes no
// emoji, so to drop one of several, call SendChatReaction with the others.
func (c *Client) RemoveChatReaction(ctx context.Context, peerUID, messageID, _ string) error {
	if !ValidID(peerUID) || !ValidID(messageID) {
		return errors.New("invalid reaction")
	}
	conv, err := c.conversationWith(ctx, peerUID)
	if err != nil {
		return err
	}
	_, err = c.call(ctx, "removeChatMessageReaction", object{"conversation_id": conv, "message_id": messageID})
	return err
}

const firestore = "https://firestore.googleapis.com/v1/projects/locket-4252a/databases/(default)/documents/"

type field struct {
	String  string                            `json:"stringValue"`
	Integer string                            `json:"integerValue"`
	Bool    *bool                             `json:"booleanValue"`
	Time    time.Time                         `json:"timestampValue"`
	Array   struct{ Values []field }          `json:"arrayValue"`
	Map     struct{ Fields map[string]field } `json:"mapValue"`
}

type document struct {
	Name       string
	UpdateTime string
	Fields     map[string]field
}

type page struct {
	Documents     []document
	NextPageToken string
}

func (c *Client) list(ctx context.Context, path string, q url.Values) (page, error) {
	b, _, err := c.authorized(ctx, "GET", firestore+path+"?"+q.Encode(), "Bearer", make(http.Header), nil)
	if err != nil {
		return page{}, err
	}
	var p page
	if json.Unmarshal(b, &p) != nil {
		return page{}, errors.New("invalid Firestore response")
	}
	return p, nil
}

func (d document) id(path string) string {
	_, id, ok := strings.Cut(d.Name, "/documents/"+path+"/")
	if !ok || !ValidID(id) {
		return ""
	}
	return id
}

// chatMessage converts a message document. It returns false for documents that
// aren't text messages between the two users.
func (d document) chatMessage(path, self, peer string) (ChatMessage, bool) {
	f := d.Fields
	msg := ChatMessage{ID: d.id(path), SenderUID: f["sender"].String, Body: f["body"].String, Timestamp: f["created_at"].Time, MomentUID: f["reply_moment"].String, ClientToken: f["client_token"].String}
	switch msg.SenderUID {
	case self:
		msg.ReceiverUID = peer
	case peer:
		msg.ReceiverUID = self
	default:
		return msg, false
	}
	for _, r := range f["reactions"].Array.Values {
		uid, emoji := r.Map.Fields["sender"].String, r.Map.Fields["emoji"].String
		if uid != self && uid != peer {
			continue
		}
		// One reaction can hold several emojis, see SendChatReaction.
		for g := uniseg.NewGraphemes(emoji); g.Next(); {
			reaction := ChatReaction{UserUID: uid, Emoji: g.Str(), Timestamp: r.Map.Fields["created_at"].Time}
			if !slices.ContainsFunc(msg.Reactions, func(o ChatReaction) bool { return o.UserUID == uid && o.Emoji == reaction.Emoji }) {
				msg.Reactions = append(msg.Reactions, reaction)
			}
		}
	}
	return msg, !msg.Timestamp.IsZero() && msg.ID != "" && msg.Body != ""
}

type conversationDoc struct {
	id, peer string
	version  string // changes with every new message
	fields   map[string]field
}

// conversations maps conversation IDs to peer UIDs.
func (c *Client) conversations(ctx context.Context, self string) (map[string]string, error) {
	docs, err := c.listConversations(ctx, self)
	if err != nil {
		return nil, err
	}
	peers := make(map[string]string, len(docs))
	for _, d := range docs {
		peers[d.id] = d.peer
	}
	return peers, nil
}

func (c *Client) listConversations(ctx context.Context, self string) ([]conversationDoc, error) {
	path := "users/" + self + "/conversations"
	var out []conversationDoc
	q := url.Values{"pageSize": {"200"}}
	for {
		p, err := c.list(ctx, path, q)
		if err != nil {
			return nil, err
		}
		for _, d := range p.Documents {
			id := d.id(path)
			m := d.Fields["members"].Array.Values
			if id == "" || len(m) != 2 {
				continue
			}
			a, b := m[0].String, m[1].String
			if b == self {
				a, b = b, a
			}
			if a == self && b != self && ValidID(b) && b != "feed" {
				out = append(out, conversationDoc{id, b, d.UpdateTime + " " + d.Fields["latest_message"].Map.Fields["created_at"].Time.String(), d.Fields})
			}
		}
		if p.NextPageToken == "" {
			return out, nil
		}
		q.Set("pageToken", p.NextPageToken)
	}
}

type ChatHandler func(ChatMessage)
type conversation struct {
	self, peer, id string
	since          time.Time
	seen           map[string]bool
}

// catchUp reads new messages from Firestore. The WebSocket reference exposes
// opaque frames, so typing/status frames cannot become messages this way.
func (c *Client) catchUp(ctx context.Context, conv *conversation, handle ChatHandler) error {
	path := "conversations/" + conv.id + "/messages"
	q := url.Values{"pageSize": {"30"}, "orderBy": {"created_at desc"}}
	var messages []ChatMessage
	for {
		p, err := c.list(ctx, path, q)
		if err != nil {
			return err
		}
		older := false
		for _, d := range p.Documents {
			msg, ok := d.chatMessage(path, conv.self, conv.peer)
			if !ok {
				continue
			}
			if msg.Timestamp.Before(conv.since) {
				older = true
				continue
			}
			if conv.seen[msg.ID] {
				continue
			}
			messages = append(messages, msg)
		}
		if p.NextPageToken == "" || older {
			break
		}
		q.Set("pageToken", p.NextPageToken)
	}
	slices.Reverse(messages)
	for _, m := range messages {
		if m.Timestamp.After(conv.since) {
			conv.since = m.Timestamp
			conv.seen = map[string]bool{}
		}
		if !conv.seen[m.ID] {
			handle(m)
			conv.seen[m.ID] = true
		}
	}
	return nil
}

// stream calls wake on connect and for every frame, until the socket closes.
func (c *Client) stream(ctx context.Context, self, peer string, wake func()) error {
	target := ChatWSURL + "?" + url.Values{"userId": {self}, "otherUserId": {peer}}.Encode()
	var rejected string
	for {
		s, err := c.valid(ctx, rejected)
		if err != nil {
			return err
		}
		h := c.headers()
		h.Del("Content-Type")
		h.Del("X-Firebase-AppCheck")
		h.Set("Authorization", "Bearer "+s.IDToken)
		streamCtx, cancel := context.WithDeadline(ctx, s.ExpiresAt.Add(-refreshAhead))
		ws, resp, err := websocket.Dial(streamCtx, target, &websocket.DialOptions{HTTPClient: c.httpClient, HTTPHeader: h})
		if err != nil {
			cancel()
			if resp != nil && resp.StatusCode == 401 && rejected == "" {
				rejected = s.IDToken
				continue
			}
			if resp != nil {
				return responseError(resp.StatusCode, nil)
			}
			return errors.New("chat WebSocket connection failed")
		}
		defer cancel()
		defer ws.CloseNow()
		ws.SetReadLimit(1 << 20)
		go func() {
			ticker := time.NewTicker(30 * time.Second)
			defer ticker.Stop()
			for {
				select {
				case <-streamCtx.Done():
					return
				case <-ticker.C:
					ping, stop := context.WithTimeout(streamCtx, 10*time.Second)
					err := ws.Ping(ping)
					stop()
					if err != nil {
						cancel()
						return
					}
				}
			}
		}()
		for {
			wake()
			if _, _, err = ws.Read(streamCtx); err != nil {
				if errors.Is(streamCtx.Err(), context.DeadlineExceeded) {
					return nil // Time to reconnect with a new token.
				}
				return errors.New("chat WebSocket closed")
			}
		}
	}
}

func (c *Client) ListenChat(ctx context.Context, handle ChatHandler) error {
	return c.WatchChat(ctx, time.Now(), handle, func(error) {})
}

// How often WatchChat looks for conversations that changed.
var chatPollInterval = 15 * time.Second

// keepTrying repeats fn until ctx ends, and waits longer after quick failures.
func keepTrying(ctx context.Context, report func(error), fn func() error) {
	delay := time.Second
	for ctx.Err() == nil {
		began := time.Now()
		err := fn()
		if ctx.Err() != nil {
			return
		}
		if time.Since(began) > time.Minute {
			delay = time.Second
		}
		if err != nil {
			report(err)
		}
		select {
		case <-ctx.Done():
		case <-time.After(delay):
		}
		delay = min(2*delay, time.Minute)
	}
}

type chatWatcher struct {
	stop    context.CancelFunc
	wake    chan struct{}
	version string
	again   bool
}

func (w *chatWatcher) notify() {
	select {
	case w.wake <- struct{}{}:
	default:
	}
}

// WatchChat delivers DMs sent after start and discovers new conversations. On a
// live account the WebSocket stayed silent for a new DM, so changes in the list
// of conversations also trigger a read. Each peer reconnects independently.
// Callbacks can run concurrently for different conversations.
func (c *Client) WatchChat(ctx context.Context, start time.Time, handle ChatHandler, report func(error)) error {
	s, err := c.valid(ctx, "")
	if err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	defer wg.Wait()
	defer cancel()
	active := map[string]*chatWatcher{}
	ticker := time.NewTicker(chatPollInterval)
	defer ticker.Stop()
	for {
		docs, err := c.listConversations(ctx, s.UID)
		if err != nil {
			if ctx.Err() == nil {
				report(err)
			}
		} else {
			listed := map[string]bool{}
			for _, d := range docs {
				listed[d.id] = true
				if w := active[d.id]; w != nil {
					// Once more on the next poll, in case the list changed first.
					changed := w.version != d.version
					if changed || w.again {
						w.notify()
					}
					w.version, w.again = d.version, changed
					continue
				}
				run, stop := context.WithCancel(ctx)
				w := &chatWatcher{stop: stop, wake: make(chan struct{}, 1), version: d.version}
				active[d.id] = w
				w.notify()
				wg.Go(func() {
					conv := conversation{s.UID, d.peer, d.id, start, map[string]bool{}}
					keepTrying(run, report, func() error {
						for {
							select {
							case <-run.Done():
								return nil
							case <-w.wake:
							}
							if err := c.catchUp(run, &conv, handle); err != nil {
								w.notify()
								return err
							}
						}
					})
				})
				wg.Go(func() {
					keepTrying(run, report, func() error { return c.stream(run, s.UID, d.peer, w.notify) })
				})
			}
			for id, w := range active {
				if !listed[id] {
					w.stop()
					delete(active, id)
				}
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}
