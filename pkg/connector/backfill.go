package connector

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"time"

	"github.com/rs/zerolog"
	"go.mau.fi/mautrix-locket/pkg/locket"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/event"
)

const (
	// Rooms that fetch history at the same time, so a first sync stays gentle on Locket.
	backfillWorkers = 3
	// Requests for more history in one batch, which matters when they return little.
	maxBackfillSteps = 5
)

// historySource is the progress in one of the two histories of a room.
type historySource struct {
	Cursor string `json:"c,omitempty"`
	Done   bool   `json:"d,omitempty"`
}

// historyCursor is the pagination cursor that bridgev2 stores for a room.
type historyCursor struct {
	Chat    historySource `json:"chat"`
	Moments historySource `json:"moments"`
}

func (c historyCursor) done() bool { return c.Chat.Done && c.Moments.Done }

// historyEntry is either a DM or a moment.
type historyEntry struct {
	locket.HistoryPosition
	chat   *locket.ChatMessage
	moment *locket.Moment
}

func startCursor(params bridgev2.FetchMessagesParams) (cur historyCursor, err error) {
	if params.Cursor != "" {
		if err = json.Unmarshal([]byte(params.Cursor), &cur); err != nil {
			err = errors.New("invalid backfill cursor")
		}
		return
	}
	if !params.Forward && params.AnchorMessage != nil {
		// A room from before backfill was added. Continue from its oldest message.
		anchor := params.AnchorMessage
		start := locket.CursorBefore("", locket.HistoryPosition{Time: anchor.Timestamp, ID: string(anchor.ID)})
		cur.Chat.Cursor, cur.Moments.Cursor = start, start
	}
	cur.Chat.Done = params.Portal.ID == BroadcastPortalID
	return
}

// olderHistory merges the next part of both histories, newest first. Each page
// covers a different time range, so it stops where the shorter one ends and
// reads the rest of the longer one again next time. The upcoming moments are
// known to follow in a later batch.
func (lc *LocketClient) olderHistory(ctx context.Context, room networkid.PortalID, cur historyCursor, limit int, since time.Time) (entries []historyEntry, next historyCursor, upcoming []string, err error) {
	next = cur
	if !cur.Chat.Done {
		msgs, cursor, more, err := lc.api.GetChatHistory(ctx, string(room), cur.Chat.Cursor, limit, since)
		if err != nil {
			return nil, cur, nil, err
		}
		next.Chat = historySource{cursor, !more}
		for _, m := range msgs {
			entries = append(entries, historyEntry{HistoryPosition: locket.HistoryPosition{Time: m.Timestamp, ID: m.ID}, chat: &m})
		}
	}
	if !cur.Moments.Done {
		author := string(room)
		if room == BroadcastPortalID {
			author = lc.self
		}
		moments, cursor, more, err := lc.api.GetMomentHistory(ctx, author, cur.Moments.Cursor, limit, since)
		if err != nil {
			// Missed moments also arrive through the feed, and DMs are worth having
			// without them. Otherwise, wait until both are available.
			if ctx.Err() != nil || room == BroadcastPortalID || since.IsZero() && transient(err) {
				return nil, cur, nil, err
			}
			lc.userLogin.Log.Warn().Err(err).Msg("Backfilling a Locket chat without moments")
			moments, more = nil, false
		}
		next.Moments = historySource{cursor, !more}
		for _, m := range moments {
			if target, ok := lc.momentPortal(m); ok && target == room {
				entries = append(entries, historyEntry{HistoryPosition: locket.HistoryPosition{Time: m.CreatedAt, ID: m.ID}, moment: &m})
			}
		}
	}
	slices.SortFunc(entries, func(a, b historyEntry) int { return b.Compare(a.HistoryPosition) })

	end := min(len(entries), limit)
	for _, source := range []historySource{next.Chat, next.Moments} {
		if !source.Done {
			complete := locket.CursorPosition(source.Cursor)
			for end > 0 && entries[end-1].Compare(complete) < 0 {
				end--
			}
		}
	}
	for _, e := range entries[end:] {
		source, old := &next.Chat, cur.Chat
		if e.moment != nil {
			source, old = &next.Moments, cur.Moments
			upcoming = append(upcoming, e.ID)
		}
		*source = old
		if end > 0 {
			source.Cursor = locket.CursorBefore(old.Cursor, entries[end-1].HistoryPosition)
		}
	}
	return entries[:end], next, upcoming, nil
}

// FetchMessages backfills DMs merged with that friend's moments, or the
// account's own moments in the broadcast room. It only reads from Locket.
func (lc *LocketClient) FetchMessages(ctx context.Context, params bridgev2.FetchMessagesParams) (*bridgev2.FetchMessagesResponse, error) {
	room := params.Portal.ID
	isBroadcast := room == BroadcastPortalID
	if params.ThreadRoot != "" || !isBroadcast && !lc.validPeer(string(room)) {
		return &bridgev2.FetchMessagesResponse{Forward: params.Forward}, nil
	}
	select {
	case lc.backfillSlots <- struct{}{}:
		defer func() { <-lc.backfillSlots }()
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	cur, err := startCursor(params)
	if err != nil {
		return nil, err
	}
	limit := params.Count
	if limit <= 0 {
		limit = 25
	}
	var since time.Time
	if params.Forward && params.AnchorMessage != nil {
		since = params.AnchorMessage.Timestamp
	}

	type page struct {
		entries  []historyEntry
		next     historyCursor
		upcoming []string
	}
	var entries []historyEntry
	var upcoming []string
	for step := 0; step < maxBackfillSteps && len(entries) < limit && !cur.done(); step++ {
		p, err := retry(ctx, func() (p page, err error) {
			p.entries, p.next, p.upcoming, err = lc.olderHistory(ctx, room, cur, limit-len(entries), since)
			return
		})
		if err != nil {
			return nil, err
		}
		entries, cur, upcoming = append(entries, p.entries...), p.next, p.upcoming
	}
	log := zerolog.Ctx(ctx)
	if !since.IsZero() && !cur.done() {
		log.Warn().Int("limit", limit).Msg("More Locket messages were missed than backfill.max_catchup_messages allows")
	}
	slices.Reverse(entries)
	messages, err := lc.convertHistory(ctx, params, entries, upcoming)
	if err != nil {
		return nil, err
	}
	log.Info().Int("found", len(entries)).Int("new", len(messages)).Bool("has_more", !cur.done()).
		Bool("chat_done", cur.Chat.Done).Bool("moments_done", cur.Moments.Done).Msg("Fetched Locket history")

	resp := &bridgev2.FetchMessagesResponse{
		Messages: messages, HasMore: !cur.done(), Forward: params.Forward, MarkRead: markRead(params),
		// The feed and live DMs can deliver the same items at the same time.
		AggressiveDeduplication: true,
		// Continue the background backfill where the first batch ends.
		UpdateBackfillTask: params.Forward && params.AnchorMessage == nil,
	}
	if resp.HasMore {
		raw, err := json.Marshal(cur)
		if err != nil {
			return nil, err
		}
		resp.Cursor = networkid.PaginationCursor(raw)
	}
	return resp, nil
}

// markRead avoids notifications for history without hiding unread messages.
func markRead(params bridgev2.FetchMessagesParams) bool {
	if !params.Forward || params.Portal.ID == BroadcastPortalID {
		return true
	}
	// Missing when a new message created the room, which should stay unread.
	chat, ok := params.BundledData.(locket.ChatSummary)
	if params.AnchorMessage == nil {
		return ok && !chat.Unread
	}
	return ok && chat.Read
}

// convertHistory skips everything that is already bridged, in any room.
func (lc *LocketClient) convertHistory(ctx context.Context, params bridgev2.FetchMessagesParams, entries []historyEntry, upcoming []string) ([]*bridgev2.BackfillMessage, error) {
	catchUp := params.Forward && params.AnchorMessage != nil
	moments := map[string]bool{}
	if !catchUp && lc.connector.br.Matrix.GetCapabilities().BatchSending {
		// Batch sending uses predictable event IDs, so replies can come first.
		for _, id := range upcoming {
			moments[id] = true
		}
	}
	fresh := make([]historyEntry, 0, len(entries))
	for _, e := range entries {
		existing, err := lc.connector.br.DB.Message.GetFirstPartByID(ctx, lc.userLogin.ID, networkid.MessageID(e.ID))
		known := existing != nil
		if err == nil && !known && e.chat != nil {
			known, err = lc.sentWithToken(ctx, *e.chat)
		}
		if err != nil {
			return nil, err
		}
		if known || e.moment != nil && e.moment.AuthorUID == lc.self && lc.wasPosted(e.ID) {
			continue
		}
		fresh = append(fresh, e)
	}
	out := make([]*bridgev2.BackfillMessage, 0, len(fresh))
	for _, e := range fresh {
		msg := &bridgev2.BackfillMessage{ID: networkid.MessageID(e.ID), Timestamp: e.Time}
		var err error
		if e.moment != nil {
			msg.Sender = lc.sender(e.moment.AuthorUID)
			msg.ConvertedMessage, err = lc.convertOldMoment(ctx, params.Portal, *e.moment)
			if err != nil && catchUp && ctx.Err() == nil {
				// The feed still has it, and the DMs around it shouldn't wait.
				lc.userLogin.Log.Warn().Err(err).Msg("Leaving a missed Locket moment to the feed sync")
				continue
			}
			moments[e.ID] = true
		} else {
			msg.Sender = lc.sender(e.chat.SenderUID)
			msg.ConvertedMessage, err = lc.convertChatWith(ctx, params.Portal, *e.chat, moments)
			for _, r := range e.chat.Reactions {
				msg.Reactions = append(msg.Reactions, &bridgev2.BackfillReaction{
					Sender: lc.sender(r.UserUID), EmojiID: networkid.EmojiID(r.Emoji), Emoji: r.Emoji, Timestamp: r.Timestamp,
				})
			}
		}
		if err != nil {
			return nil, err
		}
		out = append(out, msg)
	}
	return out, nil
}

// convertOldMoment replaces media that Locket no longer has with a line of text,
// so that one missing photo doesn't hold up the rest of the history.
func (lc *LocketClient) convertOldMoment(ctx context.Context, portal *bridgev2.Portal, m locket.Moment) (*bridgev2.ConvertedMessage, error) {
	converted, err := retry(ctx, func() (*bridgev2.ConvertedMessage, error) {
		return lc.convertMoment(ctx, portal, nil, m)
	})
	if err == nil || ctx.Err() != nil || transient(err) {
		return converted, err
	}
	state, kind := "Unavailable", "photo"
	var he *locket.HTTPError
	if errors.As(err, &he) && (he.Status == 403 || he.Status == 404) {
		state = "Expired"
	}
	if m.VideoURL != "" {
		kind = "video"
	}
	lc.userLogin.Log.Warn().Err(err).Msg("Backfilling a Locket moment without its media")
	meta := lc.momentMetadata(portal, m)
	return &bridgev2.ConvertedMessage{Parts: []*bridgev2.ConvertedMessagePart{{
		Type:       event.EventMessage,
		Content:    &event.MessageEventContent{MsgType: event.MsgText, Body: strings.TrimSpace("[" + state + " Locket " + kind + "] " + m.Caption)},
		DBMetadata: meta, Extra: map[string]any{"fi.mau.locket.moment": meta},
	}}}, nil
}

// GetBackfillMaxBatchCount applies max_batches_override. Locket Broadcast follows
// "dm" unless it has its own entry, since it is the account's own history.
func (lc *LocketClient) GetBackfillMaxBatchCount(_ context.Context, portal *bridgev2.Portal, _ *database.BackfillTask) int {
	queue := &lc.connector.br.Config.Backfill.Queue
	if portal.ID == BroadcastPortalID {
		return queue.GetOverride("broadcast", "dm")
	}
	return queue.GetOverride("dm")
}
