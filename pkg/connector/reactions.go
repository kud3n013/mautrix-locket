package connector

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"go.mau.fi/mautrix-locket/pkg/locket"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/event"
)

const reactionWindow = 24 * time.Hour

// syncReactions updates the reaction summaries of recent broadcasts. Failures
// are only logged, since they don't affect feed delivery.
func (lc *LocketClient) syncReactions(ctx context.Context) {
	log := lc.userLogin.Log
	// Moments posted from the optional feed room also go to all friends.
	for _, room := range []networkid.PortalID{BroadcastPortalID, FeedPortalID} {
		portal, err := lc.connector.br.GetExistingPortalByKey(ctx, lc.key(room))
		if err != nil {
			log.Err(err).Msg("Failed to get portal for Locket reactions")
			continue
		}
		if portal == nil || portal.MXID == "" {
			continue
		}
		now := time.Now()
		rows, err := lc.connector.br.DB.Message.GetMessagesBetweenTimeQuery(ctx, portal.PortalKey, now.Add(-reactionWindow), now.Add(time.Minute))
		if err != nil {
			log.Err(err).Msg("Failed to list recent Locket broadcasts")
			continue
		}
		for _, row := range rows {
			meta, ok := row.Metadata.(*MessageMetadata)
			if !ok || !meta.IsBroadcast || row.HasFakeMXID() {
				continue
			}
			reactions, err := lc.api.GetMomentReactions(ctx, meta.MomentUID)
			if err == nil {
				err = lc.upsertReactionSummary(ctx, portal, row, reactions)
			}
			if ctx.Err() != nil {
				return
			}
			if err != nil {
				log.Warn().Err(err).Msg("Failed to sync reactions to a Locket broadcast")
			}
		}
	}
}

// upsertReactionSummary keeps one bot reply per broadcast and edits it in place,
// which preserves repeated taps without a notification for each one.
func (lc *LocketClient) upsertReactionSummary(ctx context.Context, portal *bridgev2.Portal, row *database.Message, incoming []locket.MomentReaction) error {
	meta := row.Metadata.(*MessageMetadata)
	if meta.Reactions == nil {
		meta.Reactions = map[string]map[string]int{}
	}
	changed := false
	for _, r := range incoming {
		if meta.Reactions[r.UserUID] == nil {
			meta.Reactions[r.UserUID] = map[string]int{}
		}
		if meta.Reactions[r.UserUID][r.Emoji] != r.Count {
			meta.Reactions[r.UserUID][r.Emoji] = r.Count
			changed = true
		}
	}
	if !changed {
		return nil
	}
	content := &event.MessageEventContent{MsgType: event.MsgNotice, Body: lc.reactionSummary(ctx, meta.Reactions), Mentions: &event.Mentions{}}
	extra := &bridgev2.MatrixSendExtra{}
	if meta.ReactionSummaryEventID == "" {
		content.RelatesTo = (&event.RelatesTo{}).SetReplyTo(row.MXID)
		// If saving the event ID fails below, the homeserver returns the same
		// event for the retry instead of posting a second summary.
		extra.TransactionID = "locket-reactions-" + meta.MomentUID
	} else {
		content.SetEdit(meta.ReactionSummaryEventID)
	}
	resp, err := lc.connector.br.Bot.SendMessage(ctx, portal.MXID, event.EventMessage, &event.Content{Parsed: content}, extra)
	if err != nil {
		return err
	}
	if meta.ReactionSummaryEventID == "" {
		meta.ReactionSummaryEventID = resp.EventID
	}
	return lc.connector.br.DB.Message.Update(ctx, row)
}

func (lc *LocketClient) reactionSummary(ctx context.Context, reactions map[string]map[string]int) string {
	lines := make([]string, 0, len(reactions))
	for uid, emojis := range reactions {
		parts := make([]string, 0, len(emojis))
		for _, emoji := range slices.Sorted(maps.Keys(emojis)) {
			if n := emojis[emoji]; n > 1 {
				emoji = fmt.Sprintf("%s ×%d", emoji, n)
			}
			parts = append(parts, emoji)
		}
		lines = append(lines, lc.displayName(ctx, uid)+": "+strings.Join(parts, ", "))
	}
	slices.Sort(lines)
	return strings.Join(lines, "\n")
}

func (lc *LocketClient) displayName(ctx context.Context, uid string) string {
	ghost, err := lc.connector.br.GetGhostByID(ctx, networkid.UserID(uid))
	if err != nil {
		return uid
	}
	if ghost.Name == "" {
		if info, err := lc.GetUserInfo(ctx, ghost); err == nil && info.Name != nil {
			return *info.Name
		}
		return uid
	}
	return ghost.Name
}
