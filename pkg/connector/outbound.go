package connector

import (
	"context"
	"errors"
	"slices"
	"strings"

	"go.mau.fi/mautrix-locket/pkg/locket"
	"go.mau.fi/mautrix-locket/pkg/media"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/event"
)

func (lc *LocketClient) GetCapabilities(ctx context.Context, p *bridgev2.Portal) *event.RoomFeatures {
	features := &event.RoomFeatures{
		File: event.FileFeatureMap{
			event.MsgImage: {Caption: event.CapLevelFullySupported, MaxSize: media.MaxInput, MimeTypes: map[string]event.CapabilitySupportLevel{"image/jpeg": event.CapLevelPartialSupport, "image/png": event.CapLevelPartialSupport, "image/webp": event.CapLevelFullySupported}},
			event.MsgVideo: {Caption: event.CapLevelFullySupported, MaxSize: media.MaxInput, MimeTypes: map[string]event.CapabilitySupportLevel{"video/mp4": event.CapLevelPartialSupport}},
		},
		// Leaving ReactionCount unset allows several emojis per user.
		Reaction: event.CapLevelPartialSupport,
		Delete:   event.CapLevelPartialSupport,
	}
	if p.ID != BroadcastPortalID {
		features.Reply = event.CapLevelPartialSupport
	}
	return features
}

// target checks that a message belongs to this login and room. The metadata is
// nil when the message is a DM rather than a moment.
func (lc *LocketClient) target(p *bridgev2.Portal, msg *database.Message) (*MessageMetadata, error) {
	if msg == nil || p.Receiver != lc.userLogin.ID || msg.Room != p.PortalKey {
		return nil, errors.New("expected a message from this Locket chat")
	}
	meta, ok := msg.Metadata.(*MessageMetadata)
	if !ok || meta == nil || meta.MomentUID == "" {
		return nil, nil
	}
	if meta.MomentUID != string(msg.ID) || !locket.ValidID(meta.AuthorUID) {
		return nil, errors.New("invalid moment reference")
	}
	return meta, nil
}

func (lc *LocketClient) HandleMatrixMessage(ctx context.Context, msg *bridgev2.MatrixMessage) (*bridgev2.MatrixMessageResponse, error) {
	if msg.Portal.Receiver != lc.userLogin.ID {
		return nil, errors.New("wrong Locket account")
	}
	room := msg.Portal.ID
	isMedia := msg.Content.MsgType == event.MsgImage || msg.Content.MsgType == event.MsgVideo
	if !isMedia && msg.Content.MsgType != event.MsgText {
		return nil, errors.New("Locket only supports text, photos and videos")
	}
	switch room {
	case BroadcastPortalID:
		if !isMedia {
			return nil, errors.New("send a photo or video in Locket Broadcast (text-only moments are unsupported)")
		}
		return lc.postMoment(ctx, msg, nil)
	case FeedPortalID:
		if isMedia {
			// A photo reply looks private, so never send it to everyone.
			if msg.ReplyTo != nil || msg.Content.RelatesTo.GetReplyTo() != "" {
				return nil, errors.New("reply to moments with text, or post the photo or video without replying")
			}
			return lc.postMoment(ctx, msg, nil)
		}
		meta, err := lc.target(msg.Portal, msg.ReplyTo)
		if err != nil || meta == nil {
			return nil, errors.New("reply to a moment or send a photo or video in Locket Feed")
		}
		return lc.sendText(ctx, meta.AuthorUID, msg.Content.Body, meta.MomentUID)
	}
	if isMedia {
		return lc.postMoment(ctx, msg, []string{string(room)})
	}
	moment := ""
	if msg.ReplyTo != nil {
		meta, err := lc.target(msg.Portal, msg.ReplyTo)
		if err != nil {
			return nil, err
		}
		if meta != nil {
			moment = meta.MomentUID
		}
	}
	return lc.sendText(ctx, string(room), msg.Content.Body, moment)
}

func (lc *LocketClient) sendText(ctx context.Context, peer, body, moment string) (*bridgev2.MatrixMessageResponse, error) {
	if !lc.validPeer(peer) {
		return nil, errors.New("cannot send a Locket DM to this user")
	}
	id, err := lc.api.SendChatMessage(ctx, peer, body, moment)
	if err != nil {
		return nil, err
	}
	return &bridgev2.MatrixMessageResponse{DB: &database.Message{ID: networkid.MessageID(id)}}, nil
}

// postMoment sends to the given friends, or to all friends when recipients is nil.
func (lc *LocketClient) postMoment(ctx context.Context, msg *bridgev2.MatrixMessage, recipients []string) (*bridgev2.MatrixMessageResponse, error) {
	for _, uid := range recipients {
		if !lc.validPeer(uid) {
			return nil, errors.New("cannot send a Locket to this user")
		}
	}
	if msg.Content.Info != nil && msg.Content.Info.Size > media.MaxInput {
		return nil, errors.New("attachment exceeds 64 MiB")
	}
	raw, err := lc.connector.br.Bot.DownloadMedia(ctx, msg.Content.URL, msg.Content.File)
	if err != nil {
		return nil, err
	}
	thumb, clip, err := media.Convert(ctx, lc.connector.Config.FFmpegPath, raw, msg.Content.MsgType == event.MsgVideo)
	if err != nil {
		return nil, err
	}
	req := locket.PostMomentRequest{Caption: msg.Content.GetCaption(), Recipients: recipients}
	req.ThumbnailURL, err = lc.api.UploadMedia(ctx, thumb, "image/webp")
	if err != nil {
		return nil, err
	}
	if clip != nil {
		req.VideoURL, err = lc.api.UploadMedia(ctx, clip, "video/mp4")
		if err != nil {
			return nil, err
		}
	}
	lc.postMu.Lock()
	id, err := lc.api.PostMoment(ctx, req)
	if err == nil {
		lc.posted[id] = true
	}
	lc.postMu.Unlock()
	if err != nil {
		return nil, err
	}
	return &bridgev2.MatrixMessageResponse{DB: &database.Message{ID: networkid.MessageID(id), Metadata: &MessageMetadata{
		MomentUID: id, AuthorUID: lc.self, Caption: req.Caption, IsBroadcast: len(recipients) == 0,
	}}}, nil
}

func (lc *LocketClient) PreHandleMatrixReaction(ctx context.Context, msg *bridgev2.MatrixReaction) (bridgev2.MatrixReactionPreResponse, error) {
	meta, err := lc.target(msg.Portal, msg.TargetMessage)
	if err == nil && meta == nil && string(msg.TargetMessage.SenderID) != string(msg.Portal.ID) {
		err = errors.New("Locket only allows reactions to your friend's messages")
	}
	// A distinct EmojiID per emoji lets one user keep several reactions.
	emoji := msg.Content.RelatesTo.Key
	return bridgev2.MatrixReactionPreResponse{SenderID: networkid.UserID(lc.self), EmojiID: networkid.EmojiID(emoji), Emoji: emoji}, err
}

func (lc *LocketClient) HandleMatrixReaction(ctx context.Context, msg *bridgev2.MatrixReaction) (*database.Reaction, error) {
	meta, err := lc.target(msg.Portal, msg.TargetMessage)
	if err != nil {
		return nil, err
	}
	emoji := msg.Content.RelatesTo.Key
	if meta != nil {
		err = lc.api.ReactToMoment(ctx, meta.MomentUID, emoji)
	} else {
		var others string
		if others, err = lc.otherReactions(ctx, msg.TargetMessage.ID, emoji); err == nil {
			err = lc.api.SendChatReaction(ctx, string(msg.Portal.ID), string(msg.TargetMessage.ID), others+emoji)
		}
	}
	if err != nil {
		return nil, err
	}
	return &database.Reaction{EmojiID: networkid.EmojiID(emoji), Emoji: emoji}, nil
}

// otherReactions joins the user's other emojis on a DM, oldest first. Locket
// stores one reaction per person, so several emojis are sent as one string.
func (lc *LocketClient) otherReactions(ctx context.Context, msg networkid.MessageID, except string) (string, error) {
	rows, err := lc.connector.br.DB.Reaction.GetAllToMessageBySender(ctx, lc.userLogin.ID, msg, networkid.UserID(lc.self))
	if err != nil {
		return "", err
	}
	slices.SortFunc(rows, func(a, b *database.Reaction) int { return a.Timestamp.Compare(b.Timestamp) })
	var out strings.Builder
	for _, r := range rows {
		if emoji := reactionEmoji(r); emoji != except {
			out.WriteString(emoji)
		}
	}
	return out.String(), nil
}

// reactionEmoji reads the ID, since bridgev2 saves only that for backfilled reactions.
func reactionEmoji(r *database.Reaction) string {
	if r.Emoji == "" {
		return string(r.EmojiID)
	}
	return r.Emoji
}

func (lc *LocketClient) HandleMatrixReactionRemove(ctx context.Context, msg *bridgev2.MatrixReactionRemove) error {
	old := msg.TargetReaction
	row, err := lc.connector.br.DB.Message.GetPartByID(ctx, lc.userLogin.ID, old.MessageID, old.MessagePartID)
	if err != nil {
		return err
	}
	meta, err := lc.target(msg.Portal, row)
	if err != nil {
		return err
	}
	if meta != nil {
		// Locket can't take back a moment reaction. Accepting the removal here
		// lets the user react with the same emoji again.
		return nil
	}
	peer, id := string(msg.Portal.ID), string(old.MessageID)
	emoji := reactionEmoji(old)
	others, err := lc.otherReactions(ctx, old.MessageID, emoji)
	if err != nil {
		return err
	}
	if others != "" {
		return lc.api.SendChatReaction(ctx, peer, id, others)
	}
	return lc.api.RemoveChatReaction(ctx, peer, id, emoji)
}

func (lc *LocketClient) HandleMatrixMessageRemove(ctx context.Context, msg *bridgev2.MatrixMessageRemove) error {
	meta, err := lc.target(msg.Portal, msg.TargetMessage)
	if err != nil {
		return err
	}
	if meta == nil {
		return errors.New("deleting Locket DMs is unsupported")
	}
	if meta.AuthorUID != lc.self {
		return errors.New("can only delete your own moments")
	}
	return lc.api.DeleteMoment(ctx, meta.MomentUID)
}
