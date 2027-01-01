package connector

import (
	"context"
	"errors"

	"github.com/youruser/locketbridge/pkg/locket"
	"github.com/youruser/locketbridge/pkg/media"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/event"
)

func (lc *LocketClient) GetCapabilities(ctx context.Context, p *bridgev2.Portal) *event.RoomFeatures {
	if p.ID != FeedPortalID {
		return &event.RoomFeatures{}
	}
	return &event.RoomFeatures{File: event.FileFeatureMap{
		event.MsgImage: {Caption: event.CapLevelFullySupported, MaxSize: media.MaxInput, MimeTypes: map[string]event.CapabilitySupportLevel{"image/jpeg": event.CapLevelPartialSupport, "image/png": event.CapLevelPartialSupport, "image/webp": event.CapLevelFullySupported}},
		event.MsgVideo: {Caption: event.CapLevelFullySupported, MaxSize: media.MaxInput, MimeTypes: map[string]event.CapabilitySupportLevel{"video/mp4": event.CapLevelPartialSupport}},
	}, Reply: event.CapLevelPartialSupport, Reaction: event.CapLevelPartialSupport, Delete: event.CapLevelPartialSupport}
}

func (lc *LocketClient) momentTarget(p *bridgev2.Portal, target *database.Message) (*MessageMetadata, error) {
	if p.PortalKey != lc.key(FeedPortalID) || target == nil || target.Room != lc.key(FeedPortalID) {
		return nil, errors.New("expected a Locket Feed moment")
	}
	meta, ok := target.Metadata.(*MessageMetadata)
	if !ok || meta == nil || meta.MomentUID == "" || meta.MomentUID != string(target.ID) || !locket.ValidID(meta.AuthorUID) {
		return nil, errors.New("missing moment reference")
	}
	return meta, nil
}

func (lc *LocketClient) HandleMatrixMessage(ctx context.Context, msg *bridgev2.MatrixMessage) (*bridgev2.MatrixMessageResponse, error) {
	if msg.Portal.Receiver != lc.userLogin.ID {
		return nil, errors.New("wrong Locket account")
	}
	if msg.Content.MsgType == event.MsgText {
		peer, ref := string(msg.Portal.ID), ""
		if msg.Portal.ID == FeedPortalID {
			meta, err := lc.momentTarget(msg.Portal, msg.ReplyTo)
			if err != nil {
				return nil, err
			}
			peer, ref = meta.AuthorUID, meta.MomentUID
		}
		if peer == lc.self {
			return nil, errors.New("cannot DM yourself")
		}
		id, err := lc.api.SendChatMessage(ctx, peer, msg.Content.Body, ref)
		if err != nil {
			return nil, err
		}
		return &bridgev2.MatrixMessageResponse{DB: &database.Message{ID: networkid.MessageID(id)}}, nil
	}
	if msg.Portal.ID != FeedPortalID || msg.ReplyTo != nil || msg.Content.RelatesTo.GetReplyTo() != "" || (msg.Content.MsgType != event.MsgImage && msg.Content.MsgType != event.MsgVideo) {
		return nil, errors.New("send text in a DM, reply with text, or post a standalone image or video in Locket Feed")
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
	req := locket.PostMomentRequest{Caption: msg.Content.GetCaption()}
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
	id, err := lc.api.PostMoment(ctx, req)
	if err != nil {
		return nil, err
	}
	return &bridgev2.MatrixMessageResponse{DB: &database.Message{ID: networkid.MessageID(id), Metadata: &MessageMetadata{MomentUID: id, AuthorUID: lc.self}}}, nil
}

func (lc *LocketClient) PreHandleMatrixReaction(ctx context.Context, msg *bridgev2.MatrixReaction) (bridgev2.MatrixReactionPreResponse, error) {
	_, err := lc.momentTarget(msg.Portal, msg.TargetMessage)
	emoji := msg.Content.RelatesTo.Key
	return bridgev2.MatrixReactionPreResponse{SenderID: networkid.UserID(lc.self), EmojiID: networkid.EmojiID(emoji), Emoji: emoji}, err
}

func (lc *LocketClient) HandleMatrixReaction(ctx context.Context, msg *bridgev2.MatrixReaction) (*database.Reaction, error) {
	meta, err := lc.momentTarget(msg.Portal, msg.TargetMessage)
	if err != nil {
		return nil, err
	}
	emoji := msg.Content.RelatesTo.Key
	if err = lc.api.ReactToMoment(ctx, meta.MomentUID, emoji); err != nil {
		return nil, err
	}
	return &database.Reaction{Emoji: emoji}, nil
}

func (lc *LocketClient) HandleMatrixReactionRemove(context.Context, *bridgev2.MatrixReactionRemove) error {
	return errors.New("removing Locket moment reactions is unsupported")
}

func (lc *LocketClient) HandleMatrixMessageRemove(ctx context.Context, msg *bridgev2.MatrixMessageRemove) error {
	meta, err := lc.momentTarget(msg.Portal, msg.TargetMessage)
	if err != nil {
		return err
	}
	if meta.AuthorUID != lc.self {
		return errors.New("can only delete your own moments")
	}
	return lc.api.DeleteMoment(ctx, meta.MomentUID)
}
