package connector

import (
	"context"
	"errors"
	"slices"
	"strings"
	"time"

	"go.mau.fi/mautrix-locket/pkg/locket"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/bridgev2/simplevent"
	"maunium.net/go/mautrix/event"
)

func (lc *LocketClient) syncOnce(ctx context.Context) error {
	login := lc.userLogin
	meta := login.Metadata.(*UserLoginMetadata)
	batch, err := lc.api.GetLatestMoments(ctx, meta.SyncToken, meta.LastFetchMs)
	if err != nil {
		return err
	}
	portal, err := lc.connector.br.GetPortalByKey(ctx, lc.key(FeedPortalID))
	if err != nil {
		return err
	}
	// Let bridgev2 request feed info only when it needs to create the room.
	// Passing a partial ChatInfo without a member list triggers a second lookup.
	if err = portal.CreateMatrixRoom(ctx, login, nil); err != nil {
		return err
	}
	return lc.applyBatch(ctx, batch)
}

func (lc *LocketClient) applyBatch(ctx context.Context, batch *locket.FeedBatch) error {
	login := lc.userLogin
	meta := login.Metadata.(*UserLoginMetadata)
	// The first successful poll establishes a baseline without notifying for old posts.
	if meta.LastFetchMs != 0 {
		for _, m := range batch.Moments {
			if m.ID == meta.SyncToken || slices.Contains(meta.BaselineIDs, m.ID) {
				continue
			}
			if err := lc.queueMoment(ctx, m); err != nil {
				return err
			}
		}
	}
	lc.saveMu.Lock()
	defer lc.saveMu.Unlock()
	oldToken, oldFetch, oldIDs := meta.SyncToken, meta.LastFetchMs, meta.BaselineIDs
	if oldFetch == 0 {
		// A snapshot can repeat more than the last item. Keep the initial IDs
		// since skipped historical items have no Matrix rows to deduplicate on.
		for _, m := range batch.Moments {
			meta.BaselineIDs = append(meta.BaselineIDs, m.ID)
		}
	}
	meta.SyncToken, meta.LastFetchMs = batch.SyncToken, batch.LastFetch
	if err := login.Save(ctx); err != nil {
		meta.SyncToken, meta.LastFetchMs, meta.BaselineIDs = oldToken, oldFetch, oldIDs
		return err
	}
	return nil
}

func (lc *LocketClient) queueMoment(ctx context.Context, m locket.Moment) error {
	login := lc.userLogin
	id := networkid.MessageID(m.ID)
	messages := lc.connector.br.DB.Message
	existing, err := messages.GetPartByID(ctx, login.ID, id, "")
	if err != nil || existing != nil {
		return err
	}
	done := make(chan struct{})
	result := login.QueueRemoteEvent(&simplevent.Message[locket.Moment]{
		EventMeta: simplevent.EventMeta{Type: bridgev2.RemoteEventMessage, PortalKey: lc.key(FeedPortalID), CreatePortal: true, Sender: lc.sender(m.AuthorUID), Timestamp: m.CreatedAt,
			PostHandleFunc: func(context.Context, *bridgev2.Portal) { close(done) }},
		ID: id, Data: m, ConvertMessageFunc: lc.convertMoment,
	})
	if !result.Success {
		return errors.New("failed to queue moment")
	}
	if result.Queued {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(2 * time.Minute):
			return errors.New("timed out waiting for Matrix delivery")
		case <-done:
		}
	}
	saved, err := messages.GetPartByID(ctx, login.ID, id, "")
	if err != nil {
		return err
	}
	if saved == nil {
		return errors.New("moment delivery not recorded")
	}
	return nil
}

func (lc *LocketClient) convertMoment(ctx context.Context, portal *bridgev2.Portal, intent bridgev2.MatrixAPI, m locket.Moment) (*bridgev2.ConvertedMessage, error) {
	link, kind := m.ThumbnailURL, event.MessageType(event.MsgImage)
	if m.VideoURL != "" {
		link, kind = m.VideoURL, event.MsgVideo
	}
	data, mime, err := lc.api.DownloadMedia(ctx, link, m.VideoURL != "")
	if err != nil {
		return nil, err
	}
	name := "moment." + strings.SplitN(mime, "/", 2)[1]
	uri, file, err := intent.UploadMedia(ctx, portal.MXID, data, name, mime)
	if err != nil {
		return nil, err
	}
	if uri == "" && file == nil {
		return nil, errors.New("empty Matrix media upload")
	}
	content := &event.MessageEventContent{MsgType: kind, Body: m.Caption, FileName: name, URL: uri, File: file, Info: &event.FileInfo{MimeType: mime, Size: len(data)}}
	if content.Body == "" {
		content.Body = name
	}
	meta := &MessageMetadata{MomentUID: m.ID, AuthorUID: m.AuthorUID}
	return &bridgev2.ConvertedMessage{Parts: []*bridgev2.ConvertedMessagePart{{Type: event.EventMessage, Content: content, DBMetadata: meta, Extra: map[string]any{"fi.mau.locket.moment": meta}}}}, nil
}

func (lc *LocketClient) chatEvent(cm locket.ChatMessage) *simplevent.PreConvertedMessage {
	peer := cm.SenderUID
	if peer == lc.self {
		peer = cm.ReceiverUID
	} else if cm.ReceiverUID != lc.self {
		return nil
	}
	if !locket.ValidID(peer) || peer == lc.self || peer == string(FeedPortalID) || cm.ID == "" || cm.Body == "" {
		return nil
	}
	part := &bridgev2.ConvertedMessagePart{Type: event.EventMessage, Content: &event.MessageEventContent{MsgType: event.MsgText, Body: cm.Body}}
	if cm.MomentUID != "" {
		part.Extra = map[string]any{"fi.mau.locket.reply_moment": cm.MomentUID}
	}
	return &simplevent.PreConvertedMessage{
		EventMeta: simplevent.EventMeta{
			Type: bridgev2.RemoteEventMessage, PortalKey: lc.key(networkid.PortalID(peer)), CreatePortal: true,
			Sender: lc.sender(cm.SenderUID), Timestamp: cm.Timestamp,
		},
		ID:   networkid.MessageID(cm.ID),
		Data: &bridgev2.ConvertedMessage{Parts: []*bridgev2.ConvertedMessagePart{part}},
	}
}

func (lc *LocketClient) queueChat(cm locket.ChatMessage) {
	evt := lc.chatEvent(cm)
	if evt == nil {
		return
	}
	if cm.SenderUID == lc.self && cm.ClientToken != "" {
		// Locket may confirm sends with only a client token, then assign a Firestore ID.
		existing, err := lc.connector.br.DB.Message.GetPartByID(lc.connector.br.BackgroundCtx, lc.userLogin.ID, networkid.MessageID(cm.ClientToken), "")
		if err == nil && existing != nil {
			return
		}
	}
	if !lc.userLogin.QueueRemoteEvent(evt).Success {
		lc.userLogin.Log.Warn().Msg("Failed to queue Locket DM")
	}
}
