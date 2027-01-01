package connector

import (
	"context"
	"errors"
	"html"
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
	rooms := []networkid.PortalID{BroadcastPortalID}
	if lc.connector.Config.InboundMomentsMode == InboundModeFeed {
		rooms = append(rooms, FeedPortalID)
	}
	for _, room := range rooms {
		portal, err := lc.connector.br.GetPortalByKey(ctx, lc.key(room))
		if err != nil {
			return err
		}
		// Let bridgev2 request the info only when it needs to create the room.
		// Passing a partial ChatInfo without a member list triggers a second lookup.
		if err = portal.CreateMatrixRoom(ctx, login, nil); err != nil {
			return err
		}
	}
	return lc.applyBatch(ctx, batch)
}

// momentPortal picks the room for a moment that arrived from Locket.
func (lc *LocketClient) momentPortal(m locket.Moment) (networkid.PortalID, bool) {
	switch {
	case m.AuthorUID == lc.self && len(m.Recipients) == 1 && lc.validPeer(m.Recipients[0]):
		return networkid.PortalID(m.Recipients[0]), true
	case m.AuthorUID == lc.self:
		return BroadcastPortalID, true
	case !lc.validPeer(m.AuthorUID):
		return "", false
	case lc.connector.Config.InboundMomentsMode == InboundModeFeed:
		return FeedPortalID, true
	}
	return networkid.PortalID(m.AuthorUID), true
}

// wasPosted waits for any post in progress, so its ID is known before the check.
func (lc *LocketClient) wasPosted(id string) bool {
	lc.postMu.Lock()
	defer lc.postMu.Unlock()
	return lc.posted[id]
}

// errDeliveryPending means that Matrix is still busy with the room, for example
// with a backfill. The feed position stays, so the next poll checks again.
var errDeliveryPending = errors.New("moment is waiting for Matrix delivery")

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

const deliveryTimeout = time.Minute

func (lc *LocketClient) queueMoment(ctx context.Context, m locket.Moment) error {
	login := lc.userLogin
	room, ok := lc.momentPortal(m)
	if !ok || m.AuthorUID == lc.self && lc.wasPosted(m.ID) {
		return nil
	}
	id := networkid.MessageID(m.ID)
	messages := lc.connector.br.DB.Message
	existing, err := messages.GetPartByID(ctx, login.ID, id, "")
	if err != nil || existing != nil {
		return err
	}
	done := make(chan struct{})
	result := login.QueueRemoteEvent(&simplevent.Message[locket.Moment]{
		EventMeta: simplevent.EventMeta{Type: bridgev2.RemoteEventMessage, PortalKey: lc.key(room), CreatePortal: true, Sender: lc.sender(m.AuthorUID), Timestamp: m.CreatedAt,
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
		case <-time.After(deliveryTimeout):
			return errDeliveryPending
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

func (lc *LocketClient) momentMetadata(portal *bridgev2.Portal, m locket.Moment) *MessageMetadata {
	return &MessageMetadata{MomentUID: m.ID, AuthorUID: m.AuthorUID, Caption: m.Caption, IsBroadcast: portal.ID == BroadcastPortalID}
}

func (lc *LocketClient) convertMoment(ctx context.Context, portal *bridgev2.Portal, _ bridgev2.MatrixAPI, m locket.Moment) (*bridgev2.ConvertedMessage, error) {
	link, kind := m.ThumbnailURL, event.MessageType(event.MsgImage)
	if m.VideoURL != "" {
		link, kind = m.VideoURL, event.MsgVideo
	}
	data, mime, err := lc.api.DownloadMedia(ctx, link, m.VideoURL != "")
	if err != nil {
		return nil, err
	}
	name := "moment." + strings.SplitN(mime, "/", 2)[1]
	// Hungryserv rejects uploads from ghosts, so upload as the bot. The event is
	// still sent by the moment's author.
	uri, file, err := lc.connector.br.Bot.UploadMedia(ctx, portal.MXID, data, name, mime)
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
	meta := lc.momentMetadata(portal, m)
	return &bridgev2.ConvertedMessage{Parts: []*bridgev2.ConvertedMessagePart{{Type: event.EventMessage, Content: content, DBMetadata: meta, Extra: map[string]any{"fi.mau.locket.moment": meta}}}}, nil
}

func (lc *LocketClient) chatEvent(cm locket.ChatMessage) *simplevent.Message[locket.ChatMessage] {
	peer := cm.SenderUID
	if peer == lc.self {
		peer = cm.ReceiverUID
	} else if cm.ReceiverUID != lc.self {
		return nil
	}
	if !lc.validPeer(peer) || cm.ID == "" || cm.Body == "" {
		return nil
	}
	return &simplevent.Message[locket.ChatMessage]{
		EventMeta: simplevent.EventMeta{
			Type: bridgev2.RemoteEventMessage, PortalKey: lc.key(networkid.PortalID(peer)), CreatePortal: true,
			Sender: lc.sender(cm.SenderUID), Timestamp: cm.Timestamp,
		},
		ID: networkid.MessageID(cm.ID), Data: cm, ConvertMessageFunc: lc.convertChat,
	}
}

// convertChat shows which moment a comment belongs to: as a reply when the
// moment is in the same room, otherwise as a quoted line above the text.
func (lc *LocketClient) convertChat(ctx context.Context, portal *bridgev2.Portal, _ bridgev2.MatrixAPI, cm locket.ChatMessage) (*bridgev2.ConvertedMessage, error) {
	return lc.convertChatWith(ctx, portal, cm, nil)
}

// convertChatWith also accepts moments that backfill is about to put in the room.
func (lc *LocketClient) convertChatWith(ctx context.Context, portal *bridgev2.Portal, cm locket.ChatMessage, upcoming map[string]bool) (*bridgev2.ConvertedMessage, error) {
	content := &event.MessageEventContent{MsgType: event.MsgText, Body: cm.Body}
	part := &bridgev2.ConvertedMessagePart{Type: event.EventMessage, Content: content}
	converted := &bridgev2.ConvertedMessage{Parts: []*bridgev2.ConvertedMessagePart{part}}
	if cm.MomentUID == "" {
		return converted, nil
	}
	part.Extra = map[string]any{"fi.mau.locket.reply_moment": cm.MomentUID}
	br := lc.connector.br
	row, err := br.DB.Message.GetPartByID(ctx, lc.userLogin.ID, networkid.MessageID(cm.MomentUID), "")
	if err != nil {
		return nil, err
	}
	if row != nil && !row.HasFakeMXID() && (row.Room == portal.PortalKey || br.Config.CrossRoomReplies) {
		converted.ReplyTo = &networkid.MessageOptionalPartID{MessageID: row.ID}
		return converted, nil
	}
	if row == nil && upcoming[cm.MomentUID] {
		converted.ReplyTo = &networkid.MessageOptionalPartID{MessageID: networkid.MessageID(cm.MomentUID)}
		return converted, nil
	}
	label, link := "Locket moment", ""
	if row != nil {
		if meta, ok := row.Metadata.(*MessageMetadata); ok {
			if meta.AuthorUID == lc.self {
				label = "Your Locket"
			}
			if meta.Caption != "" {
				label += ": " + meta.Caption
			}
		}
		target, err := br.GetExistingPortalByKey(ctx, row.Room)
		if err != nil {
			return nil, err
		}
		if target != nil && target.MXID != "" && !row.HasFakeMXID() {
			link = target.MXID.EventURI(row.MXID).MatrixToURL()
		}
	}
	quote := event.TextToHTML(label)
	if link != "" {
		quote = `<a href="` + html.EscapeString(link) + `">` + quote + `</a>`
	}
	content.Format = event.FormatHTML
	content.FormattedBody = "<blockquote>" + quote + "</blockquote>" + event.TextToHTML(cm.Body)
	content.Body = "> " + strings.ReplaceAll(label, "\n", "\n> ") + "\n\n" + cm.Body
	return converted, nil
}

// sentWithToken checks for a DM sent from Matrix that is saved under another ID.
// Locket may confirm sends with only a client token, then assign a Firestore ID.
func (lc *LocketClient) sentWithToken(ctx context.Context, cm locket.ChatMessage) (bool, error) {
	if cm.SenderUID != lc.self || cm.ClientToken == "" {
		return false, nil
	}
	existing, err := lc.connector.br.DB.Message.GetPartByID(ctx, lc.userLogin.ID, networkid.MessageID(cm.ClientToken), "")
	return existing != nil, err
}

func (lc *LocketClient) queueChat(cm locket.ChatMessage) {
	evt := lc.chatEvent(cm)
	if evt == nil {
		return
	}
	if sent, err := lc.sentWithToken(lc.connector.br.BackgroundCtx, cm); err == nil && sent {
		return
	}
	if !lc.userLogin.QueueRemoteEvent(evt).Success {
		lc.userLogin.Log.Warn().Msg("Failed to queue Locket DM")
	}
}
