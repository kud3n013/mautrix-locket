package connector

import (
	"context"
	"errors"
	"strings"

	"go.mau.fi/mautrix-locket/pkg/locket"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
)

func (lc *LocketClient) GetChatInfo(ctx context.Context, portal *bridgev2.Portal) (*bridgev2.ChatInfo, error) {
	switch portal.ID {
	case BroadcastPortalID:
		name, kind := "Locket Broadcast", database.RoomTypeDefault
		topic := "Photos and videos sent here go to all your Locket friends. Their reactions appear as one reply per post."
		return &bridgev2.ChatInfo{Name: &name, Type: &kind, Topic: &topic, Members: &bridgev2.ChatMemberList{IsFull: true, MemberMap: bridgev2.ChatMemberMap{
			networkid.UserID(lc.self): {EventSender: lc.sender(lc.self)},
		}}}, nil
	case FeedPortalID:
		name, kind := "Locket Feed", database.RoomTypeDefault
		topic := "Send a photo or video to all Locket friends. Text replies to moments are private DMs to their authors."
		return &bridgev2.ChatInfo{Name: &name, Type: &kind, Topic: &topic}, nil
	}
	peer := string(portal.ID)
	if !lc.validPeer(peer) {
		return nil, errors.New("invalid DM peer")
	}
	kind := database.RoomTypeDM
	return &bridgev2.ChatInfo{Type: &kind, Members: &bridgev2.ChatMemberList{IsFull: true, OtherUserID: networkid.UserID(peer), MemberMap: bridgev2.ChatMemberMap{
		networkid.UserID(peer): {EventSender: lc.sender(peer)}, networkid.UserID(lc.self): {EventSender: lc.sender(lc.self)},
	}}}, nil
}

func (lc *LocketClient) ResolveIdentifier(ctx context.Context, identifier string, createChat bool) (*bridgev2.ResolveIdentifierResponse, error) {
	var p *locket.UserProfile
	var err error
	if strings.HasPrefix(identifier, "@") || len(identifier) < 28 && !strings.HasPrefix(identifier, "uid:") {
		p, err = lc.api.GetProfileByUsername(ctx, strings.TrimPrefix(identifier, "@"))
	} else {
		p, err = lc.api.GetProfile(ctx, strings.TrimPrefix(identifier, "uid:"))
	}
	if err != nil {
		return nil, err
	}
	if !lc.validPeer(p.UID) {
		return nil, errors.New("cannot start DM with this user")
	}
	uid := networkid.UserID(p.UID)
	ghost, err := lc.connector.br.GetGhostByID(ctx, uid)
	if err != nil {
		return nil, err
	}
	resp := &bridgev2.ResolveIdentifierResponse{Ghost: ghost, UserID: uid, UserInfo: lc.userInfo(ctx, ghost, p)}
	if createChat {
		resp.Chat = &bridgev2.CreateChatResponse{PortalKey: lc.key(networkid.PortalID(uid))}
	}
	return resp, nil
}
