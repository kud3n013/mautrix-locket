package connector

import (
	"context"
	"errors"

	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
)

func (lc *LocketClient) GetChatInfo(ctx context.Context, portal *bridgev2.Portal) (*bridgev2.ChatInfo, error) {
	switch portal.ID {
	case BroadcastPortalID:
		name, kind := "Locket Broadcast", database.RoomTypeDefault
		topic := "Photos and videos sent here go to all your Locket friends. Their reactions appear as one reply per post."
		return &bridgev2.ChatInfo{Name: &name, Type: &kind, Topic: &topic, CanBackfill: true, Members: &bridgev2.ChatMemberList{IsFull: true, MemberMap: bridgev2.ChatMemberMap{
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
	return &bridgev2.ChatInfo{Type: &kind, CanBackfill: true, Members: &bridgev2.ChatMemberList{IsFull: true, OtherUserID: networkid.UserID(peer), MemberMap: bridgev2.ChatMemberMap{
		networkid.UserID(peer): {EventSender: lc.sender(peer)}, networkid.UserID(lc.self): {EventSender: lc.sender(lc.self)},
	}}}, nil
}
