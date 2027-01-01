package connector

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"strings"
	"time"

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

type cachedProfile struct {
	info    *bridgev2.UserInfo
	expires time.Time
}

func (lc *LocketClient) GetUserInfo(ctx context.Context, ghost *bridgev2.Ghost) (*bridgev2.UserInfo, error) {
	uid := string(ghost.ID)
	lc.profilesMu.Lock()
	cached := lc.profiles[uid]
	lc.profilesMu.Unlock()
	if time.Now().Before(cached.expires) {
		return cached.info, nil
	}
	p, err := lc.api.GetProfile(ctx, uid)
	if err != nil {
		return nil, err
	}
	return lc.userInfo(ctx, p), nil
}

func (lc *LocketClient) userInfo(ctx context.Context, p *locket.UserProfile) *bridgev2.UserInfo {
	name := strings.TrimSpace(p.FirstName + " " + p.LastName)
	if name == "" {
		name = p.Username
	}
	if name == "" {
		name = p.UID
	}
	info := &bridgev2.UserInfo{Name: &name}
	if p.AvatarURL != "" && p.UID != lc.self {
		// Hungryserv rejects uploads from ghosts. Supply a preuploaded MXC
		// and persist a digest instead of a signed storage URL.
		data, mime, err := lc.api.DownloadMedia(ctx, p.AvatarURL, false)
		if err == nil {
			mxc, _, err := lc.connector.br.Bot.UploadMedia(ctx, "", data, "avatar."+strings.TrimPrefix(mime, "image/"), mime)
			if err == nil && mxc != "" {
				hash := sha256.Sum256(data)
				info.Avatar = &bridgev2.Avatar{ID: networkid.AvatarID(fmt.Sprintf("%x", hash)), Hash: hash, MXC: mxc}
			}
		}
	}
	lc.profilesMu.Lock()
	lc.profiles[p.UID] = cachedProfile{info, time.Now().Add(10 * time.Minute)}
	lc.profilesMu.Unlock()
	return info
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
	resp := &bridgev2.ResolveIdentifierResponse{Ghost: ghost, UserID: uid, UserInfo: lc.userInfo(ctx, p)}
	if createChat {
		resp.Chat = &bridgev2.CreateChatResponse{PortalKey: lc.key(networkid.PortalID(uid))}
	}
	return resp, nil
}
