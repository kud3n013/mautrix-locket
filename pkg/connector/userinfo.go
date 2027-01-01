package connector

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"go.mau.fi/mautrix-locket/pkg/locket"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/bridgev2/simplevent"
	"maunium.net/go/mautrix/bridgev2/status"
)

const (
	profileTTL      = 20 * time.Minute
	profileRetryTTL = time.Minute // after a failed avatar transfer

	ownerSyncInterval = 30 * time.Minute
	ownerSyncRetry    = 5 * time.Minute
	ownerSyncTimeout  = 30 * time.Second
)

type cachedProfile struct {
	info    *bridgev2.UserInfo
	expires time.Time
}

func (lc *LocketClient) GetUserInfo(ctx context.Context, ghost *bridgev2.Ghost) (*bridgev2.UserInfo, error) {
	uid := string(ghost.ID)
	if info := lc.freshUserInfo(uid); info != nil {
		return info, nil
	}
	var p *locket.UserProfile
	var err error
	if uid == lc.self {
		p, err = lc.api.GetMyProfile(ctx)
	} else {
		p, err = lc.api.GetProfile(ctx, uid)
	}
	if err != nil {
		return nil, err
	}
	return lc.userInfo(ctx, ghost, p), nil
}

func (lc *LocketClient) freshUserInfo(uid string) *bridgev2.UserInfo {
	lc.profilesMu.Lock()
	defer lc.profilesMu.Unlock()
	if cached := lc.profiles[uid]; time.Now().Before(cached.expires) {
		return cached.info
	}
	return nil
}

// cachedUserInfo is userInfo without a repeated avatar download.
func (lc *LocketClient) cachedUserInfo(ctx context.Context, ghost *bridgev2.Ghost, p *locket.UserProfile) *bridgev2.UserInfo {
	if info := lc.freshUserInfo(p.UID); info != nil {
		return info
	}
	return lc.userInfo(ctx, ghost, p)
}

// basicUserInfo converts everything except the avatar.
func basicUserInfo(p *locket.UserProfile) *bridgev2.UserInfo {
	name := strings.TrimSpace(p.FirstName + " " + p.LastName)
	if name == "" {
		name = p.Username
	}
	if name == "" {
		name = p.UID
	}
	info := &bridgev2.UserInfo{Name: &name}
	// Keep these sorted: bridgev2 sorts the slice in place and the cache shares it.
	if p.Username != "" {
		info.Identifiers = append(info.Identifiers, "locket-username:"+p.Username)
	}
	info.Identifiers = append(info.Identifiers, "locket:"+p.UID)
	return info
}

// userInfo converts a friend's or the owner's profile. The ghost may be nil.
func (lc *LocketClient) userInfo(ctx context.Context, ghost *bridgev2.Ghost, p *locket.UserProfile) *bridgev2.UserInfo {
	info := basicUserInfo(p)
	ttl := profileTTL
	if p.AvatarURL != "" {
		avatar, err := lc.avatar(ctx, ghost, p.AvatarURL)
		if err != nil {
			// A nil avatar keeps whatever the ghost already has.
			lc.userLogin.Log.Warn().Err(err).Str("locket_uid", p.UID).Msg("Failed to transfer Locket avatar")
			ttl = profileRetryTTL
		}
		info.Avatar = avatar
	} else if p.Partial {
		ttl = profileRetryTTL
	} else {
		info.Avatar = &bridgev2.Avatar{Remove: true}
	}
	lc.profilesMu.Lock()
	lc.profiles[p.UID] = cachedProfile{info, time.Now().Add(ttl)}
	lc.profilesMu.Unlock()
	return info
}

// avatar identifies images by content. Locket overwrites a fixed storage path, so the
// path alone misses new pictures and the access token alone can change without one.
func (lc *LocketClient) avatar(ctx context.Context, ghost *bridgev2.Ghost, link string) (*bridgev2.Avatar, error) {
	data, err := lc.api.DownloadBytes(ctx, link)
	if err != nil {
		return nil, err
	}
	mime := http.DetectContentType(data)
	if !strings.HasPrefix(mime, "image/") {
		return nil, errors.New("avatar is not an image")
	}
	hash := sha256.Sum256(data)
	avatar := &bridgev2.Avatar{ID: networkid.AvatarID(fmt.Sprintf("%x", hash)), Hash: hash}
	if ghost != nil && ghost.AvatarHash == hash && ghost.AvatarMXC != "" {
		avatar.MXC = ghost.AvatarMXC
		return avatar, nil
	}
	// Hungryserv rejects uploads from ghosts, so upload as the bot.
	avatar.MXC, _, err = lc.connector.br.Bot.UploadMedia(ctx, "", data, "avatar."+strings.TrimPrefix(mime, "image/"), mime)
	if err != nil {
		return nil, err
	}
	if avatar.MXC == "" {
		return nil, errors.New("empty Matrix avatar upload")
	}
	return avatar, nil
}

// syncOwnerProfile updates the owner's ghost and the account details Beeper shows in
// settings. Failures are logged and never affect the connection.
func (lc *LocketClient) syncOwnerProfile(ctx context.Context) bool {
	ctx, cancel := context.WithTimeout(ctx, ownerSyncTimeout)
	defer cancel()
	login := lc.userLogin
	p, err := lc.api.GetMyProfile(ctx)
	if err != nil {
		login.Log.Err(err).Msg("Failed to fetch own Locket profile")
		return false
	}
	ghost, err := lc.connector.br.GetGhostByID(ctx, networkid.UserID(lc.self))
	if err != nil {
		login.Log.Err(err).Msg("Failed to get own Locket ghost")
		ghost = nil
	}
	info := lc.userInfo(ctx, ghost, p)
	if ghost != nil {
		ghost.UpdateInfo(ctx, info)
	}

	lc.saveMu.Lock()
	defer lc.saveMu.Unlock()
	remote := status.RemoteProfile{Name: *info.Name, Username: p.Username, Email: p.Email, Avatar: login.RemoteProfile.Avatar}
	if p.Partial && remote.Email == "" {
		remote.Email = login.RemoteProfile.Email
	}
	if info.Avatar != nil {
		remote.Avatar = info.Avatar.MXC
	}
	if login.RemoteName != remote.Name || login.RemoteProfile != remote {
		login.RemoteName, login.RemoteProfile = remote.Name, remote
		if err = login.Save(ctx); err != nil {
			login.Log.Err(err).Msg("Failed to save own Locket profile")
			return false
		}
	}
	lc.syncBroadcastAvatar(ctx, info.Avatar)
	return ghost != nil && !p.Partial && info.Avatar != nil
}

// syncBroadcastAvatar shows the owner's picture on the broadcast room.
func (lc *LocketClient) syncBroadcastAvatar(ctx context.Context, avatar *bridgev2.Avatar) {
	portal, err := lc.connector.br.GetExistingPortalByKey(ctx, lc.key(BroadcastPortalID))
	if err != nil {
		lc.userLogin.Log.Err(err).Msg("Failed to get broadcast room to update its avatar")
		return
	}
	if avatar == nil || portal == nil || portal.MXID == "" || portal.AvatarID == avatar.ID {
		return
	}
	lc.userLogin.QueueRemoteEvent(&simplevent.ChatResync{
		EventMeta: simplevent.EventMeta{Type: bridgev2.RemoteEventChatResync, PortalKey: portal.PortalKey},
		ChatInfo:  &bridgev2.ChatInfo{Avatar: avatar, ExcludeChangesFromTimeline: true},
	})
}
