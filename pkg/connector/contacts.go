package connector

import (
	"context"
	"errors"
	"strings"
	"sync"
	"time"

	"go.mau.fi/mautrix-locket/pkg/locket"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/networkid"
)

const (
	friendSyncWorkers = 4
	friendSyncRetry   = 5 * time.Minute
)

var _ bridgev2.ContactListingNetworkAPI = (*LocketClient)(nil)

// ResolveIdentifier accepts a username or UID, bare or with one of the prefixes
// "@", "locket-username:", "locket:" and "uid:".
func (lc *LocketClient) ResolveIdentifier(ctx context.Context, identifier string, createChat bool) (*bridgev2.ResolveIdentifierResponse, error) {
	p, err := lc.findUser(ctx, strings.TrimSpace(identifier))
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
	resp := &bridgev2.ResolveIdentifierResponse{Ghost: ghost, UserID: uid, UserInfo: lc.cachedUserInfo(ctx, ghost, p)}
	if createChat {
		resp.Chat = &bridgev2.CreateChatResponse{PortalKey: lc.key(networkid.PortalID(uid))}
	}
	return resp, nil
}

func (lc *LocketClient) findUser(ctx context.Context, query string) (*locket.UserProfile, error) {
	for _, prefix := range []string{"locket:", "uid:"} {
		if uid, ok := strings.CutPrefix(query, prefix); ok {
			return lc.api.GetProfile(ctx, uid)
		}
	}
	name, isName := strings.CutPrefix(query, "locket-username:")
	if !isName {
		name, isName = strings.CutPrefix(query, "@")
	}
	if name == "" {
		return nil, errors.New("empty Locket username or UID")
	}
	// Friends resolve without the public invite page, which not everyone has.
	friends, err := lc.api.GetFriends(ctx)
	if err != nil {
		lc.userLogin.Log.Warn().Err(err).Msg("Failed to get Locket friends to resolve a user")
	}
	for _, f := range friends {
		if strings.EqualFold(f.Username, name) || !isName && f.UID == name {
			return &f, nil
		}
	}
	// Firebase UIDs have 28 characters. Try the likelier kind first.
	first, second := lc.api.GetProfileByUsername, lc.api.GetProfile
	if isName {
		return first(ctx, name)
	}
	if len(name) >= 28 {
		first, second = second, first
	}
	p, err := first(ctx, name)
	if err != nil && ctx.Err() == nil {
		if other, otherErr := second(ctx, name); otherErr == nil {
			return other, nil
		}
	}
	return p, err
}

// GetContactList never transfers avatars, so that the contact picker opens
// quickly. The pictures come from ghosts that syncFriendGhosts has filled.
func (lc *LocketClient) GetContactList(ctx context.Context) ([]*bridgev2.ResolveIdentifierResponse, error) {
	friends, err := lc.api.GetFriends(ctx)
	if err != nil {
		return nil, err
	}
	contacts := make([]*bridgev2.ResolveIdentifierResponse, 0, len(friends))
	for _, f := range friends {
		if !lc.validPeer(f.UID) {
			continue
		}
		uid := networkid.UserID(f.UID)
		ghost, err := lc.connector.br.GetGhostByID(ctx, uid)
		if err != nil {
			return nil, err
		}
		contacts = append(contacts, &bridgev2.ResolveIdentifierResponse{
			Ghost: ghost, UserID: uid, UserInfo: basicUserInfo(&f),
			// Only used to find an existing room here.
			Chat: &bridgev2.CreateChatResponse{PortalKey: lc.key(networkid.PortalID(uid))},
		})
	}
	return contacts, nil
}

// syncFriendGhosts fills the names and avatars of all friends without creating
// rooms. Unchanged pictures are downloaded once per start and never re-uploaded.
func (lc *LocketClient) syncFriendGhosts(ctx context.Context) error {
	friends, err := lc.api.GetFriends(ctx)
	if err != nil {
		return err
	}
	slots := make(chan struct{}, friendSyncWorkers)
	var wg sync.WaitGroup
	defer wg.Wait()
	for _, f := range friends {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if !lc.validPeer(f.UID) {
			continue
		}
		slots <- struct{}{}
		wg.Go(func() {
			defer func() { <-slots }()
			ghost, err := lc.connector.br.GetGhostByID(ctx, networkid.UserID(f.UID))
			if err != nil {
				lc.userLogin.Log.Err(err).Str("locket_uid", f.UID).Msg("Failed to get friend's ghost")
				return
			}
			info := lc.cachedUserInfo(ctx, ghost, &f)
			if ctx.Err() == nil {
				ghost.UpdateInfo(ctx, info)
			}
		})
	}
	return nil
}

// syncFriendGhostsLoop runs syncFriendGhosts each time SyncAll asks for it.
func (lc *LocketClient) syncFriendGhostsLoop(ctx context.Context) {
	ctx = lc.userLogin.Log.WithContext(ctx)
	var retry <-chan time.Time
	for {
		select {
		case <-ctx.Done():
			return
		case <-lc.wakeFriends:
		case <-retry:
		}
		retry = nil
		if err := lc.syncFriendGhosts(ctx); err != nil && ctx.Err() == nil {
			lc.userLogin.Log.Warn().Err(err).Msg("Failed to sync Locket friends, will retry")
			retry = time.After(friendSyncRetry)
		}
	}
}
