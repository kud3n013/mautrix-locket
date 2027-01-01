package connector

import (
	"context"
	"errors"
	"time"

	"go.mau.fi/mautrix-locket/pkg/locket"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/commands"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/bridgev2/simplevent"
)

// Limits how long listing the chats may delay connecting.
const chatSyncTimeout = 30 * time.Second

// SyncAll brings everything up to date, on connect and on the sync command. Chat
// history and friends' profiles continue in the background after it returns. The
// error is about the moment feed. Other failures are logged.
func (lc *LocketClient) SyncAll(ctx context.Context) error {
	// DMs and Broadcast are created concurrently and share the owner's
	// ghost. Initialize it before either room starts reading its profile.
	owner, err := lc.connector.br.GetGhostByID(ctx, networkid.UserID(lc.self))
	if err != nil {
		return err
	}
	owner.UpdateInfoIfNecessary(ctx, lc.userLogin, bridgev2.RemoteEventChatResync)
	// Before the feed: a bridged moment would hide older missed DMs from backfill.
	chatCtx, cancel := context.WithTimeout(ctx, chatSyncTimeout)
	err = lc.syncChats(chatCtx)
	cancel()
	if err != nil && ctx.Err() == nil {
		lc.userLogin.Log.Err(err).Msg("Failed to sync Locket chats")
	}
	lc.syncMu.Lock()
	lc.nextOwnerSync = time.Time{}
	lc.syncMu.Unlock()
	if err := lc.syncMoments(ctx); err != nil {
		return err
	}
	select {
	case lc.wakeArchive <- struct{}{}:
	default:
	}
	select {
	case lc.wakeFriends <- struct{}{}:
	default:
	}
	return nil
}

// syncMoments polls the feed, then refreshes what depends on it.
func (lc *LocketClient) syncMoments(ctx context.Context) error {
	lc.syncMu.Lock()
	defer lc.syncMu.Unlock()
	err := lc.syncOnce(ctx)
	if errors.Is(err, errDeliveryPending) {
		// Locket itself works, so this isn't a connection problem.
		lc.userLogin.Log.Warn().Err(err).Msg("Will finish the Locket feed sync on the next poll")
	} else if err != nil {
		return err
	}
	// Runs before the connected state, which carries the profile to Beeper.
	if now := time.Now(); !now.Before(lc.nextOwnerSync) {
		lc.nextOwnerSync = now.Add(ownerSyncRetry)
		if lc.syncOwnerProfile(ctx) {
			lc.nextOwnerSync = now.Add(ownerSyncInterval)
		}
	}
	lc.syncReactions(ctx)
	return nil
}

// syncChats queues a resync of every DM conversation and existing room. That
// creates missing DM rooms and fetches messages sent while the bridge was down.
func (lc *LocketClient) syncChats(ctx context.Context) error {
	chats, err := lc.api.ListChats(ctx)
	if err != nil {
		return err
	}
	portals, err := lc.connector.br.GetAllPortalsWithMXID(ctx)
	if err != nil {
		return err
	}
	rooms := map[networkid.PortalID]bool{}
	for _, p := range portals {
		if p.Receiver == lc.userLogin.ID && p.ID != FeedPortalID {
			rooms[p.ID] = true
		}
	}
	existing := len(rooms)
	// Without backfill, new rooms would stay empty.
	create := lc.connector.br.Config.Backfill.Enabled
	queued := 0
	for _, chat := range chats {
		room := networkid.PortalID(chat.PeerUID)
		if !lc.validPeer(chat.PeerUID) || !create && !rooms[room] {
			continue
		}
		delete(rooms, room)
		queued++
		lc.queueChatResync(room, create, chat, func(latest *database.Message) bool {
			return latest == nil || chat.LastMessageTime.IsZero() || chat.LastMessageTime.After(latest.Timestamp)
		})
	}
	// The broadcast room and DMs with only moments. The feed delivers new
	// moments there, so this only fills empty rooms and sets up older history.
	for room := range rooms {
		lc.queueChatResync(room, false, nil, func(latest *database.Message) bool { return latest == nil })
	}
	lc.chatsSynced.Store(true)
	lc.userLogin.Log.Info().Int("chats", len(chats)).Int("queued_chats", queued).Int("existing_rooms", existing).Msg("Queued Locket chat sync")
	return nil
}

func (lc *LocketClient) queueChatResync(room networkid.PortalID, create bool, bundle any, needsBackfill func(latest *database.Message) bool) {
	lc.userLogin.QueueRemoteEvent(&simplevent.ChatResync{
		EventMeta:       simplevent.EventMeta{Type: bridgev2.RemoteEventChatResync, PortalKey: lc.key(room), CreatePortal: create},
		GetChatInfoFunc: lc.GetChatInfo,
		CheckNeedsBackfillFunc: func(_ context.Context, latest *database.Message) (bool, error) {
			return needsBackfill(latest), nil
		},
		BundledBackfillData: bundle,
	})
}

// forgetProfiles makes the next sync look for changed names and pictures.
func (lc *LocketClient) forgetProfiles() {
	lc.api.ForgetFriends()
	lc.profilesMu.Lock()
	defer lc.profilesMu.Unlock()
	clear(lc.profiles)
}

var commandSync = &commands.FullHandler{
	Func: func(ce *commands.Event) {
		for _, login := range ce.User.GetUserLogins() {
			lc, ok := login.Client.(*LocketClient)
			if !ok || !lc.IsLoggedIn() {
				ce.Reply("Your Locket login has expired. Log in again first.")
				continue
			}
			lc.forgetProfiles()
			if err := lc.SyncAll(ce.Ctx); err != nil {
				login.Log.Err(err).Msg("Manual Locket sync failed")
				ce.Reply("Locket sync failed: %v", err)
				continue
			}
			ce.Reply("Locket is synced. Chat history and friends' profiles may take a few more minutes.")
		}
	},
	Name:          "sync",
	Help:          commands.HelpMeta{Section: commands.HelpSectionChats, Description: "Sync your Locket chats, moments, reactions and friends now"},
	RequiresLogin: true,
}

var _ bridgev2.BackfillingNetworkAPIWithLimits = (*LocketClient)(nil)

// transient reports whether the same Locket request may work later.
func transient(err error) bool {
	var he *locket.HTTPError
	if errors.As(err, &he) {
		return he.Status == 408 || he.Status == 429 || he.Status >= 500
	}
	return !errors.Is(err, locket.ErrUnusableMedia) && !errors.Is(err, bridgev2.ErrMediaTooLarge)
}

var retryDelay = 2 * time.Second

// retry makes up to three attempts.
func retry[T any](ctx context.Context, fn func() (T, error)) (T, error) {
	for attempt := 1; ; attempt++ {
		v, err := fn()
		if err == nil || attempt == 3 || !transient(err) {
			return v, err
		}
		select {
		case <-ctx.Done():
			return v, ctx.Err()
		case <-time.After(time.Duration(attempt) * retryDelay):
		}
	}
}
