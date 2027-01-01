package connector

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"go.mau.fi/mautrix-locket/pkg/locket"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/bridgev2/status"
)

type LocketClient struct {
	connector *LocketConnector
	userLogin *bridgev2.UserLogin
	api       *locket.Client
	self      string
	invalid   atomic.Bool
	lifecycle sync.Mutex
	cancel    context.CancelFunc
	done      chan struct{}
	saveMu    sync.Mutex
	// Held while a moment is being posted, so that a poll can't mistake it for
	// one sent from the phone before its ID is known.
	postMu     sync.Mutex
	posted     map[string]bool
	profilesMu sync.Mutex
	profiles   map[string]cachedProfile

	syncMu        sync.Mutex // one feed sync at a time
	nextOwnerSync time.Time  // under syncMu
	chatsSynced   atomic.Bool
	wakeArchive   chan struct{}
	wakeFriends   chan struct{}
	backfillSlots chan struct{}
}

var (
	_ bridgev2.NetworkAPI                    = (*LocketClient)(nil)
	_ bridgev2.ReactionHandlingNetworkAPI    = (*LocketClient)(nil)
	_ bridgev2.RedactionHandlingNetworkAPI   = (*LocketClient)(nil)
	_ bridgev2.IdentifierResolvingNetworkAPI = (*LocketClient)(nil)
)

func newClient(connector *LocketConnector, login *bridgev2.UserLogin, s locket.Session) *LocketClient {
	lc := &LocketClient{connector: connector, userLogin: login, self: s.UID, api: locket.NewClient(s), posted: map[string]bool{}, profiles: map[string]cachedProfile{},
		wakeArchive: make(chan struct{}, 1), wakeFriends: make(chan struct{}, 1), backfillSlots: make(chan struct{}, backfillWorkers)}
	lc.api.OnRefresh = func(ctx context.Context, s locket.Session) error {
		lc.saveMu.Lock()
		defer lc.saveMu.Unlock()
		meta := login.Metadata.(*UserLoginMetadata)
		previous := meta.RefreshToken
		meta.RefreshToken = s.RefreshToken
		if err := login.Save(ctx); err != nil {
			meta.RefreshToken = previous
			return err
		}
		return nil
	}
	return lc
}

func (lc *LocketClient) Connect(ctx context.Context) {
	lc.lifecycle.Lock()
	defer lc.lifecycle.Unlock()
	if lc.cancel != nil {
		lc.cancel()
		<-lc.done
	}
	run, cancel := context.WithCancel(lc.connector.br.BackgroundCtx)
	lc.cancel = cancel
	lc.done = make(chan struct{})
	go func() {
		defer close(lc.done)
		lc.run(run)
	}()
}

func (lc *LocketClient) run(ctx context.Context) {
	login := lc.userLogin
	interval := time.Duration(lc.connector.Config.PollIntervalSeconds) * time.Second
	if interval < 30*time.Second {
		interval = 45 * time.Second
	}
	login.BridgeState.Send(status.BridgeState{StateEvent: status.StateConnecting})
	// DMs sent from here on are delivered live, and older ones by backfill. The
	// overlap covers clock differences. Duplicates are dropped by message ID.
	chatStart := time.Now().Add(-time.Minute)
	lc.chatsSynced.Store(false)
	started := false
	var wg sync.WaitGroup
	defer wg.Wait()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	for ctx.Err() == nil {
		var err error
		if started {
			err = lc.syncMoments(ctx)
		} else {
			err = lc.SyncAll(ctx)
		}
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			var he *locket.HTTPError
			if errors.As(err, &he) && (he.Code == "INVALID_REFRESH_TOKEN" || he.Code == "USER_DISABLED" || he.Code == "TOKEN_EXPIRED" || he.Code == "USER_NOT_FOUND") {
				lc.invalid.Store(true)
				login.BridgeState.Send(status.BridgeState{StateEvent: status.StateBadCredentials, Error: "locket-bad-credentials", Message: err.Error()})
				return
			}
			login.Log.Err(err).Msg("Locket feed sync failed")
			login.BridgeState.Send(status.BridgeState{StateEvent: status.StateTransientDisconnect, Error: "locket-sync-failed"})
		} else {
			lc.invalid.Store(false)
			login.BridgeState.Send(status.BridgeState{StateEvent: status.StateConnected})
			if !started {
				started = true
				wg.Go(func() { lc.syncFriendGhostsLoop(ctx) })
				wg.Go(func() { lc.archiveLoop(ctx) })
				wg.Go(func() {
					report := func(err error) { login.Log.Warn().Err(err).Msg("Locket chat interrupted") }
					for ctx.Err() == nil {
						// Live DMs would hide a gap before them from backfill, so catch up first.
						err := error(nil)
						if !lc.chatsSynced.Load() {
							err = lc.syncChats(ctx)
						}
						if err == nil {
							err = lc.api.WatchChat(ctx, chatStart, lc.queueChat, report)
						}
						if err != nil && ctx.Err() == nil {
							report(err)
						}
						select {
						case <-ctx.Done():
							return
						case <-time.After(interval):
						}
					}
				})
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(interval):
		}
	}
}

func (lc *LocketClient) Disconnect() {
	lc.lifecycle.Lock()
	defer lc.lifecycle.Unlock()
	if lc.cancel != nil {
		lc.cancel()
		<-lc.done
		lc.cancel = nil
	}
}

func (lc *LocketClient) IsLoggedIn() bool                 { return !lc.invalid.Load() }
func (lc *LocketClient) LogoutRemote(ctx context.Context) { lc.Disconnect(); lc.invalid.Store(true) }
func (lc *LocketClient) IsThisUser(ctx context.Context, id networkid.UserID) bool {
	return string(id) == lc.self
}

func (lc *LocketClient) key(id networkid.PortalID) networkid.PortalKey {
	return networkid.PortalKey{ID: id, Receiver: lc.userLogin.ID}
}

// validPeer rejects IDs that can't be a friend's DM room.
func (lc *LocketClient) validPeer(uid string) bool {
	return locket.ValidID(uid) && uid != lc.self && uid != string(FeedPortalID) && uid != string(BroadcastPortalID)
}

func (lc *LocketClient) sender(uid string) bridgev2.EventSender {
	s := bridgev2.EventSender{Sender: networkid.UserID(uid), IsFromMe: uid == lc.self}
	if s.IsFromMe {
		s.SenderLogin = lc.userLogin.ID
	}
	return s
}
