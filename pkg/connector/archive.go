package connector

import (
	"context"
	"errors"
	"slices"
	"time"

	"go.mau.fi/mautrix-locket/pkg/locket"
	"golang.org/x/sync/errgroup"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/networkid"
)

// The archive spans every room. A room's oldest DM isn't a usable cursor:
// moments can also belong between messages already in Beeper.
type archiveProgress struct {
	Newest  locket.HistoryPosition `json:"newest"`
	Oldest  locket.HistoryPosition `json:"oldest"`
	Pages   int                    `json:"pages"`
	Entries int                    `json:"entries"`
	Done    bool                   `json:"done"`
}

func (lc *LocketClient) saveArchive(ctx context.Context, progress archiveProgress) error {
	lc.saveMu.Lock()
	defer lc.saveMu.Unlock()
	meta := lc.userLogin.Metadata.(*UserLoginMetadata)
	prev := meta.Archive
	meta.Archive = progress
	if err := lc.userLogin.Save(ctx); err != nil {
		meta.Archive = prev
		return err
	}
	return nil
}

var errChatPending = errors.New("waiting for Locket chat backfill")

func (lc *LocketClient) archiveLoop(ctx context.Context) {
	br := lc.connector.br
	cfg := &br.Config.Backfill
	if !cfg.Enabled || !cfg.Queue.Enabled || !br.Matrix.GetCapabilities().BatchSending {
		return
	}
	limit := cfg.Queue.GetOverride("moments", "dm")
	if limit == 0 || cfg.Queue.BatchSize <= 0 {
		return
	}
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
			return
		case <-lc.wakeArchive:
		}
		for ctx.Err() == nil {
			err := lc.syncArchive(ctx, min(cfg.Queue.BatchSize, 250), limit, time.Duration(cfg.Queue.BatchDelay)*time.Second)
			if err == nil || ctx.Err() != nil {
				break
			}
			wait := time.Minute
			if errors.Is(err, errChatPending) {
				wait = 10 * time.Second
				lc.userLogin.Log.Info().Msg("Waiting for DM backfill before importing Locket archive")
			} else {
				lc.userLogin.Log.Warn().Err(err).Msg("Will retry Locket archive from the last saved page")
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(wait):
			case <-lc.wakeArchive:
			}
		}
	}
}

func archivePosition(m locket.Moment) locket.HistoryPosition {
	return locket.HistoryPosition{Time: m.CreatedAt, ID: m.ID}
}

func (lc *LocketClient) syncArchive(ctx context.Context, size, limit int, delay time.Duration) error {
	progress := lc.userLogin.Metadata.(*UserLoginMetadata).Archive
	// On reconnect, first fill any gap above the previous newest post. Advance
	// that boundary only after the entire gap has made it to Matrix.
	checkingHead := progress.Newest.ID != ""
	var cursor, head locket.HistoryPosition
	for checkingHead || !progress.Done && (limit < 0 || progress.Pages < limit) {
		page, err := lc.api.GetArchivePage(ctx, cursor, size)
		if err != nil {
			return err
		}
		last := len(page) < size
		if checkingHead {
			if head.ID == "" && len(page) > 0 {
				head = archivePosition(page[0])
			}
			for i, m := range page {
				if archivePosition(m).Compare(progress.Newest) <= 0 {
					page = page[:i]
					last = true
					break
				}
			}
		}
		if len(page) > 0 {
			if err = lc.importMoments(ctx, page); err != nil {
				return err
			}
			cursor = archivePosition(page[len(page)-1])
		}
		if checkingHead {
			if last {
				checkingHead = false
				if head.Compare(progress.Newest) > 0 {
					progress.Newest = head
					if err = lc.saveArchive(ctx, progress); err != nil {
						return err
					}
				}
				cursor = progress.Oldest
			}
		} else {
			if len(page) > 0 {
				if progress.Newest.ID == "" {
					progress.Newest = archivePosition(page[0])
				}
				progress.Oldest = cursor
				progress.Pages++
				progress.Entries += len(page)
			}
			progress.Done = last && progress.Newest.ID != ""
			if err = lc.saveArchive(ctx, progress); err != nil {
				return err
			}
			lc.userLogin.Log.Info().Int("pages", progress.Pages).Int("entries", progress.Entries).Bool("complete", last).Msg("Saved Locket archive progress")
			if last {
				return nil
			}
		}
		if len(page) > 0 && delay > 0 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(delay):
			}
		}
	}
	return nil
}

type archiveItem struct {
	moment  locket.Moment
	portal  *bridgev2.Portal
	message *bridgev2.BackfillMessage
}

func (lc *LocketClient) importMoments(ctx context.Context, page []locket.Moment) error {
	br := lc.connector.br
	login := lc.userLogin
	portals := map[networkid.PortalID]*bridgev2.Portal{}
	var items []*archiveItem
	for _, m := range slices.Backward(page) {
		room, ok := lc.momentPortal(m)
		if !ok {
			return errors.New("invalid Locket archive author")
		}
		existing, err := br.DB.Message.GetFirstPartByID(ctx, login.ID, networkid.MessageID(m.ID))
		if err != nil {
			return err
		}
		if existing != nil || m.AuthorUID == lc.self && lc.wasPosted(m.ID) {
			continue
		}
		portal := portals[room]
		if portal == nil {
			portal, err = br.GetPortalByKey(ctx, lc.key(room))
			if err != nil {
				return err
			}
			if err = portal.CreateMatrixRoom(ctx, login, nil); err != nil {
				return err
			}
			// Don't move the oldest message past an outstanding DM history page.
			task, err := br.DB.BackfillTask.GetNextForPortal(ctx, portal.PortalKey, false)
			if err != nil {
				return err
			}
			if task != nil && !task.QueueDone {
				return errChatPending
			}
			portals[room] = portal
		}
		items = append(items, &archiveItem{moment: m, portal: portal})
	}
	// Upload concurrently, then insert each room's messages oldest first.
	group, uploadCtx := errgroup.WithContext(ctx)
	group.SetLimit(4)
	for _, item := range items {
		group.Go(func() error {
			if err := uploadCtx.Err(); err != nil {
				return err
			}
			m := item.moment
			converted, err := lc.convertOldMoment(uploadCtx, item.portal, m)
			if err != nil {
				return err
			}
			item.message = &bridgev2.BackfillMessage{ID: networkid.MessageID(m.ID), Timestamp: m.CreatedAt, Sender: lc.sender(m.AuthorUID), ConvertedMessage: converted}
			return nil
		})
	}
	if err := group.Wait(); err != nil {
		return err
	}
	batches := map[*bridgev2.Portal][]*bridgev2.BackfillMessage{}
	for _, item := range items {
		batches[item.portal] = append(batches[item.portal], item.message)
	}
	for portal, batch := range batches {
		// Room creation and live sync may have delivered the same post during upload.
		pending := batch[:0]
		for _, msg := range batch {
			existing, err := br.DB.Message.GetFirstPartByID(ctx, login.ID, msg.ID)
			if err != nil {
				return err
			}
			if existing == nil {
				pending = append(pending, msg)
			}
		}
		if len(pending) == 0 {
			continue
		}
		// The ordinary backward queue drops anything newer than the oldest DM.
		// Use bridgev2's batch sender directly for these interleaved events. A
		// backward batch is silent and leaves existing unread receipts untouched.
		if err := portal.Internal().SendBatch(ctx, login, pending, false, false, false); err != nil {
			return err
		}
		// BatchSend may succeed even when a sender was unavailable or a DB save failed.
		for _, msg := range pending {
			row, err := br.DB.Message.GetFirstPartByID(ctx, login.ID, msg.ID)
			if err != nil {
				return err
			}
			if row == nil || row.HasFakeMXID() {
				return errors.New("Locket archive event was not saved")
			}
		}
	}
	return nil
}
