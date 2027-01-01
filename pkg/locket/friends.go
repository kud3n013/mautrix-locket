package locket

import (
	"context"
	"errors"
	"net/url"
	"slices"
	"sync"
	"time"
)

const (
	friendsTTL      = 12 * time.Minute
	friendsRetryTTL = time.Minute // when some profiles are missing
	friendWorkers   = 6
)

// GetFriends returns the profiles of all accepted friends. Friends whose profile
// can't be fetched are left out. Concurrent callers share one cached fetch.
func (c *Client) GetFriends(ctx context.Context) ([]UserProfile, error) {
	c.friendsMu.Lock()
	defer c.friendsMu.Unlock()
	if time.Now().Before(c.friendsExpire) {
		return slices.Clone(c.friends), nil
	}
	s, err := c.valid(ctx, "")
	if err != nil {
		return nil, err
	}
	path := "users/" + s.UID + "/friends"
	var uids []string
	for q := (url.Values{"pageSize": {"200"}}); ; {
		p, err := c.list(ctx, path, q)
		if err != nil {
			return nil, err
		}
		for _, d := range p.Documents {
			if uid := d.id(path); uid != "" && uid != s.UID {
				uids = append(uids, uid)
			}
		}
		if p.NextPageToken == "" {
			break
		}
		q.Set("pageToken", p.NextPageToken)
	}

	profiles, errs := make([]*UserProfile, len(uids)), make([]error, len(uids))
	slots := make(chan struct{}, friendWorkers)
	var wg sync.WaitGroup
	for i, uid := range uids {
		slots <- struct{}{}
		wg.Go(func() {
			defer func() { <-slots }()
			profiles[i], errs[i] = c.GetProfile(ctx, uid)
		})
	}
	wg.Wait()
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	friends := make([]UserProfile, 0, len(uids))
	for _, p := range profiles {
		if p != nil {
			friends = append(friends, *p)
		}
	}
	ttl := friendsTTL
	if len(friends) < len(uids) {
		if len(friends) == 0 {
			return nil, errors.Join(errs[0], errors.New("no friend profile could be fetched"))
		}
		ttl = friendsRetryTTL
	}
	c.friends, c.friendsExpire = friends, time.Now().Add(ttl)
	return slices.Clone(friends), nil
}
