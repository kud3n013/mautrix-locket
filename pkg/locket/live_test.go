package locket

import (
	"context"
	"os"
	"testing"
	"time"
)

// Read-only smoke test. Never post to a real account from the test suite.
func TestLiveLoginAndFeed(t *testing.T) {
	if os.Getenv("LOCKET_LIVE") != "1" {
		t.Skip("set LOCKET_LIVE=1 for the read-only account test")
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	token := os.Getenv("LOCKET_REFRESH_TOKEN")
	c := NewClient(Session{RefreshToken: token})
	if token == "" {
		if _, err := c.LoginWithEmail(ctx, os.Getenv("LOCKET_EMAIL"), os.Getenv("LOCKET_PASSWORD")); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := c.RefreshSession(ctx); err != nil {
		t.Fatal(err)
	}
	batch, err := c.GetLatestMoments(ctx, "", 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("received %d moments", len(batch.Moments))
	if _, err = c.GetLatestMoments(ctx, batch.SyncToken, batch.LastFetch); err != nil {
		t.Fatal(err)
	}
}

// Reports which own profile fields exist without printing their values.
func TestLiveOwnProfile(t *testing.T) {
	if os.Getenv("LOCKET_LIVE") != "1" {
		t.Skip("set LOCKET_LIVE=1 for the read-only account test")
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	token := os.Getenv("LOCKET_REFRESH_TOKEN")
	c := NewClient(Session{RefreshToken: token})
	if token == "" {
		if _, err := c.LoginWithEmail(ctx, os.Getenv("LOCKET_EMAIL"), os.Getenv("LOCKET_PASSWORD")); err != nil {
			t.Fatal(err)
		}
	}
	p, err := c.GetMyProfile(ctx)
	if err != nil {
		t.Fatal("fetchUserV2 does not serve the own account: ", err)
	}
	if p.Partial {
		t.Error("Firebase accounts:lookup failed")
	}
	t.Logf("name=%t username=%t email=%t avatar=%t", p.FirstName+p.LastName != "", p.Username != "", p.Email != "", p.AvatarURL != "")
	if p.AvatarURL != "" {
		data, err := c.DownloadBytes(ctx, p.AvatarURL)
		if err != nil {
			t.Fatal("avatar download: ", err)
		}
		t.Logf("avatar has %d bytes", len(data))
	}
}

func TestLiveFriends(t *testing.T) {
	if os.Getenv("LOCKET_LIVE") != "1" {
		t.Skip("set LOCKET_LIVE=1 for the read-only account test")
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	token := os.Getenv("LOCKET_REFRESH_TOKEN")
	c := NewClient(Session{RefreshToken: token})
	if token == "" {
		if _, err := c.LoginWithEmail(ctx, os.Getenv("LOCKET_EMAIL"), os.Getenv("LOCKET_PASSWORD")); err != nil {
			t.Fatal(err)
		}
	}
	friends, err := c.GetFriends(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("found %d friends", len(friends))
}
