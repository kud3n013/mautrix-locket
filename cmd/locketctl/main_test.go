package main

import (
	"fmt"
	"strings"
	"testing"

	"go.mau.fi/mautrix-locket/pkg/locket"
)

func TestNoImplicitBroadcast(t *testing.T) {
	for _, args := range [][]string{{"post-image", "photo.jpg"}, {"post-image", "--all", "--to", "friend", "photo.jpg"}} {
		if err := run(t.Context(), args); err == nil || !strings.Contains(err.Error(), "choose exactly one") {
			t.Error("missing or ambiguous audience", err)
		}
	}
}

func TestDescribeShowsExactRejection(t *testing.T) {
	got := describe(fmt.Errorf("postMomentV2: %w", &locket.HTTPError{Status: 401, Code: "App Check rejected", Body: `{"error":"x"}`}))
	if !strings.Contains(got, "postMomentV2") || !strings.Contains(got, "status: 401\nbody: {\"error\":\"x\"}") {
		t.Fatal(got)
	}
}
