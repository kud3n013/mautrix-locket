package main

import (
	"strings"
	"testing"
)

func TestNoImplicitBroadcast(t *testing.T) {
	for _, args := range [][]string{{"post-image", "photo.jpg"}, {"post-image", "--all", "--to", "friend", "photo.jpg"}} {
		if err := run(t.Context(), args); err == nil || !strings.Contains(err.Error(), "choose exactly one") {
			t.Error("missing or ambiguous audience", err)
		}
	}
}
