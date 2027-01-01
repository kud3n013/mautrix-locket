#!/bin/sh
set -eu
cd "$(dirname "$0")"
commit=$(git rev-parse --verify HEAD 2>/dev/null || echo unknown)
built=$(date -u +%FT%TZ)
go build -ldflags "-X main.Commit=$commit -X main.BuildTime=$built" -o mautrix-locket ./cmd/mautrix-locket
go build -o locketctl ./cmd/locketctl
