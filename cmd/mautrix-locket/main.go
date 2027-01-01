package main

import (
	"go.mau.fi/mautrix-locket/pkg/connector"
	"maunium.net/go/mautrix/bridgev2/matrix/mxmain"
)

var (
	Tag       = "unknown"
	Commit    = "unknown"
	BuildTime = "unknown"
)

func main() {
	m := mxmain.BridgeMain{
		Name:        "mautrix-locket",
		Description: "A Matrix-Locket puppeting bridge.",
		Version:     "0.1.0",
		Connector:   &connector.LocketConnector{},
	}
	m.InitVersion(Tag, Commit, BuildTime)
	m.Run()
}
