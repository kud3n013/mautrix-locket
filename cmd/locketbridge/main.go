package main

import (
	"github.com/youruser/locketbridge/pkg/connector"
	"maunium.net/go/mautrix/bridgev2/matrix/mxmain"
)

var (
	Tag       = "unknown"
	Commit    = "unknown"
	BuildTime = "unknown"
)

func main() {
	m := mxmain.BridgeMain{
		Name:        "locketbridge",
		Description: "A Matrix-Locket bridge built on mautrix bridgev2",
		URL:         "https://github.com/youruser/locketbridge",
		Version:     "0.1.0",
		Connector:   &connector.LocketConnector{},
	}
	m.InitVersion(Tag, Commit, BuildTime)
	m.Run()
}
