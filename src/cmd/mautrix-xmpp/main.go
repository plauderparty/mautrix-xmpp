package main

import (
	"maunium.net/go/mautrix/bridgev2/matrix/mxmain"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/connector"
)

var (
	Tag       = "dev"
	Commit    = "unknown"
	BuildTime = "unknown"
)

var c = &connector.Connector{}

var m = mxmain.BridgeMain{
	Name:        "mautrix-xmpp",
	Description: "A Matrix-XMPP double-puppeting bridge",
	URL:         "https://github.com/mautrix-xmpp/mautrix-xmpp",
	Version:     "0.1.0",
	Connector:   c,
}

func main() {
	m.InitVersion(Tag, Commit, BuildTime)
	m.Run()
}
