package main

import (
	"strings"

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
	// progver only treats a tag as a release when it matches the base version.
	// Release builds inject their full version as Tag, so use it as the base too.
	if Tag != "" && Tag != "dev" {
		m.Version = strings.TrimPrefix(Tag, "v")
	}
	m.InitVersion(Tag, Commit, BuildTime)
	m.Run()
}
