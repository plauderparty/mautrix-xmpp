package main

import (
	"strings"

	"maunium.net/go/mautrix/bridgev2/matrix/mxmain"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/connector"
	_ "github.com/mautrix-xmpp/mautrix-xmpp/src/internal/logsafe"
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
	m.PostInit = func() {
		// bridgev2 resolves the default bot avatar before the connector has
		// uploaded the network icon, leaving appservice.bot.avatar empty on
		// both new and existing installations. Let the connector manage the
		// bot profile only in that case; custom avatars and "remove" win.
		c.SetManageBotAvatar(m.Config.AppService.Bot.Avatar == "")
		// Install the command wrapper only after mxmain has registered its own
		// handlers on the concrete *commands.Processor.
		c.InstallCommandHooks()
	}
	m.Run()
}
