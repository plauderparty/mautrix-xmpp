package nick

import (
	"testing"

	xmppwire "github.com/mautrix-xmpp/mautrix-xmpp/src/xmpp/wire"
)

func TestDecodePresenceRequiresNickNamespace(t *testing.T) {
	presence := xmppwire.New(xmppwire.NSClient, "presence")
	presence.Add(xmppwire.WithText(NS, "nick", "Alice"))
	if got := DecodePresence(presence); got != "Alice" {
		t.Fatalf("nickname = %q", got)
	}
	wrong := xmppwire.New(xmppwire.NSClient, "presence")
	wrong.Add(xmppwire.WithText("urn:example:other", "nick", "Mallory"))
	if got := DecodePresence(wrong); got != "" {
		t.Fatalf("wrong-namespace nickname = %q", got)
	}
	complex := xmppwire.New(xmppwire.NSClient, "presence")
	nick := xmppwire.New(NS, "nick")
	nick.Add(xmppwire.WithText(NS, "span", "Nested"))
	complex.Add(nick)
	if got := DecodePresence(complex); got != "" {
		t.Fatalf("nested nickname accepted: %q", got)
	}
}
