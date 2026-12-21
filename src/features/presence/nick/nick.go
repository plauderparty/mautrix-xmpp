// Package nick decodes the XEP-0172 user nickname extension from presence.
package nick

import xmppwire "github.com/mautrix-xmpp/mautrix-xmpp/src/xmpp/wire"

// NS is the XEP-0172 user nickname namespace.
const NS = "http://jabber.org/protocol/nick"

// DecodePresence returns the text of the first XEP-0172 nickname child of a
// presence stanza. An element with child elements is ignored because the
// nickname extension is text-only.
func DecodePresence(stanza *xmppwire.Element) string {
	if stanza == nil || stanza.Name.Local != "presence" {
		return ""
	}
	child := stanza.Child(NS, "nick")
	if child == nil || len(child.Children) != 0 {
		return ""
	}
	return child.Text
}
