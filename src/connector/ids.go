package connector

import (
	"errors"
	"strings"

	"maunium.net/go/mautrix/bridgev2/networkid"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/messaging"
)

func portalKey(loginID networkid.UserLoginID, chat messaging.Chat) networkid.PortalKey {
	return networkid.PortalKey{ID: networkid.PortalID(chat.PortalID()), Receiver: loginID}
}

func parsePortalID(id networkid.PortalID) (messaging.Chat, error) {
	raw := string(id)
	kind, peer, ok := strings.Cut(raw, ":")
	if !ok || peer == "" {
		return messaging.Chat{}, errors.New("invalid XMPP portal ID")
	}
	jid, err := identity.ParseJID(peer)
	if err != nil {
		return messaging.Chat{}, errors.New("invalid JID in portal ID")
	}
	switch kind {
	case "dm":
		if jid.Local == "" {
			return messaging.Chat{}, errors.New("direct portal peer requires a localpart")
		}
		return messaging.DirectChat(jid), nil
	case "muc":
		if jid.Local == "" {
			return messaging.Chat{}, errors.New("MUC portal peer requires a localpart")
		}
		return messaging.GroupChat(jid), nil
	default:
		return messaging.Chat{}, errors.New("unknown XMPP portal kind")
	}
}

func parseChatJID(input string) (identity.JID, error) {
	jid, err := identity.ParseJID(strings.TrimSpace(input))
	if err != nil {
		return identity.JID{}, err
	}
	if jid.Local == "" || !jid.IsBare() {
		return identity.JID{}, errors.New("expected a bare user JID such as alice@example.org")
	}
	return jid, nil
}
