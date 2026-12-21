package connector

import (
	"errors"
	"net/url"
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
	if kind == "pm" {
		roomRaw, occRaw, ok := strings.Cut(peer, "/")
		if !ok || roomRaw == "" || occRaw == "" {
			return messaging.Chat{}, errors.New("invalid private-message portal ID")
		}
		jid, err := identity.ParseJID(roomRaw)
		if err != nil || jid.Local == "" || !jid.IsBare() {
			return messaging.Chat{}, errors.New("invalid room JID in private-message portal ID")
		}
		occ, err := url.PathUnescape(occRaw)
		if err != nil || occ == "" || len(occ) > 512 {
			return messaging.Chat{}, errors.New("invalid occupant in private-message portal ID")
		}
		return messaging.PrivateChat(jid, occ), nil
	}
	jid, err := identity.ParseJID(peer)
	if err != nil {
		return messaging.Chat{}, errors.New("invalid JID in portal ID")
	}
	switch kind {
	case "dm":
		if jid.Local == "" || !jid.IsBare() {
			return messaging.Chat{}, errors.New("direct portal peer requires a bare JID")
		}
		return messaging.DirectChat(jid), nil
	case "muc":
		if jid.Local == "" || !jid.IsBare() {
			return messaging.Chat{}, errors.New("MUC portal peer requires a bare room JID")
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
