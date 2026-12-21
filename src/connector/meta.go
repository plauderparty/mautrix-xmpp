package connector

import (
	"maunium.net/go/mautrix/bridgev2/database"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/messaging"
)

// UserLoginMetadata is persisted by bridgev2. Password is a versioned
// AES-GCM ciphertext from the security package, bound to the account JID.
type UserLoginMetadata struct {
	Password string `json:"password"`
	// LifecycleID changes whenever a login is created from scratch. Durable
	// cleanup jobs use it to avoid acting on a newer login for the same account.
	LifecycleID string `json:"lifecycle_id,omitempty"`
	// MUCNick is the nickname used when joining group chat rooms. It is
	// chosen at login and defaults to the account's localpart.
	MUCNick string `json:"muc_nick,omitempty"`
}

// PortalMetadata records connector-owned portal state that bridgev2 does not
// model itself.
type PortalMetadata struct {
	// CustomName is set when the Matrix user explicitly renamed a direct chat.
	// Automatic contact-name updates leave the custom name untouched.
	CustomName bool `json:"custom_name,omitempty"`
}

// MessageMetadata remembers the XMPP stanza IDs and author address used to
// address a bridged message for replies, edits, reactions and retractions.
type MessageMetadata struct {
	RemoteID string `json:"remote_id,omitempty"`
	OriginID string `json:"origin_id,omitempty"`
	// StanzaIDs keeps server-assigned XEP-0359 IDs so group replies can cite
	// the room-issued stanza-id required by XEP-0461.
	StanzaIDs []messaging.StanzaID `json:"stanza_ids,omitempty"`
	// AuthorJID is the Protocol address used as XEP-0461's reply "to" target.
	AuthorJID string `json:"author_jid,omitempty"`
}

func (m *MessageMetadata) CopyFrom(other any) {
	if o, ok := other.(*MessageMetadata); ok && o != nil {
		if o.RemoteID != "" {
			m.RemoteID = o.RemoteID
		}
		if o.OriginID != "" {
			m.OriginID = o.OriginID
		}
		if len(o.StanzaIDs) > 0 {
			m.StanzaIDs = mergeStanzaIDs(m.StanzaIDs, o.StanzaIDs)
		}
		if o.AuthorJID != "" {
			m.AuthorJID = o.AuthorJID
		}
	}
}

func mergeStanzaIDs(existing, added []messaging.StanzaID) []messaging.StanzaID {
	out := make([]messaging.StanzaID, 0, min(len(existing)+len(added), messaging.MaxStanzaIDs))
	seen := make(map[messaging.StanzaID]struct{}, len(existing)+len(added))
	for _, list := range [][]messaging.StanzaID{existing, added} {
		for _, sid := range list {
			if sid.ID == "" || sid.By == "" || len(out) >= messaging.MaxStanzaIDs {
				continue
			}
			if _, duplicate := seen[sid]; duplicate {
				continue
			}
			seen[sid] = struct{}{}
			out = append(out, sid)
		}
	}
	return out
}

func (c *Connector) GetDBMetaTypes() database.MetaTypes {
	return database.MetaTypes{
		Portal:    func() any { return &PortalMetadata{} },
		Message:   func() any { return &MessageMetadata{} },
		UserLogin: func() any { return &UserLoginMetadata{} },
	}
}
