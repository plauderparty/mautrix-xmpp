package identity

import (
	"crypto/sha256"
	"encoding/hex"
	"net/url"
)

// UserID returns the globally unique bridge ID for a remote XMPP user.
func UserID(jid JID) string {
	if jid.IsZero() {
		return ""
	}
	return "xmpp:" + jid.Bare().String()
}

// OccupantUserID returns a bridge ID for a MUC occupant whose real JID is not
// disclosed. Nicknames and occupant IDs are not globally unique, so the room
// is part of the ID and the variable component is escaped.
func OccupantUserID(room JID, occupantID string) string {
	if room.IsZero() || occupantID == "" {
		return ""
	}
	return "muc:" + room.Bare().String() + "/" + url.PathEscape(occupantID)
}

// MessageID hashes an identifier key into a fixed-size bridge message ID.
// hashing avoids delimiter collisions and keeps database keys bounded even
// when a server uses very long archive IDs.
func MessageID(key string) string {
	if key == "" {
		return ""
	}
	sum := sha256.Sum256([]byte(key))
	return "m_" + hex.EncodeToString(sum[:16])
}

// StableID is a domain-separated, collision-resistant identifier component.
// Callers supply all dimensions that define the identifier's namespace.
func StableID(parts ...string) string {
	h := sha256.New()
	for _, part := range parts {
		// Length-prefix each component so ("ab", "c") and ("a", "bc") differ.
		var length [8]byte
		n := len(part)
		for i := range length {
			length[i] = byte(n)
			n >>= 8
		}
		_, _ = h.Write(length[:])
		_, _ = h.Write([]byte(part))
	}
	return hex.EncodeToString(h.Sum(nil))
}
