package groups

import "github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"

// PresenceAction classifies the effect of one MUC occupant presence update.
type PresenceAction string

// Supported MUC presence transitions.
const (
	PresenceJoin   PresenceAction = "join"
	PresenceLeave  PresenceAction = "leave"
	PresenceUpdate PresenceAction = "update"
)

// Presence is a normalized MUC occupant change forwarded to Matrix.
type Presence struct {
	Room     identity.JID
	Occupant Occupant
	Action   PresenceAction
}
