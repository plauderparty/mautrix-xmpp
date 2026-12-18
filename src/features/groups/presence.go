package groups

import "github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"

type PresenceAction string

const (
	PresenceJoin   PresenceAction = "join"
	PresenceLeave  PresenceAction = "leave"
	PresenceUpdate PresenceAction = "update"
)

// Presence is a normalized MUC occupant change. Self events are consumed by
// the engine and are not forwarded as other-user membership changes.
type Presence struct {
	Room     identity.JID
	Occupant Occupant
	Action   PresenceAction
	Self     bool
}
