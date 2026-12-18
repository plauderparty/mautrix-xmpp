// Package groups defines MUC affiliation, occupant identity and Matrix power
// level rules. It contains no XMPP connection or Matrix API code.
package groups

import (
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
)

type Affiliation string
type Role string

const (
	AffiliationOwner   Affiliation = "owner"
	AffiliationAdmin   Affiliation = "admin"
	AffiliationMember  Affiliation = "member"
	AffiliationOutcast Affiliation = "outcast"
	AffiliationNone    Affiliation = "none"

	RoleModerator   Role = "moderator"
	RoleParticipant Role = "participant"
	RoleVisitor     Role = "visitor"
	RoleNone        Role = "none"
)

// Occupant is one participant in a room. ID is the room's stable occupant
// identifier when the server provides one; Nick is the display nick. RealJID
// is populated only when the server disclosed it.
type Occupant struct {
	ID          string
	Nick        string
	RealJID     *identity.JID
	Affiliation Affiliation
	Role        Role
}

func (o Occupant) stableID() string {
	if o.ID != "" {
		return o.ID
	}
	return o.Nick
}

// GhostID chooses the Matrix ghost for an occupant. A disclosed real JID may
// only be used when allowRealJID is true. Hidden JIDs must never influence the
// ID, even if a caller mistakenly populated RealJID.
func (o Occupant) GhostID(room identity.JID, allowRealJID bool) string {
	if allowRealJID && o.RealJID != nil && !o.RealJID.IsZero() {
		return identity.UserID(*o.RealJID)
	}
	return identity.OccupantUserID(room, o.stableID())
}

func (o Occupant) DisplayName(allowRealJID bool) string {
	if o.Nick != "" {
		return o.Nick
	}
	if allowRealJID && o.RealJID != nil {
		return o.RealJID.Local
	}
	return o.stableID()
}

// PowerLevel maps MUC affiliation and role to a Matrix power level. Roles can
// grant moderation rights without ownership. An outcast is always banned at
// the Matrix layer and cannot gain power from a role.
func PowerLevel(affiliation Affiliation, role Role) int {
	if affiliation == AffiliationOutcast {
		return -1
	}
	level := 0
	switch affiliation {
	case AffiliationOwner:
		level = 100
	case AffiliationAdmin:
		level = 50
	case AffiliationMember, AffiliationNone, "":
		level = 0
	default:
		level = 0
	}
	roleLevel := 0
	switch role {
	case RoleModerator:
		roleLevel = 50
	case RoleParticipant, RoleVisitor, RoleNone, "":
		roleLevel = 0
	default:
		roleLevel = 0
	}
	if roleLevel > level {
		return roleLevel
	}
	return level
}

func ParseAffiliation(value string) Affiliation {
	switch Affiliation(value) {
	case AffiliationOwner, AffiliationAdmin, AffiliationMember, AffiliationOutcast, AffiliationNone:
		return Affiliation(value)
	default:
		return AffiliationNone
	}
}

func ParseRole(value string) Role {
	switch Role(value) {
	case RoleModerator, RoleParticipant, RoleVisitor, RoleNone:
		return Role(value)
	default:
		return RoleNone
	}
}
