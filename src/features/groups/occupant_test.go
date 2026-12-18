package groups

import (
	"testing"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
)

func TestGhostIDNeverLeaksHiddenRealJID(t *testing.T) {
	room := identity.MustParseJID("room@conference.example.com")
	real := identity.MustParseJID("alice@example.com")
	occ := Occupant{ID: "occ-1", Nick: "Alice", RealJID: &real}

	hidden := occ.GhostID(room, false)
	if hidden == identity.UserID(real) {
		t.Fatal("hidden real JID used as ghost ID")
	}
	visible := occ.GhostID(room, true)
	if visible != identity.UserID(real) {
		t.Fatalf("visible ghost = %q", visible)
	}
	if hidden == visible {
		t.Fatal("hidden and disclosed identities must differ")
	}
}

func TestOccupantIDFallsBackToNick(t *testing.T) {
	room := identity.MustParseJID("room@conference.example.com")
	occ := Occupant{Nick: "bob"}
	if got, want := occ.GhostID(room, false), identity.OccupantUserID(room, "bob"); got != want {
		t.Fatalf("ghost = %q, want %q", got, want)
	}
	if got := occ.DisplayName(false); got != "bob" {
		t.Fatalf("display name = %q", got)
	}
}

func TestPowerLevel(t *testing.T) {
	cases := []struct {
		aff  Affiliation
		role Role
		want int
	}{
		{AffiliationOwner, RoleModerator, 100},
		{AffiliationAdmin, RoleParticipant, 50},
		{AffiliationMember, RoleModerator, 50},
		{AffiliationMember, RoleParticipant, 0},
		{AffiliationNone, RoleVisitor, 0},
		{AffiliationOutcast, RoleModerator, -1},
	}
	for _, tc := range cases {
		if got := PowerLevel(tc.aff, tc.role); got != tc.want {
			t.Errorf("PowerLevel(%q, %q) = %d, want %d", tc.aff, tc.role, got, tc.want)
		}
	}
}

func TestUnknownValuesAreUnprivileged(t *testing.T) {
	if ParseAffiliation("superuser") != AffiliationNone {
		t.Fatal("unknown affiliation gained privileges")
	}
	if ParseRole("superuser") != RoleNone {
		t.Fatal("unknown role gained privileges")
	}
}
