package contacts

import (
	"testing"
	"unicode/utf8"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
)

func TestUnknownIncomingSubscriptionRequiresExplicitAcceptance(t *testing.T) {
	jid := identity.MustParseJID("alice@example.org")
	var rec Record
	rec.JID = jid
	rec.IncomingSubscribe()
	if rec.Accepted || !rec.PendingIn || rec.NeedsAccept {
		t.Fatalf("unknown subscribe = %#v, want pending without automatic approval", rec)
	}
	rec.Accept()
	if !rec.Accepted || rec.PendingIn || !rec.NeedsAccept || !rec.NeedsSubscribe {
		t.Fatalf("accepted contact = %#v, want approval and outgoing subscribe", rec)
	}
}

func TestRemovalRevokesBothDirectionsAndRetainsNewerAcceptance(t *testing.T) {
	rec := NewFromRoster(identity.MustParseJID("alice@example.org"))
	rec.SubscribedTo, rec.SubscribedFrom = true, true
	rec.Remove()
	if rec.Accepted || !rec.NeedsRevoke || rec.NeedsAccept || rec.NeedsSubscribe {
		t.Fatalf("removed contact = %#v", rec)
	}
	rec.Accept()
	if !rec.Accepted || !rec.NeedsRevoke || !rec.NeedsSubscribe {
		t.Fatalf("re-accepted contact = %#v, want revoke before a fresh subscribe", rec)
	}
	rec.Revoked()
	if rec.NeedsRevoke || rec.SubscribedTo || rec.SubscribedFrom || !rec.NeedsSubscribe {
		t.Fatalf("revoked contact = %#v, newer subscribe must remain queued", rec)
	}
}

func TestRosterItemCannotUndoPendingRemoval(t *testing.T) {
	rec := NewFromRoster(identity.MustParseJID("alice@example.org"))
	rec.Remove()
	rec.AppliedRosterItem("both", "", true)
	if rec.Accepted || !rec.NeedsRevoke {
		t.Fatalf("roster push undid removal: %#v", rec)
	}
	rec.AppliedRosterItem("remove", "", false)
	if rec.SubscribedTo || rec.SubscribedFrom {
		t.Fatalf("removed roster item kept subscriptions: %#v", rec)
	}
}

func TestRecordValidationRequiresBareJID(t *testing.T) {
	rec := Record{JID: identity.MustParseJID("alice@example.org/phone")}
	if err := rec.Validate(); err == nil {
		t.Fatal("contact with resource was accepted")
	}
	rec.JID = rec.JID.Bare()
	if err := rec.Validate(); err != nil {
		t.Fatalf("bare contact rejected: %v", err)
	}
}

func TestConfirmedSubscriptionClearsMatchingRequestOnly(t *testing.T) {
	rec := NewFromRoster(identity.MustParseJID("alice@example.org"))
	rec.IncomingSubscribe()
	rec.Accept()
	rec.AppliedSubscription("subscribed")
	if !rec.SubscribedTo || rec.NeedsSubscribe || rec.SubscribePending {
		t.Fatalf("subscribed presence did not confirm request: %#v", rec)
	}
	if !rec.NeedsAccept {
		t.Fatalf("outgoing confirmation incorrectly cleared incoming approval: %#v", rec)
	}
	rec.AppliedSubscription("subscribed")
	if !rec.NeedsAccept {
		t.Fatalf("duplicate outgoing confirmation cleared incoming approval: %#v", rec)
	}
}

func TestInboundSubscriptionCancellationDirections(t *testing.T) {
	rec := Record{
		JID:              identity.MustParseJID("alice@example.org"),
		Accepted:         true,
		SubscribedTo:     true,
		SubscribedFrom:   true,
		SubscribePending: true,
		NeedsAccept:      true,
		PendingIn:        true,
	}
	// The contact cancels its subscription to the user's presence. That
	// removes the From direction and any pending incoming request only.
	rec.AppliedSubscription("unsubscribe")
	if rec.SubscribedFrom || rec.PendingIn || rec.NeedsAccept {
		t.Fatalf("unsubscribe did not clear From/pending-in state: %#v", rec)
	}
	if !rec.SubscribedTo {
		t.Fatalf("unsubscribe incorrectly cleared To state: %#v", rec)
	}

	rec = Record{
		JID:              identity.MustParseJID("alice@example.org"),
		Accepted:         true,
		SubscribedTo:     true,
		SubscribedFrom:   true,
		SubscribePending: true,
	}
	// The contact denies or cancels the user's subscription to its presence.
	// That removes the To direction and pending outbound state only.
	rec.AppliedSubscription("unsubscribed")
	if rec.SubscribedTo || rec.SubscribePending {
		t.Fatalf("unsubscribed did not clear To/pending-out state: %#v", rec)
	}
	if !rec.SubscribedFrom {
		t.Fatalf("unsubscribed incorrectly cleared From state: %#v", rec)
	}
}

func TestDisplayNamesAreNormalizedAndClearedOnRemoval(t *testing.T) {
	rec := NewFromRoster(identity.MustParseJID("alice@example.org"))
	rec.SetRosterName("  Alice \n Smith  ")
	rec.SetAdvertisedNick("Alice\tNick")
	if rec.RosterName != "Alice Smith" || rec.AdvertisedNick != "Alice Nick" {
		t.Fatalf("normalized names = %q / %q", rec.RosterName, rec.AdvertisedNick)
	}
	if err := rec.Validate(); err != nil {
		t.Fatalf("normalized record rejected: %v", err)
	}
	rec.RosterName = " Alice "
	if err := rec.Validate(); err == nil {
		t.Fatal("unnormalized display name accepted")
	}
	rec.SetRosterName("Alice")
	rec.Remove()
	if rec.RosterName != "" || rec.AdvertisedNick != "" {
		t.Fatalf("removed contact kept display names: %#v", rec)
	}
}

func TestDisplayNameNormalizationBoundsAndWhitespace(t *testing.T) {
	raw := " \x00 Alice\u00a0\u2028Smith " + string(make([]byte, 0))
	if got := NormalizeDisplayName(raw); got != "Alice Smith" {
		t.Fatalf("normalized = %q", got)
	}
	long := ""
	for i := 0; i < 300; i++ {
		long += "é"
	}
	got := NormalizeDisplayName(long)
	if len(got) > MaxDisplayNameBytes {
		t.Fatalf("normalized length = %d, want <= %d", len(got), MaxDisplayNameBytes)
	}
	if !utf8.ValidString(got) {
		t.Fatal("truncated display name is not valid UTF-8")
	}
}
