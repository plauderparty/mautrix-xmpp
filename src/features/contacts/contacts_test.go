package contacts

import (
	"testing"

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
