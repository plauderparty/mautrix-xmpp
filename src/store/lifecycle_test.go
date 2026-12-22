package store

import (
	"context"
	"testing"
	"time"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/contacts"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
)

func TestContactMutationPreservesRemovalAgainstRosterSnapshot(t *testing.T) {
	ctx := context.Background()
	s, _ := newSQLStore(t)
	peer := identity.MustParseJID("peer@example.org")
	if _, err := s.MutateContact(ctx, acct, peer, func(rec *contacts.Record) {
		*rec = contacts.NewFromRoster(peer)
		rec.SubscribedTo, rec.SubscribedFrom = true, true
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.MutateContact(ctx, acct, peer, func(rec *contacts.Record) {
		rec.Remove()
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.MutateContact(ctx, acct, peer, func(rec *contacts.Record) {
		rec.AppliedRosterItem("both", "", true)
	}); err != nil {
		t.Fatal(err)
	}
	rec, err := s.GetContact(ctx, acct, peer)
	if err != nil {
		t.Fatal(err)
	}
	if rec == nil || rec.Accepted || !rec.NeedsRevoke || !rec.SubscribedTo || !rec.SubscribedFrom {
		t.Fatalf("contact after stale roster merge = %#v", rec)
	}
}

func TestContactMutationExposesWhetherRecordExisted(t *testing.T) {
	ctx := context.Background()
	s, _ := newSQLStore(t)
	peer := identity.MustParseJID("peer@example.org")
	var seen []bool
	for i := 0; i < 2; i++ {
		if _, err := s.MutateContact(ctx, acct, peer, func(rec *contacts.Record) {
			seen = append(seen, rec.Exists)
			rec.Accept()
		}); err != nil {
			t.Fatal(err)
		}
	}
	if len(seen) != 2 || seen[0] || !seen[1] {
		t.Fatalf("exists observations = %v, want [false true]", seen)
	}
}

func TestSpaceMutationIsAtomicAcrossOverlappingTransitions(t *testing.T) {
	ctx := context.Background()
	s, _ := newSQLStore(t)
	if err := s.EnsureSpace(ctx, "login", "!space:test"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.MutateSpace(ctx, "login", "!space:test", func(st *SpaceState) {
		st.EverJoined = true
		st.Generation++
	}); err != nil {
		t.Fatal(err)
	}
	st, err := s.MutateSpace(ctx, "login", "!space:test", func(st *SpaceState) {
		if !st.EverJoined {
			t.Error("space mutation lost prior join")
		}
		st.Rejoin = true
		st.NextAttempt = time.Unix(123, 0)
		st.Generation++
	})
	if err != nil {
		t.Fatal(err)
	}
	if !st.EverJoined || !st.Rejoin || st.Generation != 2 {
		t.Fatalf("space after ordered mutations = %#v", st)
	}
}

func TestContactDisplayNamesPersistAndChange(t *testing.T) {
	s, _ := newSQLStore(t)
	ctx := context.Background()
	acct := identity.MustParseJID("owner@example.org")
	peer := identity.MustParseJID("peer@example.org")
	rec, err := s.MutateContact(ctx, acct, peer, func(rec *contacts.Record) {
		*rec = contacts.NewFromRoster(peer)
		rec.SetRosterName("Peer Name")
		rec.SetAdvertisedNick("Peer Nick")
	})
	if err != nil {
		t.Fatal(err)
	}
	if rec.RosterName != "Peer Name" || rec.AdvertisedNick != "Peer Nick" {
		t.Fatalf("stored names = %q / %q", rec.RosterName, rec.AdvertisedNick)
	}
	rec, err = s.GetContact(ctx, acct, peer)
	if err != nil {
		t.Fatal(err)
	}
	if rec.RosterName != "Peer Name" || rec.AdvertisedNick != "Peer Nick" {
		t.Fatalf("read names = %q / %q", rec.RosterName, rec.AdvertisedNick)
	}
	rec, err = s.MutateContact(ctx, acct, peer, func(rec *contacts.Record) {
		rec.SetRosterName("")
	})
	if err != nil {
		t.Fatal(err)
	}
	if rec.RosterName != "" || rec.AdvertisedNick != "Peer Nick" {
		t.Fatalf("changed names = %q / %q", rec.RosterName, rec.AdvertisedNick)
	}
}

func TestSpaceDeletionAndChannelListingAreScoped(t *testing.T) {
	ctx := context.Background()
	s, _ := newSQLStore(t)
	for _, login := range []string{"login-a", "login-b"} {
		if err := s.EnsureSpace(ctx, login, "!space-"+login+":test"); err != nil {
			t.Fatal(err)
		}
	}
	for _, ch := range []Channel{
		{LoginID: "login-a", PortalID: "portal-b"},
		{LoginID: "login-a", PortalID: "portal-a"},
		{LoginID: "login-b", PortalID: "portal-x"},
	} {
		if err := s.SaveChannel(ctx, ch); err != nil {
			t.Fatal(err)
		}
	}
	// Saving an existing channel must not reset its membership.
	if err := s.SetChannelInSpace(ctx, "login-a", "portal-a", true); err != nil {
		t.Fatal(err)
	}
	if err := s.SaveChannel(ctx, Channel{LoginID: "login-a", PortalID: "portal-a"}); err != nil {
		t.Fatal(err)
	}
	channels, err := s.ListChannels(ctx, "login-a")
	if err != nil {
		t.Fatal(err)
	}
	if len(channels) != 2 || channels[0] != (Channel{LoginID: "login-a", PortalID: "portal-a", InSpace: true}) ||
		channels[1] != (Channel{LoginID: "login-a", PortalID: "portal-b"}) {
		t.Fatalf("login-a channels = %#v", channels)
	}
	if channels, err := s.ListChannels(ctx, "unknown"); err != nil || len(channels) != 0 {
		t.Fatalf("unknown login channels = %#v, %v", channels, err)
	}
	if err := s.DeleteSpace(ctx, "login-a"); err != nil {
		t.Fatal(err)
	}
	if st, err := s.GetSpace(ctx, "login-a"); err != nil || st != nil {
		t.Fatalf("deleted space = %#v, %v", st, err)
	}
	if st, err := s.GetSpace(ctx, "login-b"); err != nil || st == nil {
		t.Fatalf("other login's space = %#v, %v", st, err)
	}
	// Deleting an absent space is idempotent.
	if err := s.DeleteSpace(ctx, "login-a"); err != nil {
		t.Fatal(err)
	}
}
