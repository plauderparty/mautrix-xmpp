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
