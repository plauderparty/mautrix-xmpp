package engine

import (
	"context"
	"sync"
	"testing"

	"github.com/rs/zerolog"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/contacts"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/contacts/roster"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/messaging"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/presence/nick"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/reliability"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/xmpp/wire"
)

type contactMemoryStore struct {
	*reliability.MemoryStore
	mu   sync.Mutex
	data map[string]contacts.Record
}

func newContactMemoryStore() *contactMemoryStore {
	return &contactMemoryStore{MemoryStore: reliability.NewMemoryStore(), data: make(map[string]contacts.Record)}
}

func (s *contactMemoryStore) MutateContact(_ context.Context, _ identity.JID, jid identity.JID, mutate func(*contacts.Record)) (*contacts.Record, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, exists := s.data[jid.String()]
	rec.JID, rec.Exists = jid.Bare(), exists
	mutate(&rec)
	rec.JID = rec.JID.Bare()
	if err := rec.Validate(); err != nil {
		return nil, err
	}
	s.data[jid.String()] = rec
	copy := rec
	return &copy, nil
}

func (s *contactMemoryStore) GetContact(_ context.Context, _ identity.JID, jid identity.JID) (*contacts.Record, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, ok := s.data[jid.String()]
	if !ok {
		return nil, nil
	}
	rec.Exists = true
	return &rec, nil
}

func (s *contactMemoryStore) ListContacts(context.Context, identity.JID) ([]contacts.Record, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]contacts.Record, 0, len(s.data))
	for _, rec := range s.data {
		rec.Exists = true
		out = append(out, rec)
	}
	return out, nil
}

func newContactTestEngine(t *testing.T, store *contactMemoryStore, conn *fakeConn) *Engine {
	t.Helper()
	cfg := Config{Account: account}
	eng := New(cfg, nil, store, &collectingSink{}, zerolog.Nop())
	eng.mu.Lock()
	eng.conn = conn
	eng.mu.Unlock()
	conn.onSend = func(stanza *xmppwire.Element) {
		if stanza.Name.Local == "iq" && stanza.Attr("type") == "set" {
			result := xmppwire.New(xmppwire.NSClient, "iq").SetAttr("type", "result").SetAttr("id", stanza.Attr("id"))
			go eng.handleIQ(result)
		}
	}
	return eng
}

func sentTypes(conn *fakeConn) []string {
	var out []string
	for _, stanza := range conn.snapshot() {
		out = append(out, stanza.Name.Local+":"+stanza.Attr("type"))
	}
	return out
}

func TestSubscriptionFromBlockedContactIsDiscarded(t *testing.T) {
	parallelTest(t)
	store := newContactMemoryStore()
	conn := newFakeConn()
	eng := newContactTestEngine(t, store, conn)
	if err := eng.SetBlocked(context.Background(), peer, true); err != nil {
		t.Fatal(err)
	}
	stanza := xmppwire.New(xmppwire.NSClient, "presence").SetAttr("from", peer.String()).SetAttr("type", "subscribe")
	if !eng.handleSubscriptionPresence(context.Background(), stanza) {
		t.Fatal("blocked subscription presence was not handled")
	}
	if rec, err := store.GetContact(context.Background(), account, peer); err != nil || rec != nil {
		t.Fatalf("blocked subscription persisted contact %#v, %v", rec, err)
	}
}

func TestSubscriptionFromUnknownContactIsNotAutoAccepted(t *testing.T) {
	parallelTest(t)
	store := newContactMemoryStore()
	conn := newFakeConn()
	eng := newContactTestEngine(t, store, conn)
	stanza := xmppwire.New(xmppwire.NSClient, "presence").SetAttr("from", peer.String()).SetAttr("type", "subscribe")
	if !eng.handleSubscriptionPresence(context.Background(), stanza) {
		t.Fatal("subscription presence was not handled")
	}
	rec, _ := store.GetContact(context.Background(), account, peer)
	if rec == nil || rec.Accepted || !rec.PendingIn {
		t.Fatalf("unknown subscription = %#v, want pending", rec)
	}
	// An accepted message request grants consent and queues both directions.
	if err := eng.AcceptContact(context.Background(), peer); err != nil {
		t.Fatal(err)
	}
	rec, _ = store.GetContact(context.Background(), account, peer)
	if rec == nil || !rec.Accepted || !rec.NeedsAccept || !rec.NeedsSubscribe {
		t.Fatalf("accepted contact = %#v", rec)
	}
}

func TestContactRemovalRevokesRosterAndRequiresFreshSubscription(t *testing.T) {
	parallelTest(t)
	store := newContactMemoryStore()
	conn := newFakeConn()
	eng := newContactTestEngine(t, store, conn)
	_, _ = store.MutateContact(context.Background(), account, peer, func(rec *contacts.Record) {
		*rec = contacts.NewFromRoster(peer)
		rec.SubscribedTo, rec.SubscribedFrom = true, true
	})
	if err := eng.RemoveContact(context.Background(), peer); err != nil {
		t.Fatal(err)
	}
	rec, _ := store.GetContact(context.Background(), account, peer)
	if rec.Accepted || !rec.NeedsRevoke {
		t.Fatalf("removed contact = %#v", rec)
	}
	eng.applyContacts(context.Background(), conn)
	sent := sentTypes(conn)
	if len(sent) != 3 || sent[0] != "presence:unsubscribe" || sent[1] != "presence:unsubscribed" || sent[2] != "iq:set" {
		t.Fatalf("revocation stanzas = %v, want unsubscribe, unsubscribed, roster remove", sent)
	}
	rec, _ = store.GetContact(context.Background(), account, peer)
	if rec.Accepted || rec.NeedsRevoke || rec.SubscribedTo || rec.SubscribedFrom {
		t.Fatalf("contact after revocation = %#v", rec)
	}
	// A later contact starts with consent and a new outgoing request.
	newStanza := xmppwire.New(xmppwire.NSClient, "presence").SetAttr("from", peer.String()).SetAttr("type", "subscribe")
	eng.handleSubscriptionPresence(context.Background(), newStanza)
	rec, _ = store.GetContact(context.Background(), account, peer)
	if rec.Accepted || !rec.PendingIn || rec.NeedsAccept {
		t.Fatalf("subscription after removal = %#v, want a new pending request", rec)
	}
}

func TestAcceptedContactApprovesSubscriptionWithoutRosterAdd(t *testing.T) {
	parallelTest(t)
	store := newContactMemoryStore()
	conn := newFakeConn()
	eng := newContactTestEngine(t, store, conn)
	_, _ = store.MutateContact(context.Background(), account, peer, func(rec *contacts.Record) {
		*rec = contacts.NewFromRoster(peer)
	})
	stanza := xmppwire.New(xmppwire.NSClient, "presence").SetAttr("from", peer.String()).SetAttr("type", "subscribe")
	eng.handleSubscriptionPresence(context.Background(), stanza)
	eng.applyContacts(context.Background(), conn)
	sent := sentTypes(conn)
	if len(sent) == 0 || sent[0] != "presence:subscribed" {
		t.Fatalf("accepted contact responses = %v, want subscribed presence", sent)
	}
}

type contactRemovalSink struct {
	removed []identity.JID
}

func (s *contactRemovalSink) HandleEvent(context.Context, *messaging.Event) error { return nil }
func (s *contactRemovalSink) HandleContactRemoved(_ context.Context, jid identity.JID) error {
	s.removed = append(s.removed, jid)
	return nil
}

func TestExternalRosterRemovalResetsAcceptedContactAndNotifiesSink(t *testing.T) {
	parallelTest(t)
	store := newContactMemoryStore()
	conn := newFakeConn()
	eng := newContactTestEngine(t, store, conn)
	sink := &contactRemovalSink{}
	eng.sink = sink
	_, _ = store.MutateContact(context.Background(), account, peer, func(rec *contacts.Record) {
		*rec = contacts.NewFromRoster(peer)
	})
	push := xmppwire.New(xmppwire.NSClient, "iq").SetAttr("type", "set").SetAttr("id", "push-1")
	query := xmppwire.New(roster.NSRoster, "query")
	query.Add(xmppwire.New(roster.NSRoster, "item").SetAttr("jid", peer.String()).SetAttr("subscription", "remove"))
	push.Add(query)
	if !eng.handleRosterPush(context.Background(), conn, push) {
		t.Fatal("roster push was not handled")
	}
	rec, _ := store.GetContact(context.Background(), account, peer)
	if rec == nil || rec.Accepted || rec.NeedsRevoke {
		t.Fatalf("contact after external removal = %#v", rec)
	}
	if len(sink.removed) != 1 || !sink.removed[0].EqualBare(peer) {
		t.Fatalf("sink removals = %v", sink.removed)
	}
}

func TestRosterPushSenderMustBeAbsentOrExactBareAccount(t *testing.T) {
	parallelTest(t)
	eng := newContactTestEngine(t, newContactMemoryStore(), newFakeConn())
	if !eng.validRosterSender("") {
		t.Fatal("missing roster-push sender was rejected")
	}
	if !eng.validRosterSender(account.String()) {
		t.Fatal("bare account roster-push sender was rejected")
	}
	for _, sender := range []string{
		account.String() + "/phone",
		account.Domain,
		"other@" + account.Domain,
		account.Local + "@other.example",
		"not a jid",
	} {
		if eng.validRosterSender(sender) {
			t.Errorf("unauthorized roster-push sender %q was accepted", sender)
		}
	}
}

func TestUnauthorizedRosterPushIsNotAppliedAndUsesServiceUnavailable(t *testing.T) {
	parallelTest(t)
	store := newContactMemoryStore()
	conn := newFakeConn()
	eng := newContactTestEngine(t, store, conn)
	push := xmppwire.New(xmppwire.NSClient, "iq").SetAttr("type", "set").SetAttr("id", "push-bad").
		SetAttr("from", account.String()+"/spoof")
	query := xmppwire.New(roster.NSRoster, "query")
	query.Add(xmppwire.New(roster.NSRoster, "item").SetAttr("jid", peer.String()).SetAttr("subscription", "both"))
	push.Add(query)
	if !eng.handleRosterPush(context.Background(), conn, push) {
		t.Fatal("unauthorized roster push was not handled")
	}
	if rec, _ := store.GetContact(context.Background(), account, peer); rec != nil {
		t.Fatalf("unauthorized roster push modified contact: %#v", rec)
	}
	got := conn.snapshot()
	if len(got) != 1 || got[0].Attr("type") != "error" {
		t.Fatalf("unauthorized roster push response = %#v", got)
	}
	errEl := got[0].Child(xmppwire.NSClient, "error")
	if errEl == nil || errEl.Child("urn:ietf:params:xml:ns:xmpp-stanzas", "service-unavailable") == nil {
		t.Fatalf("unauthorized roster push error = %#v", errEl)
	}
}

type contactRequestSink struct {
	mu       sync.Mutex
	requests []identity.JID
}

func (s *contactRequestSink) HandleEvent(context.Context, *messaging.Event) error { return nil }
func (s *contactRequestSink) HandleContactSubscriptionRequest(_ context.Context, _, jid identity.JID) error {
	s.mu.Lock()
	s.requests = append(s.requests, jid.Bare())
	s.mu.Unlock()
	return nil
}

func TestIncomingSubscriptionRequestIsSurfacedOnce(t *testing.T) {
	parallelTest(t)
	store := newContactMemoryStore()
	conn := newFakeConn()
	eng := newContactTestEngine(t, store, conn)
	sink := &contactRequestSink{}
	eng.sink = sink
	stanza := xmppwire.New(xmppwire.NSClient, "presence").SetAttr("from", peer.String()).SetAttr("type", "subscribe")
	eng.handleSubscriptionPresence(context.Background(), stanza)
	eng.handleSubscriptionPresence(context.Background(), stanza)
	sink.mu.Lock()
	count := len(sink.requests)
	sink.mu.Unlock()
	if count != 1 {
		t.Fatalf("subscription request notifications = %d, want 1", count)
	}
}

type contactProfileUpdate struct {
	jid        identity.JID
	roster     string
	advertised string
	status     string
}

type contactProfileSink struct {
	updates []contactProfileUpdate
}

func (s *contactProfileSink) HandleEvent(context.Context, *messaging.Event) error { return nil }
func (s *contactProfileSink) HandleContactProfile(_ context.Context, jid identity.JID, rosterName, advertisedNick, advertisedStatus string) error {
	s.updates = append(s.updates, contactProfileUpdate{jid: jid.Bare(), roster: rosterName, advertised: advertisedNick, status: advertisedStatus})
	return nil
}

func TestRosterPushStoresNameAndNotifiesOnlyOnChange(t *testing.T) {
	parallelTest(t)
	store := newContactMemoryStore()
	conn := newFakeConn()
	eng := newContactTestEngine(t, store, conn)
	sink := &contactProfileSink{}
	eng.sink = sink
	_, _ = store.MutateContact(context.Background(), account, peer, func(rec *contacts.Record) {
		*rec = contacts.NewFromRoster(peer)
	})
	buildPush := func(id, name, subscription string) *xmppwire.Element {
		push := xmppwire.New(xmppwire.NSClient, "iq").SetAttr("type", "set").SetAttr("id", id)
		query := xmppwire.New(roster.NSRoster, "query")
		item := xmppwire.New(roster.NSRoster, "item").SetAttr("jid", peer.String()).SetAttr("subscription", subscription)
		if name != "" {
			item.SetAttr("name", name)
		}
		query.Add(item)
		push.Add(query)
		return push
	}
	if !eng.handleRosterPush(context.Background(), conn, buildPush("push-1", "  Roster   Name ", "both")) {
		t.Fatal("roster push was not handled")
	}
	if len(sink.updates) != 1 || sink.updates[0].roster != "Roster Name" {
		t.Fatalf("name updates = %#v", sink.updates)
	}
	rosterName, advertised, _, err := eng.ContactProfileHints(context.Background(), peer)
	if err != nil || rosterName != "Roster Name" || advertised != "" {
		t.Fatalf("name hints = %q / %q, %v", rosterName, advertised, err)
	}
	// Repeating the same roster state must not emit another Matrix update.
	if !eng.handleRosterPush(context.Background(), conn, buildPush("push-2", "Roster Name", "both")) {
		t.Fatal("duplicate roster push was not handled")
	}
	if len(sink.updates) != 1 {
		t.Fatalf("unchanged roster name emitted update: %#v", sink.updates)
	}
	if !eng.handleRosterPush(context.Background(), conn, buildPush("push-3", "", "remove")) {
		t.Fatal("roster removal was not handled")
	}
	if len(sink.updates) != 2 || sink.updates[1].roster != "" {
		t.Fatalf("removal updates = %#v", sink.updates)
	}
}

func presenceWithNick(from, nickName string) *xmppwire.Element {
	stanza := xmppwire.New(xmppwire.NSClient, "presence").SetAttr("from", from)
	if nickName != "" {
		stanza.Add(xmppwire.WithText(nick.NS, "nick", nickName))
	}
	return stanza
}

func TestPresenceAdvertisedNickUpdatesContactWithoutChangingOnOffline(t *testing.T) {
	parallelTest(t)
	store := newContactMemoryStore()
	conn := newFakeConn()
	eng := newContactTestEngine(t, store, conn)
	sink := &contactProfileSink{}
	eng.sink = sink
	_, _ = store.MutateContact(context.Background(), account, peer, func(rec *contacts.Record) {
		*rec = contacts.NewFromRoster(peer)
		rec.SetRosterName("Roster Name")
	})
	phone := peer.String() + "/phone"
	eng.handleRosterPresence(context.Background(), presenceWithNick(phone, "  Advertised   Alice "))
	rec, _ := store.GetContact(context.Background(), account, peer)
	if rec == nil || rec.AdvertisedNick != "Advertised Alice" {
		t.Fatalf("advertised nickname = %#v", rec)
	}
	if len(sink.updates) != 1 || sink.updates[0].roster != "Roster Name" || sink.updates[0].advertised != "Advertised Alice" {
		t.Fatalf("name updates = %#v", sink.updates)
	}
	// Going offline must keep the last nickname so room names do not flap.
	eng.handleRosterPresence(context.Background(), xmppwire.New(xmppwire.NSClient, "presence").
		SetAttr("from", phone).SetAttr("type", "unavailable"))
	rec, _ = store.GetContact(context.Background(), account, peer)
	if rec.AdvertisedNick != "Advertised Alice" {
		t.Fatalf("offline cleared nickname: %#v", rec)
	}
	// A fresh session does not know presence yet and must also keep it.
	eng.resetPresence(context.Background())
	rec, _ = store.GetContact(context.Background(), account, peer)
	if rec.AdvertisedNick != "Advertised Alice" {
		t.Fatalf("session reset cleared nickname: %#v", rec)
	}
	// A status-only presence update does not repeat XEP-0172. It must keep the
	// profile nickname instead of falling back to the bare JID.
	withStatus := presenceWithNick(phone, "")
	withStatus.Add(xmppwire.WithText(xmppwire.NSClient, "status", "Busy"))
	eng.handleRosterPresence(context.Background(), withStatus)
	rec, _ = store.GetContact(context.Background(), account, peer)
	if rec.AdvertisedNick != "Advertised Alice" || rec.AdvertisedStatus != "Busy" {
		t.Fatalf("status-only presence reset nickname: %#v", rec)
	}
	if len(sink.updates) != 2 || sink.updates[1].advertised != "Advertised Alice" ||
		sink.updates[1].status != "Busy" {
		t.Fatalf("status updates = %#v", sink.updates)
	}
}

func TestPresenceStatusAndPEPNickUpdateContactProfile(t *testing.T) {
	parallelTest(t)
	store := newContactMemoryStore()
	conn := newFakeConn()
	eng := newContactTestEngine(t, store, conn)
	sink := &contactProfileSink{}
	eng.sink = sink
	_, _ = store.MutateContact(context.Background(), account, peer, func(rec *contacts.Record) {
		*rec = contacts.NewFromRoster(peer)
	})
	phone := peer.String() + "/phone"
	withStatus := presenceWithNick(phone, "Phone Nick")
	withStatus.Add(xmppwire.WithText(xmppwire.NSClient, "status", "  At   lunch  "))
	eng.handleRosterPresence(context.Background(), withStatus)
	rec, _ := store.GetContact(context.Background(), account, peer)
	if rec == nil || rec.AdvertisedStatus != "At lunch" || rec.AdvertisedNick != "Phone Nick" {
		t.Fatalf("presence profile = %#v", rec)
	}
	pubsub := xmppwire.New(xmppwire.NSPubSubEvent, "event")
	item := xmppwire.New(xmppwire.NSPubSubEvent, "item")
	item.Add(xmppwire.BuildUserNickPayload("PEP Nick"))
	pubsub.Add(xmppwire.New(xmppwire.NSPubSubEvent, "items").SetAttr("node", xmppwire.NSNick).Add(item))
	evt, ok := xmppwire.DecodeUserNickPEPEvent(xmppwire.New(xmppwire.NSClient, "message").SetAttr("from", phone).Add(pubsub))
	if !ok || evt == nil || !evt.HasNick || evt.Nickname != "PEP Nick" {
		t.Fatalf("decoded PEP nick event = %#v, %v", evt, ok)
	}
	eng.handleUserNickPEPEvent(context.Background(), evt)
	rec, _ = store.GetContact(context.Background(), account, peer)
	if rec.AdvertisedNick != "PEP Nick" || rec.AdvertisedStatus != "At lunch" {
		t.Fatalf("PEP nickname update = %#v", rec)
	}
	// Going offline preserves the displayed profile status.
	eng.handleRosterPresence(context.Background(), xmppwire.New(xmppwire.NSClient, "presence").
		SetAttr("from", phone).SetAttr("type", "unavailable"))
	rec, _ = store.GetContact(context.Background(), account, peer)
	if rec.AdvertisedStatus != "At lunch" {
		t.Fatalf("offline cleared status: %#v", rec)
	}
	// A later available presence with no status explicitly clears it.
	eng.handleRosterPresence(context.Background(), presenceWithNick(phone, "PEP Nick"))
	rec, _ = store.GetContact(context.Background(), account, peer)
	if rec.AdvertisedStatus != "" {
		t.Fatalf("cleared status = %#v", rec)
	}
	// A status update without an inline nickname keeps the last profile name.
	statusOnly := presenceWithNick(phone, "")
	statusOnly.Add(xmppwire.WithText(xmppwire.NSClient, "status", "In a meeting"))
	eng.handleRosterPresence(context.Background(), statusOnly)
	rec, _ = store.GetContact(context.Background(), account, peer)
	if rec.AdvertisedNick != "PEP Nick" || rec.AdvertisedStatus != "In a meeting" {
		t.Fatalf("status-only update reset nickname: %#v", rec)
	}
}
