package roster

import (
	"testing"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	wire "github.com/mautrix-xmpp/mautrix-xmpp/src/xmpp/wire"
)

func TestBuildRosterRequests(t *testing.T) {
	peer := identity.MustParseJID("Peer@Example.org/Phone")
	got := BuildRosterSet("set-1", peer)
	if got.Attr("type") != "set" || got.Attr("id") != "set-1" {
		t.Fatalf("set IQ attributes = type=%q id=%q", got.Attr("type"), got.Attr("id"))
	}
	item := got.Child(NSRoster, "query").Child(NSRoster, "item")
	if item == nil || item.Attr("jid") != "peer@example.org" || item.Attr("subscription") != "" {
		t.Fatalf("set roster item = %#v", item)
	}

	remove := BuildRosterRemove("remove-1", peer).Child(NSRoster, "query").Child(NSRoster, "item")
	if remove == nil || remove.Attr("subscription") != "remove" || remove.Attr("jid") != "peer@example.org" {
		t.Fatalf("remove roster item = %#v", remove)
	}
	get := BuildRosterGet("get-1")
	if get.Attr("type") != "get" || get.Attr("id") != "get-1" || get.Child(NSRoster, "query") == nil {
		t.Fatalf("get roster IQ = %#v", get)
	}
}

func TestDecodeRosterItems(t *testing.T) {
	iq := wire.New(wire.NSClient, "iq").SetAttr("type", "result")
	query := wire.New(NSRoster, "query")
	query.Add(wire.New(NSRoster, "item").
		SetAttr("jid", "Peer@Example.org").
		SetAttr("subscription", "both").
		SetAttr("ask", "subscribe").
		SetAttr("name", "Peer"))
	query.Add(wire.New(NSRoster, "item").SetAttr("jid", "other@example.net"))
	iq.Add(query)

	items, err := DecodeRoster(iq)
	if err != nil {
		t.Fatal(err)
	}
	if len(items) != 2 {
		t.Fatalf("decoded %d roster items, want 2", len(items))
	}
	if items[0].JID.String() != "peer@example.org" || items[0].Subscription != "both" || items[0].Ask != "subscribe" || items[0].Name != "Peer" {
		t.Fatalf("first roster item = %#v", items[0])
	}
	if items[1].JID.String() != "other@example.net" || items[1].Subscription != "" {
		t.Fatalf("second roster item = %#v", items[1])
	}
	bad := wire.New(wire.NSClient, "iq").SetAttr("type", "result")
	badQuery := wire.New(NSRoster, "query")
	badQuery.Add(wire.New(NSRoster, "item").SetAttr("jid", "room@conference.example.org/nick"))
	bad.Add(badQuery)
	if _, err := DecodeRoster(bad); err == nil {
		t.Fatal("resource-bearing roster item accepted")
	}
}

func TestDecodeRosterRejectsWrongNamespaceAndMalformedItems(t *testing.T) {
	if _, err := DecodeRoster(nil); err == nil {
		t.Fatal("nil IQ accepted")
	}
	wrongNamespace := wire.New(wire.NSClient, "iq")
	wrongNamespace.Add(wire.New("urn:example:other", "query"))
	if _, err := DecodeRoster(wrongNamespace); err == nil {
		t.Fatal("roster query in another namespace accepted")
	}

	for _, attr := range [][2]string{
		{"subscription", "unknown"},
		{"ask", "unsubscribe"},
	} {
		iq := wire.New(wire.NSClient, "iq")
		query := wire.New(NSRoster, "query")
		item := wire.New(NSRoster, "item").SetAttr("jid", "peer@example.org")
		item.SetAttr(attr[0], attr[1])
		query.Add(item)
		iq.Add(query)
		if _, err := DecodeRoster(iq); err == nil {
			t.Errorf("roster item with %s=%q accepted", attr[0], attr[1])
		}
	}

	badJID := wire.New(wire.NSClient, "iq")
	query := wire.New(NSRoster, "query")
	query.Add(wire.New(NSRoster, "item").SetAttr("jid", "not a jid"))
	badJID.Add(query)
	if _, err := DecodeRoster(badJID); err == nil {
		t.Fatal("roster item with invalid JID accepted")
	}
}

func TestSubscriptionPresence(t *testing.T) {
	peer := identity.MustParseJID("Peer@Example.org/Phone")
	presence := BuildPresenceSubscription(peer, "subscribe")
	if presence.Attr("to") != "peer@example.org" || presence.Attr("type") != "subscribe" {
		t.Fatalf("subscription presence = %#v", presence)
	}
	presence.SetAttr("from", "peer@example.org/Phone")
	from, kind, ok := DecodeSubscriptionPresence(presence)
	if !ok || kind != "subscribe" || from.String() != "peer@example.org" {
		t.Fatalf("decoded subscription = %v %q %v", from, kind, ok)
	}
	presence.SetAttr("from", "peer@example.org")
	from, kind, ok = DecodeSubscriptionPresence(presence)
	if !ok || kind != "subscribe" || from.String() != "peer@example.org" {
		t.Fatalf("decoded bare-JID subscription = %v %q %v", from, kind, ok)
	}

	for _, test := range []struct {
		name string
		el   *wire.Element
	}{
		{"nil", nil},
		{"ordinary presence", wire.New(wire.NSClient, "presence").SetAttr("from", "peer@example.org")},
		{"missing sender", wire.New(wire.NSClient, "presence").SetAttr("type", "subscribe")},
		{"invalid sender", wire.New(wire.NSClient, "presence").SetAttr("type", "subscribe").SetAttr("from", "peer@")},
	} {
		if _, _, ok := DecodeSubscriptionPresence(test.el); ok {
			t.Errorf("%s accepted as subscription presence", test.name)
		}
	}
}
