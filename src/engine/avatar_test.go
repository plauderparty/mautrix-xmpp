package engine

import (
	"bytes"
	"context"
	"encoding/base64"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rs/zerolog"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/contacts"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/reliability"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/xmpp/wire"
)

type userAvatarEvent struct {
	jid    identity.JID
	data   []byte
	mime   string
	remove bool
}

func (s *collectingSink) HandleUserAvatar(_ context.Context, jid identity.JID, data []byte, mimeType string, remove bool) error {
	s.mu.Lock()
	s.userAvatars = append(s.userAvatars, userAvatarEvent{
		jid: jid.Bare(), data: append([]byte(nil), data...), mime: mimeType, remove: remove,
	})
	s.mu.Unlock()
	return nil
}

func (s *collectingSink) avatarEvents() []userAvatarEvent {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]userAvatarEvent(nil), s.userAvatars...)
}

type testContactStore struct {
	*reliability.MemoryStore
	mu       sync.Mutex
	contacts map[string]contacts.Record
}

func newTestContactStore() *testContactStore {
	return &testContactStore{MemoryStore: reliability.NewMemoryStore(), contacts: make(map[string]contacts.Record)}
}

func (s *testContactStore) MutateContact(_ context.Context, _ identity.JID, jid identity.JID, mutate func(*contacts.Record)) (*contacts.Record, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	key := jid.Bare().String()
	rec, ok := s.contacts[key]
	if !ok {
		rec = contacts.Record{JID: jid.Bare()}
	}
	rec.Exists = ok
	mutate(&rec)
	rec.Exists = false
	s.contacts[key] = rec
	return &rec, nil
}

func (s *testContactStore) GetContact(_ context.Context, _ identity.JID, jid identity.JID) (*contacts.Record, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, ok := s.contacts[jid.Bare().String()]
	if !ok {
		return nil, nil
	}
	copied := rec
	return &copied, nil
}

func (s *testContactStore) ListContacts(context.Context, identity.JID) ([]contacts.Record, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]contacts.Record, 0, len(s.contacts))
	for _, rec := range s.contacts {
		out = append(out, rec)
	}
	return out, nil
}

func (s *testContactStore) addAccepted(jid identity.JID) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.contacts[jid.Bare().String()] = contacts.Record{JID: jid.Bare(), Accepted: true}
}

type fakeAvatarServer struct {
	mu         sync.Mutex
	conn       *fakeConn
	vcardData  []byte
	vcardMime  string
	pepData    []byte
	pepMime    string
	pepHash    string
	pepURL     string
	pepURLOnly bool
	vcardSets  int
	vcardClear int
	pepPubs    []string
}

func (s *fakeAvatarServer) install(conn *fakeConn) {
	s.conn = conn
	conn.onSend = func(stanza *xmppwire.Element) {
		if stanza.Name.Local != "iq" {
			return
		}
		if stanza.Attr("type") == "result" || stanza.Attr("type") == "error" {
			return
		}
		reply := s.handleIQ(stanza)
		if reply != nil {
			conn.in <- reply
		}
	}
}

func (s *fakeAvatarServer) reply(stanza *xmppwire.Element) *xmppwire.Element {
	reply := xmppwire.New(xmppwire.NSClient, "iq").SetAttr("type", "result").SetAttr("id", stanza.Attr("id")).SetAttr("to", "me@example.com/phone")
	if from := stanza.Attr("to"); from != "" {
		reply.SetAttr("from", from)
	}
	return reply
}

func (s *fakeAvatarServer) handleIQ(stanza *xmppwire.Element) *xmppwire.Element {
	s.mu.Lock()
	defer s.mu.Unlock()
	if stanza.Attr("type") == "get" {
		if vcard := stanza.Child(xmppwire.NSVCard, "vCard"); vcard != nil {
			reply := s.reply(stanza)
			vc := xmppwire.New(xmppwire.NSVCard, "vCard")
			if len(s.vcardData) > 0 {
				photo := xmppwire.New(xmppwire.NSVCard, "PHOTO")
				photo.Add(xmppwire.WithText(xmppwire.NSVCard, "TYPE", s.vcardMime))
				photo.Add(xmppwire.WithText(xmppwire.NSVCard, "BINVAL", base64.StdEncoding.EncodeToString(s.vcardData)))
				vc.Add(photo)
			}
			reply.Add(vc)
			return reply
		}
		if query := stanza.Child(xmppwire.NSDiscoInfo, "query"); query != nil {
			reply := s.reply(stanza)
			if node := query.Attr("node"); node != "" && node == xmppwire.ClientCapsNode() {
				reply.Add(xmppwire.BuildDiscoInfoResultWithNode(stanza, xmppwire.ClientDiscoFeatures(), node).Child(xmppwire.NSDiscoInfo, "query"))
			} else {
				reply.Add(xmppwire.New(xmppwire.NSDiscoInfo, "query"))
			}
			return reply
		}
		if pubsub := stanza.Child(xmppwire.NSPubSub, "pubsub"); pubsub != nil {
			items := pubsub.Child(xmppwire.NSPubSub, "items")
			reply := s.reply(stanza)
			ps := xmppwire.New(xmppwire.NSPubSub, "pubsub")
			if items != nil {
				node := items.Attr("node")
				outItems := xmppwire.New(xmppwire.NSPubSub, "items").SetAttr("node", node)
				switch node {
				case xmppwire.NSUserAvatarMetadata:
					if len(s.pepData) > 0 && s.pepHash != "" {
						meta := xmppwire.BuildAvatarMetadata(s.pepData, s.pepMime)
						if s.pepURL != "" {
							meta.Child(xmppwire.NSUserAvatarMetadata, "info").SetAttr("url", s.pepURL)
						}
						outItems.Add(xmppwire.New(xmppwire.NSPubSub, "item").SetAttr("id", s.pepHash).Add(meta))
					}
				case xmppwire.NSUserAvatarData:
					if !s.pepURLOnly && len(s.pepData) > 0 && s.pepHash != "" {
						outItems.Add(xmppwire.New(xmppwire.NSPubSub, "item").SetAttr("id", s.pepHash).Add(xmppwire.BuildAvatarData(s.pepData)))
					}
				}
				ps.Add(outItems)
			}
			reply.Add(ps)
			return reply
		}
	}
	if stanza.Attr("type") == "set" {
		if vcard := stanza.Child(xmppwire.NSVCard, "vCard"); vcard != nil {
			photo := vcard.Child(xmppwire.NSVCard, "PHOTO")
			if photo == nil {
				s.vcardClear++
				s.vcardData = nil
				s.vcardMime = ""
			} else {
				s.vcardSets++
				s.vcardMime = photo.Child(xmppwire.NSVCard, "TYPE").Text
				raw, _ := base64.StdEncoding.DecodeString(photo.Child(xmppwire.NSVCard, "BINVAL").Text)
				s.vcardData = raw
			}
			return s.reply(stanza)
		}
		if pubsub := stanza.Child(xmppwire.NSPubSub, "pubsub"); pubsub != nil {
			publish := pubsub.Child(xmppwire.NSPubSub, "publish")
			if publish != nil {
				node := publish.Attr("node")
				s.pepPubs = append(s.pepPubs, node)
				item := publish.Child(xmppwire.NSPubSub, "item")
				switch node {
				case xmppwire.NSUserAvatarData:
					payload := item.Child(xmppwire.NSUserAvatarData, "data")
					raw, _ := base64.StdEncoding.DecodeString(payload.Text)
					s.pepData = raw
					s.pepMime = "image/png"
					s.pepHash = xmppwire.SHA1Hex(raw)
				case xmppwire.NSUserAvatarMetadata:
					metaEl := item.Child(xmppwire.NSUserAvatarMetadata, "metadata")
					if metaEl != nil && len(metaEl.Children) == 0 {
						s.pepData = nil
						s.pepMime = ""
						s.pepHash = ""
					}
				}
				return s.reply(stanza)
			}
			if cfg := pubsub.Child(xmppwire.NSPubSubOwner, "configure"); cfg != nil {
				return s.reply(stanza)
			}
		}
	}
	reply := s.reply(stanza)
	reply.SetAttr("type", "error")
	reply.Add(xmppwire.New("urn:ietf:params:xml:ns:xmpp-stanzas", "service-unavailable"))
	return reply
}

func pngBytes() []byte {
	data, _ := base64.StdEncoding.DecodeString("iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII=")
	return data
}

func TestOwnAvatarPublishesVCardPEPAndPresenceAndClears(t *testing.T) {
	parallelTest(t)
	conn := newFakeConn()
	store := newTestContactStore()
	srv := &fakeAvatarServer{}
	srv.install(conn)
	e, _, sink := newTestEngineWithStore(conn, store)
	startEngine(t, e)
	waitConnected(t, e)

	data := pngBytes()
	if err := e.SetOwnAvatar(context.Background(), data, "image/png"); err != nil {
		t.Fatal(err)
	}
	eventually(t, "own avatar applied", func() bool {
		av, ok := e.UserAvatar(account)
		return ok && bytes.Equal(av.Data, data)
	})
	eventually(t, "presence carries avatar hash", func() bool {
		select {
		case stanza := <-conn.sent:
			if stanza.Name.Local != "presence" {
				return false
			}
			update, err := xmppwire.DecodePresenceVCardUpdate(stanza)
			return err == nil && update.HasPhoto && update.PhotoHash == xmppwire.SHA1Hex(data)
		default:
			return false
		}
	})
	srv.mu.Lock()
	hash := xmppwire.SHA1Hex(data)
	if srv.vcardSets != 1 || !bytes.Equal(srv.vcardData, data) || len(srv.pepPubs) < 2 ||
		srv.pepPubs[0] != xmppwire.NSUserAvatarData || srv.pepPubs[1] != xmppwire.NSUserAvatarMetadata || srv.pepHash != hash {
		t.Fatalf("publish state = sets %d data %d pubs %v hash %q", srv.vcardSets, len(srv.vcardData), srv.pepPubs, srv.pepHash)
	}
	srv.mu.Unlock()
	if events := sink.avatarEvents(); len(events) != 0 {
		t.Fatalf("own apply unexpectedly notified sink: %#v", events)
	}

	if err := e.ClearOwnAvatar(context.Background()); err != nil {
		t.Fatal(err)
	}
	eventually(t, "own avatar cleared", func() bool {
		av, ok := e.UserAvatar(account)
		return ok && av.ContentID == ""
	})
	eventually(t, "presence advertises removal", func() bool {
		select {
		case stanza := <-conn.sent:
			if stanza.Name.Local != "presence" {
				return false
			}
			update, err := xmppwire.DecodePresenceVCardUpdate(stanza)
			return err == nil && update.HasPhoto && update.PhotoHash == ""
		default:
			return false
		}
	})
	srv.mu.Lock()
	if srv.vcardClear != 1 || len(srv.pepData) != 0 {
		t.Fatalf("clear state = clears %d pep %d", srv.vcardClear, len(srv.pepData))
	}
	srv.mu.Unlock()
}

func newTestEngineWithStore(conn Connection, store Store) (*Engine, *fakeDialer, *collectingSink) {
	dialer := &fakeDialer{conns: []Connection{conn}}
	sink := newSink()
	cfg := Config{
		Account: account, AutoReceipts: true,
		Reconnect:     reliability.BackoffConfig{Base: time.Millisecond, Max: 2 * time.Millisecond},
		ClaimInterval: 2 * time.Millisecond,
		MAMPageSize:   10,
		Now:           time.Now,
		RandomFloat:   func() float64 { return 0.5 },
	}
	return New(cfg, dialer, store, sink, zerolog.Nop()), dialer, sink
}

func TestContactAvatarFromPresenceVCardAndRemoval(t *testing.T) {
	parallelTest(t)
	conn := newFakeConn()
	store := newTestContactStore()
	store.addAccepted(peer)
	srv := &fakeAvatarServer{}
	srv.install(conn)
	e, _, sink := newTestEngineWithStore(conn, store)
	startEngine(t, e)
	waitConnected(t, e)

	data := pngBytes()
	hash := xmppwire.SHA1Hex(data)
	srv.mu.Lock()
	srv.vcardData = data
	srv.vcardMime = "image/png"
	srv.mu.Unlock()
	presence := xmppwire.New(xmppwire.NSClient, "presence").SetAttr("from", peer.String()+"/phone")
	xmppwire.AddVCardUpdatePresence(presence, hash, true)
	conn.in <- presence
	eventually(t, "contact vCard avatar delivered", func() bool {
		events := sink.avatarEvents()
		return len(events) == 1 && events[0].jid.EqualBare(peer) && bytes.Equal(events[0].data, data) && !events[0].remove
	})
	if av, ok := e.UserAvatar(peer); !ok || !bytes.Equal(av.Data, data) {
		t.Fatalf("cached avatar = %#v, %v", av, ok)
	}
	// Same hash presence must not refetch or emit another callback.
	presenceAgain := xmppwire.New(xmppwire.NSClient, "presence").SetAttr("from", peer.String()+"/phone")
	xmppwire.AddVCardUpdatePresence(presenceAgain, hash, true)
	conn.in <- presenceAgain
	time.Sleep(20 * time.Millisecond)
	if got := len(sink.avatarEvents()); got != 1 {
		t.Fatalf("duplicate avatar event count = %d", got)
	}

	// Removal hint: server vCard has no photo now; engine clears and notifies.
	srv.mu.Lock()
	srv.vcardData = nil
	srv.vcardMime = ""
	srv.mu.Unlock()
	removePresence := xmppwire.New(xmppwire.NSClient, "presence").SetAttr("from", peer.String()+"/phone")
	xmppwire.AddVCardUpdatePresence(removePresence, "", true)
	conn.in <- removePresence
	eventually(t, "contact avatar removal delivered", func() bool {
		events := sink.avatarEvents()
		return len(events) == 2 && events[1].remove && events[1].jid.EqualBare(peer)
	})
}

func TestContactAvatarPEPInitialAndEvent(t *testing.T) {
	parallelTest(t)
	conn := newFakeConn()
	store := newTestContactStore()
	store.addAccepted(peer)
	srv := &fakeAvatarServer{}
	srv.install(conn)
	first := pngBytes()
	secondData, _ := base64.StdEncoding.DecodeString("iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNgYAAAAAMAASsJTYQAAAAASUVORK5CYII=")
	srv.mu.Lock()
	srv.pepData = first
	srv.pepMime = "image/png"
	srv.pepHash = xmppwire.SHA1Hex(first)
	srv.mu.Unlock()
	e, _, sink := newTestEngineWithStore(conn, store)
	startEngine(t, e)
	waitConnected(t, e)

	// Initial online presence without a vCard hint performs a PEP-first
	// initial fetch.
	conn.in <- xmppwire.New(xmppwire.NSClient, "presence").SetAttr("from", peer.String()+"/phone")
	eventually(t, "initial PEP avatar delivered", func() bool {
		events := sink.avatarEvents()
		return len(events) == 1 && bytes.Equal(events[0].data, first)
	})

	// A PEP metadata notification triggers a fresh fetch; stale event data is
	// never trusted directly.
	srv.mu.Lock()
	srv.pepData = secondData
	srv.pepHash = xmppwire.SHA1Hex(secondData)
	srv.mu.Unlock()
	evt := xmppwire.New(xmppwire.NSClient, "message").SetAttr("from", peer.String()).SetAttr("type", "headline")
	event := xmppwire.New(xmppwire.NSPubSubEvent, "event")
	items := xmppwire.New(xmppwire.NSPubSubEvent, "items").SetAttr("node", xmppwire.NSUserAvatarMetadata)
	items.Add(xmppwire.New(xmppwire.NSPubSubEvent, "item").SetAttr("id", srv.pepHash).Add(xmppwire.BuildAvatarMetadata(secondData, "image/png")))
	event.Add(items)
	evt.Add(event)
	conn.in <- evt
	eventually(t, "PEP update delivered", func() bool {
		events := sink.avatarEvents()
		return len(events) == 2 && bytes.Equal(events[1].data, secondData)
	})
}

func TestOwnAvatarExternalChangeNotifiesWithoutOverwritingDesired(t *testing.T) {
	parallelTest(t)
	conn := newFakeConn()
	store := newTestContactStore()
	srv := &fakeAvatarServer{}
	srv.install(conn)
	e, _, sink := newTestEngineWithStore(conn, store)
	startEngine(t, e)
	waitConnected(t, e)

	matrixData := pngBytes()
	externalData, _ := base64.StdEncoding.DecodeString("iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNgYAAAAAMAASsJTYQAAAAASUVORK5CYII=")
	if err := e.SetOwnAvatar(context.Background(), matrixData, "image/png"); err != nil {
		t.Fatal(err)
	}
	eventually(t, "own desired avatar applied", func() bool {
		av, ok := e.UserAvatar(account)
		return ok && bytes.Equal(av.Data, matrixData)
	})
	// External client changes the account avatar and advertises the new hash.
	srv.mu.Lock()
	srv.vcardData = externalData
	srv.vcardMime = "image/png"
	srv.pepData = externalData
	srv.pepMime = "image/png"
	srv.pepHash = xmppwire.SHA1Hex(externalData)
	srv.mu.Unlock()
	presence := xmppwire.New(xmppwire.NSClient, "presence").SetAttr("from", account.String()+"/x")
	xmppwire.AddVCardUpdatePresence(presence, xmppwire.SHA1Hex(externalData), true)
	conn.in <- presence
	eventually(t, "external own avatar reported", func() bool {
		events := sink.avatarEvents()
		return len(events) == 1 && events[0].jid.EqualBare(account) && bytes.Equal(events[0].data, externalData)
	})
	// Engine does not silently force the desired avatar back; connector must
	// decide. Re-setting the Matrix avatar (even the same bytes) forces apply.
	if err := e.SetOwnAvatar(context.Background(), matrixData, "image/png"); err != nil {
		t.Fatal(err)
	}
	eventually(t, "Matrix avatar reapplied", func() bool {
		srv.mu.Lock()
		defer srv.mu.Unlock()
		return bytes.Equal(srv.vcardData, matrixData)
	})
}

func TestFetchAvatarDoesNotClearOnSourceError(t *testing.T) {
	parallelTest(t)
	conn := newFakeConn()
	store := newTestContactStore()
	store.addAccepted(peer)
	srv := &fakeAvatarServer{}
	srv.install(conn)
	// Make vCard produce an invalid image and PEP unusable so fetch fails.
	srv.mu.Lock()
	srv.vcardData = []byte("not an image")
	srv.vcardMime = "image/png"
	srv.mu.Unlock()
	e, _, sink := newTestEngineWithStore(conn, store)
	startEngine(t, e)
	waitConnected(t, e)
	presence := xmppwire.New(xmppwire.NSClient, "presence").SetAttr("from", peer.String()+"/phone")
	xmppwire.AddVCardUpdatePresence(presence, strings.Repeat("a", 40), true)
	conn.in <- presence
	time.Sleep(40 * time.Millisecond)
	if got := len(sink.avatarEvents()); got != 0 {
		t.Fatalf("invalid/error avatar emitted %d callbacks", got)
	}
}

func TestDiscoInfoAnswersCapsNodeAndUnknownNode(t *testing.T) {
	parallelTest(t)
	conn := newFakeConn()
	e, _, _, _ := newTestEngine(conn)
	startEngine(t, e)
	waitConnected(t, e)
	capsNode := xmppwire.ClientCapsNode()
	query := `<iq from="peer@example.org/phone" to="me@example.com/mautrix" type="get" id="caps-1"><query xmlns="http://jabber.org/protocol/disco#info" node="` + capsNode + `"/></iq>`
	conn.in <- parseWire(t, query)
	eventually(t, "caps disco response", func() bool {
		select {
		case stanza := <-conn.sent:
			if stanza.Name.Local != "iq" || stanza.Attr("id") != "caps-1" {
				return false
			}
			if stanza.Attr("type") != "result" {
				t.Fatalf("caps response type = %q", stanza.Attr("type"))
			}
			q := stanza.Child(xmppwire.NSDiscoInfo, "query")
			if q == nil || q.Attr("node") != capsNode {
				t.Fatalf("caps response query = %#v", q)
			}
			for _, feature := range q.ChildrenNamed(xmppwire.NSDiscoInfo, "feature") {
				if feature.Attr("var") == xmppwire.NSUserAvatarMetadata+"+notify" {
					return true
				}
			}
			t.Fatal("caps response missing avatar metadata+notify")
			return false
		default:
			return false
		}
	})
	unknown := `<iq from="peer@example.org/phone" to="me@example.com/mautrix" type="get" id="caps-2"><query xmlns="http://jabber.org/protocol/disco#info" node="urn:unknown"/></iq>`
	conn.in <- parseWire(t, unknown)
	eventually(t, "unknown disco node error", func() bool {
		select {
		case stanza := <-conn.sent:
			if stanza.Name.Local != "iq" || stanza.Attr("id") != "caps-2" {
				return false
			}
			errEl := stanza.Child(xmppwire.NSClient, "error")
			return stanza.Attr("type") == "error" && errEl != nil && errEl.Child("urn:ietf:params:xml:ns:xmpp-stanzas", "item-not-found") != nil
		default:
			return false
		}
	})
}

func TestContactAvatarPEPURLFallback(t *testing.T) {
	parallelTest(t)
	data := pngBytes()
	httpAvatar := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/avatar.png" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "image/png")
		_, _ = w.Write(data)
	}))
	defer httpAvatar.Close()
	conn := newFakeConn()
	store := newTestContactStore()
	store.addAccepted(peer)
	srv := &fakeAvatarServer{}
	srv.install(conn)
	srv.mu.Lock()
	srv.pepData = data
	srv.pepMime = "image/png"
	srv.pepHash = xmppwire.SHA1Hex(data)
	srv.pepURL = httpAvatar.URL + "/avatar.png"
	srv.pepURLOnly = true
	srv.mu.Unlock()
	sink := newSink()
	e := New(Config{
		Account: account, AutoReceipts: true, AllowHTTP: true, AllowPrivateHTTP: true,
		Reconnect:     reliability.BackoffConfig{Base: time.Millisecond, Max: 2 * time.Millisecond},
		ClaimInterval: 2 * time.Millisecond, MAMPageSize: 10, Now: time.Now,
		RandomFloat: func() float64 { return 0.5 },
	}, &fakeDialer{conns: []Connection{conn}}, store, sink, zerolog.Nop())
	startEngine(t, e)
	waitConnected(t, e)
	conn.in <- xmppwire.New(xmppwire.NSClient, "presence").SetAttr("from", peer.String()+"/phone")
	eventually(t, "PEP URL avatar delivered", func() bool {
		events := sink.avatarEvents()
		return len(events) == 1 && bytes.Equal(events[0].data, data)
	})
}
