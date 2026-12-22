package engine

import (
	"context"
	"strings"
	"sync"
	"testing"

	wire "github.com/mautrix-xmpp/mautrix-xmpp/src/xmpp/wire"
)

type profileTestServer struct {
	mu        sync.Mutex
	conn      *fakeConn
	vcard     *wire.Element
	pepNick   string
	vcardSets int
}

func (s *profileTestServer) install(conn *fakeConn) {
	s.conn = conn
	conn.onSend = func(stanza *wire.Element) {
		if stanza.Name.Local != "iq" || stanza.Attr("type") == "result" || stanza.Attr("type") == "error" {
			return
		}
		reply := s.handleIQ(stanza)
		if reply != nil {
			conn.in <- reply
		}
	}
}

func (s *profileTestServer) handleIQ(stanza *wire.Element) *wire.Element {
	s.mu.Lock()
	defer s.mu.Unlock()
	reply := wire.New(wire.NSClient, "iq").SetAttr("type", "result").SetAttr("id", stanza.Attr("id"))
	if to := stanza.Attr("to"); to != "" {
		reply.SetAttr("from", to)
	}
	if stanza.Attr("type") == "get" && stanza.Child(wire.NSVCard, "vCard") != nil {
		if s.vcard != nil {
			reply.Add(s.vcard)
		} else {
			reply.Add(wire.New(wire.NSVCard, "vCard"))
		}
		return reply
	}
	if stanza.Attr("type") == "set" {
		if vcard := stanza.Child(wire.NSVCard, "vCard"); vcard != nil {
			s.vcard = vcard
			s.vcardSets++
			return reply
		}
		if pubsub := stanza.Child(wire.NSPubSub, "pubsub"); pubsub != nil {
			if publish := pubsub.Child(wire.NSPubSub, "publish"); publish != nil {
				item := publish.Child(wire.NSPubSub, "item")
				if nick := item.Child(wire.NSNick, "nick"); nick != nil {
					s.pepNick = nick.Text
				}
				return reply
			}
		}
	}
	reply.SetAttr("type", "error")
	reply.Add(wire.New("urn:ietf:params:xml:ns:xmpp-stanzas", "service-unavailable"))
	return reply
}

func TestOwnProfileUpdatesVCardPEPPresenceAndClears(t *testing.T) {
	parallelTest(t)
	conn := newFakeConn()
	store := newTestContactStore()
	srv := &profileTestServer{}
	srv.install(conn)
	existing := wire.New(wire.NSVCard, "vCard")
	existing.Add(wire.WithText(wire.NSVCard, "FN", "Keep Me"))
	existing.Add(wire.WithText(wire.NSVCard, "NICKNAME", "Old Nick"))
	existing.Add(wire.WithText(wire.NSVCard, "NOTE", "Old status"))
	srv.vcard = existing
	e, _, _ := newTestEngineWithStore(conn, store)
	startEngine(t, e)
	waitConnected(t, e)

	nickname, status := "New Nick", "At lunch"
	if err := e.SetOwnProfile(context.Background(), &nickname, &status); err != nil {
		t.Fatal(err)
	}
	eventually(t, "profile vCard and PEP published", func() bool {
		srv.mu.Lock()
		defer srv.mu.Unlock()
		if srv.pepNick != nickname || srv.vcard == nil {
			return false
		}
		vcard := srv.vcard
		profile, err := wire.DecodeVCardProfile(wire.New(wire.NSClient, "iq").Add(vcard))
		return err == nil && profile.Nickname == nickname && profile.Status == status &&
			vcard.Child(wire.NSVCard, "FN") != nil
	})
	eventually(t, "profile advertised in presence", func() bool {
		for {
			select {
			case stanza := <-conn.sent:
				if stanza.Name.Local != "presence" {
					continue
				}
				statusEl := stanza.Child(wire.NSClient, "status")
				nick := stanza.Child(wire.NSNick, "nick")
				return statusEl != nil && statusEl.Text == status && nick != nil && nick.Text == nickname
			default:
				return false
			}
		}
	})

	cleared := ""
	if err := e.SetOwnProfile(context.Background(), &cleared, &cleared); err != nil {
		t.Fatal(err)
	}
	eventually(t, "profile clear removes vCard fields but keeps FN", func() bool {
		srv.mu.Lock()
		defer srv.mu.Unlock()
		if srv.vcard == nil || srv.pepNick != "" {
			return false
		}
		profile, err := wire.DecodeVCardProfile(wire.New(wire.NSClient, "iq").Add(srv.vcard))
		if err != nil {
			return false
		}
		return !profile.HasNickname && !profile.HasStatus && srv.vcard.Child(wire.NSVCard, "FN") != nil &&
			strings.Contains(srv.vcard.Child(wire.NSVCard, "FN").Text, "Keep Me")
	})
}
