package xmppclient

import (
	"context"
	"encoding/xml"
	"io"
	"net"
	"testing"
	"time"

	"mellium.im/xmpp"
	"mellium.im/xmpp/jid"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/xmpp/conn"
)

func TestResumptionNegotiationResumesBeforeSASL(t *testing.T) {
	client, server := net.Pipe()
	defer client.Close()
	defer server.Close()
	done := make(chan struct{})
	go func() {
		defer close(done)
		dec := xml.NewDecoder(server)
		for {
			tok, err := dec.Token()
			if err != nil {
				return
			}
			if _, ok := tok.(xml.StartElement); ok {
				break
			}
		}
		_, _ = io.WriteString(server, `<?xml version='1.0'?><stream:stream xmlns='jabber:client' xmlns:stream='http://etherx.jabber.org/streams' id='s1' from='example.com' version='1.0'><stream:features><sm xmlns='urn:xmpp:sm:3'/></stream:features>`)
		for {
			tok, err := dec.Token()
			if err != nil {
				return
			}
			start, ok := tok.(xml.StartElement)
			if !ok || start.Name.Local != "resume" {
				continue
			}
			h, prev := "", ""
			for _, a := range start.Attr {
				switch a.Name.Local {
				case "h":
					h = a.Value
				case "previd":
					prev = a.Value
				}
			}
			if h != "3" || prev != "stream-1" {
				t.Errorf("resume request h=%q previd=%q", h, prev)
			}
			_, _ = io.WriteString(server, `<resumed xmlns='urn:xmpp:sm:3' h='9' id='stream-2'/>`)
			return
		}
	}()
	saved := &xmppconn.ResumableSession{StreamID: "stream-1", Account: "me@example.com", Inbound: 3, Sent: 9, ExpiresAt: time.Now().Add(time.Minute)}
	outcome := &resumeOutcome{}
	features := []xmpp.StreamFeature{resumptionFeature(saved, outcome)}
	negotiator := xmpp.NewNegotiator(func(*xmpp.Session, *xmpp.StreamConfig) xmpp.StreamConfig {
		return xmpp.StreamConfig{Features: features}
	})
	loc, _ := jid.Parse("example.com")
	origin, _ := jid.Parse("me@example.com")
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	session, err := xmpp.NewSession(ctx, loc, origin, client, xmpp.Secure, negotiator)
	if err != nil {
		t.Fatal(err)
	}
	if !outcome.resumed || outcome.serverH != 9 || outcome.streamID != "stream-2" {
		t.Fatalf("outcome = %#v", outcome)
	}
	<-done
	_ = session
}
