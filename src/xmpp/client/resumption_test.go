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

func TestStreamAcknowledgementCountersWrapAt32Bits(t *testing.T) {
	const mod = uint64(1) << 32
	for _, tc := range []struct {
		name  string
		sent  uint64
		wire  uint64
		want  uint64
		valid bool
	}{
		{name: "normal", sent: 5, wire: 5, want: 5, valid: true},
		{name: "stale lower", sent: 5, wire: 2, want: 2, valid: true},
		{name: "first after wrap", sent: mod + 2, wire: 1, want: mod + 1, valid: true},
		{name: "wrapped zero", sent: mod + 2, wire: 0, want: mod, valid: true},
		{name: "future counter", sent: 5, wire: 6, valid: false},
		{name: "counter too large", sent: 5, wire: mod, valid: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := resolveStreamAck(tc.sent, tc.wire)
			if ok != tc.valid || (ok && got != tc.want) {
				t.Fatalf("resolveStreamAck(%d, %d) = %d, %v; want %d, %v", tc.sent, tc.wire, got, ok, tc.want, tc.valid)
			}
		})
	}
	if got := wireStreamCounter(mod + 3); got != "3" {
		t.Fatalf("wrapped wire counter = %q, want 3", got)
	}
}

func TestResumptionNegotiationRequiresAuthentication(t *testing.T) {
	feature := resumptionFeature(&xmppconn.ResumableSession{StreamID: "stream-1"}, &resumeOutcome{})
	if feature.Necessary&(xmpp.Secure|xmpp.Authn) != xmpp.Secure|xmpp.Authn {
		t.Fatalf("resumption must require a secure authenticated stream, got %v", feature.Necessary)
	}
	if feature.Prohibited&xmpp.Ready == 0 {
		t.Fatal("resumption must not be offered on a ready stream")
	}
}

func TestResumptionNegotiationResumesAfterSASL(t *testing.T) {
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
			_, _ = io.WriteString(server, `<resumed xmlns='urn:xmpp:sm:3' h='9' previd='stream-1'/>`)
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
	session, err := xmpp.NewSession(ctx, loc, origin, client, xmpp.Secure|xmpp.Authn, negotiator)
	if err != nil {
		t.Fatal(err)
	}
	if !outcome.resumed || outcome.serverH != 9 || outcome.streamID != "" {
		t.Fatalf("outcome = %#v", outcome)
	}
	<-done
	_ = session
}
