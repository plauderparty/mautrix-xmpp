package xmppclient

import (
	"context"
	"crypto/tls"
	"errors"
	"strings"
	"testing"
	"time"

	"mellium.im/xmpp"
	"mellium.im/xmpp/jid"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	xmppconn "github.com/mautrix-xmpp/mautrix-xmpp/src/xmpp/conn"
)

func TestPrepareTLSConfigRejectsWeakPolicy(t *testing.T) {
	account := identity.MustParseJID("alice@example.org")
	tests := []struct {
		name string
		cfg  *tls.Config
		want string
	}{
		{name: "insecure skip verify", cfg: &tls.Config{InsecureSkipVerify: true}, want: "verification"},
		{name: "old min version", cfg: &tls.Config{MinVersion: tls.VersionTLS11}, want: "TLS 1.2"},
		{name: "old max version", cfg: &tls.Config{MaxVersion: tls.VersionTLS11}, want: "TLS 1.2"},
		{name: "mismatched server name", cfg: &tls.Config{ServerName: "other.example"}, want: "ServerName"},
		{name: "weak cipher", cfg: &tls.Config{CipherSuites: []uint16{tls.TLS_RSA_WITH_3DES_EDE_CBC_SHA}}, want: "cipher"},
		{name: "renegotiation", cfg: &tls.Config{Renegotiation: tls.RenegotiateFreelyAsClient}, want: "renegotiation"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, _, err := prepareTLSConfig(Credentials{Account: account, TLSConfig: tc.cfg})
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("prepareTLSConfig() error = %v, want %q", err, tc.want)
			}
		})
	}
	cfg, network, err := prepareTLSConfig(Credentials{Account: identity.MustParseJID("alice@bücher.example")})
	if err != nil {
		t.Fatal(err)
	}
	if network != "xn--bcher-kva.example" || cfg.ServerName != "xn--bcher-kva.example" || cfg.MinVersion != tls.VersionTLS12 {
		t.Fatalf("prepared config = %#v, network=%q", cfg, network)
	}
}

func TestPermanentSASLFailureWithHumanText(t *testing.T) {
	cfg := defaultPeerConfig()
	cfg.password = "different-password"
	srv := newScriptedXMPPServer(t, cfg)
	dialer := srv.dialer("secret-value")
	dialer.PingInterval = time.Hour
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := dialer.Dial(ctx, identity.MustParseJID("me@example.com"))
	if err == nil {
		t.Fatal("authentication failure was accepted")
	}
	if !xmppconn.IsPermanent(err) {
		t.Fatalf("SASL failure with human text was not permanent: %v", err)
	}
}

func TestUnicodeJIDStaysUlabelOnStream(t *testing.T) {
	cfg := defaultPeerConfig()
	cfg.domain = "xn--bcher-kva.example"
	srv := newScriptedXMPPServer(t, cfg)
	dialer := srv.dialer("secret")
	dialer.PingInterval = time.Hour
	baseDial := dialer.dialSession
	var gotLocation, gotOrigin jid.JID
	dialer.dialSession = func(ctx context.Context, location, origin jid.JID, state xmpp.SessionState, negotiate xmpp.Negotiator) (*xmpp.Session, error) {
		gotLocation, gotOrigin = location, origin
		return baseDial(ctx, location, origin, state, negotiate)
	}
	account := identity.MustParseJID("me@bücher.example")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, err := dialer.Dial(ctx, account)
	if err != nil {
		t.Fatalf("Dial with IDN JID failed: %v", err)
	}
	defer conn.Close()
	if gotOrigin.Domainpart() != "bücher.example" || gotLocation.Domainpart() != "bücher.example" {
		t.Fatalf("session location/origin leaked A-label: loc=%q origin=%q", gotLocation, gotOrigin)
	}
}

func TestMissingFromIsNormalizedToOwnAccount(t *testing.T) {
	srv := newScriptedXMPPServer(t, defaultPeerConfig())
	dialer := srv.dialer("secret")
	dialer.PingInterval = time.Hour
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, err := dialer.Dial(ctx, identity.MustParseJID("me@example.com"))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	srv.sendRawStanza(`<message xmlns='jabber:client' type='chat' id='no-from'><body>x</body></message>`)
	stanza, err := conn.Next(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if stanza.Attr("from") != "me@example.com" {
		t.Fatalf("missing from normalized to %q", stanza.Attr("from"))
	}
}

func TestInvalidStanzaNamespaceSendsStreamError(t *testing.T) {
	srv := newScriptedXMPPServer(t, defaultPeerConfig())
	dialer := srv.dialer("secret")
	dialer.PingInterval = time.Hour
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, err := dialer.Dial(ctx, identity.MustParseJID("me@example.com"))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	srv.sendRawStanza(`<message xmlns='urn:foreign' from='peer@example.org'><body>x</body></message>`)
	if _, err := conn.Next(ctx); err == nil {
		t.Fatal("foreign-namespace stanza did not close the stream")
	}
	if !srv.waitFor(2*time.Second, func() bool {
		for _, node := range srv.receivedLocal("error") {
			if node.child("urn:ietf:params:xml:ns:xmpp-streams", "invalid-namespace") != nil {
				return true
			}
		}
		return false
	}) {
		t.Fatal("client did not send an invalid-namespace stream error")
	}
}

func TestDiscoInfoIQIsForwardedToEngine(t *testing.T) {
	srv := newScriptedXMPPServer(t, defaultPeerConfig())
	dialer := srv.dialer("secret")
	dialer.PingInterval = time.Hour
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, err := dialer.Dial(ctx, identity.MustParseJID("me@example.com"))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	srv.sendRawStanza(`<iq xmlns='jabber:client' type='get' id='disco-1' from='peer@example.org/phone'><query xmlns='http://jabber.org/protocol/disco#info'/></iq>`)
	stanza, err := conn.Next(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if stanza.Name.Local != "iq" || stanza.Attr("id") != "disco-1" {
		t.Fatalf("disco#info was not forwarded: %#v", stanza)
	}
}

func TestInvalidBindResultIsRejected(t *testing.T) {
	for _, tc := range []struct {
		name string
		cfg  func(*peerConfig)
	}{
		{name: "wrong JID", cfg: func(cfg *peerConfig) { cfg.bindJID = "other@example.com/phone" }},
		{name: "missing resource", cfg: func(cfg *peerConfig) { cfg.bindJID = "me@example.com" }},
		{name: "missing bind feature", cfg: func(cfg *peerConfig) { cfg.omitBind = true }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := defaultPeerConfig()
			tc.cfg(&cfg)
			srv := newScriptedXMPPServer(t, cfg)
			dialer := srv.dialer("secret")
			dialer.PingInterval = time.Hour
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			conn, err := dialer.Dial(ctx, identity.MustParseJID("me@example.com"))
			if err == nil {
				_ = conn.Close()
				t.Fatal("invalid bind result was accepted")
			}
		})
	}
}

func TestNetworkErrorIsNotClassifiedAsProtocolError(t *testing.T) {
	got := classifyReadError(errors.New("connection reset by peer"))
	if _, ok := got.(*protocolError); ok {
		t.Fatalf("network error misclassified as protocol error: %v", got)
	}
}
