package xmppclient

import (
	"context"
	"crypto/tls"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/xmpp/conn"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/xmpp/wire"
)

func TestLiveSessionNegotiatesTLSBindSMAndCarbons(t *testing.T) {
	srv := newScriptedXMPPServer(t, defaultPeerConfig())
	dialer := srv.dialer("secret")
	dialer.PingInterval = time.Hour
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	conn, err := dialer.Dial(ctx, identity.MustParseJID("me@example.com"))
	if err != nil {
		t.Fatalf("Dial failed: %v", err)
	}
	defer conn.Close()

	if !srv.startedWithTLS() {
		t.Fatal("session was established without StartTLS")
	}
	if methods := srv.authenticationMethods(); len(methods) != 1 || methods[0] != "PLAIN" {
		t.Fatalf("authentication methods = %v, want PLAIN after TLS", methods)
	}
	if !srv.streamManagementEnabled() {
		t.Fatal("stream management was not enabled")
	}
	if !srv.waitFor(2*time.Second, func() bool {
		var presence, carbons bool
		for _, node := range srv.receivedLocal("presence") {
			if node.XMLName.Local == "presence" {
				presence = true
			}
		}
		for _, node := range srv.receivedLocal("iq") {
			if node.child("urn:xmpp:carbons:2", "enable") != nil {
				carbons = true
			}
		}
		return presence && carbons
	}) {
		t.Fatal("initial presence and carbons enable were not sent")
	}
}

func TestLiveSessionRefusesCleartextCredentials(t *testing.T) {
	cfg := defaultPeerConfig()
	cfg.offerStartTLS = false
	srv := newScriptedXMPPServer(t, cfg)
	dialer := srv.dialer("secret")
	dialer.PingInterval = time.Hour
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if conn, err := dialer.Dial(ctx, identity.MustParseJID("me@example.com")); err == nil {
		_ = conn.Close()
		t.Fatal("cleartext SASL session was accepted")
	}
	if methods := srv.authenticationMethods(); len(methods) != 0 {
		t.Fatalf("client sent authentication without TLS: %v", methods)
	}
}

func TestLiveSessionAuthFailureIsPermanentAndDoesNotLeakPassword(t *testing.T) {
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
		t.Fatalf("authentication failure is not permanent: %v", err)
	}
	if strings.Contains(err.Error(), "secret-value") {
		t.Fatalf("error leaked credentials: %v", err)
	}
}

func TestLiveSessionSendAndInboundAcknowledgement(t *testing.T) {
	srv := newScriptedXMPPServer(t, defaultPeerConfig())
	dialer := srv.dialer("secret")
	dialer.PingInterval = time.Hour
	dialer.AckTimeout = 2 * time.Second
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	conn, err := dialer.Dial(ctx, identity.MustParseJID("me@example.com"))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	out := xmppwire.New(xmppwire.NSClient, "message").
		SetAttr("to", "peer@example.com").
		SetAttr("type", "chat").SetAttr("id", "out-1")
	body := xmppwire.New(xmppwire.NSClient, "body")
	body.Text = "hello"
	out.Add(body)
	if err := conn.Send(ctx, out); err != nil {
		t.Fatalf("Send failed: %v", err)
	}
	if messages := srv.receivedLocal("message"); len(messages) != 1 || messages[0].child("jabber:client", "body") == nil {
		t.Fatalf("outbound messages = %#v", messages)
	}

	srv.sendMessage("in-1", "peer@example.com/phone", "hello back")
	received, err := conn.Next(ctx)
	if err != nil {
		t.Fatalf("Next failed: %v", err)
	}
	if received.Name.Local != "message" || received.Attr("id") != "in-1" {
		t.Fatalf("received = %#v", received)
	}
	if err := conn.(*connection).Acknowledge(received); err != nil {
		t.Fatalf("Acknowledge failed: %v", err)
	}
	if !srv.waitFor(2*time.Second, func() bool { return len(srv.incomingAcks()) > 0 }) {
		t.Fatal("client did not acknowledge the inbound message")
	}
	if acks := srv.incomingAcks(); acks[len(acks)-1] != 2 {
		t.Fatalf("incoming acknowledgement = %v, want handled count 2 (carbons IQ result and message)", acks)
	}
}

func TestLiveSessionAmbiguousSendWhenStreamDropsBeforeAck(t *testing.T) {
	srv := newScriptedXMPPServer(t, defaultPeerConfig())
	dialer := srv.dialer("secret")
	dialer.PingInterval = time.Hour
	dialer.AckTimeout = 5 * time.Second
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	conn, err := dialer.Dial(ctx, identity.MustParseJID("me@example.com"))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	srv.setAutoAck(false)
	errCh := make(chan error, 1)
	go func() {
		msg := xmppwire.New(xmppwire.NSClient, "message").SetAttr("to", "peer@example.com")
		body := xmppwire.New(xmppwire.NSClient, "body")
		body.Text = "unconfirmed"
		msg.Add(body)
		errCh <- conn.Send(ctx, msg)
	}()
	if !srv.waitFor(2*time.Second, func() bool {
		return len(srv.receivedLocal("message")) == 1
	}) {
		t.Fatal("message was not written to the stream")
	}
	srv.dropConnection()
	if _, err := conn.Next(ctx); err == nil {
		t.Fatal("Next succeeded after the stream dropped")
	}
	_ = conn.Close()
	select {
	case err := <-errCh:
		if !errors.Is(err, xmppconn.ErrAmbiguousSend) {
			t.Fatalf("Send error = %v, want ambiguous send", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Send did not unblock after stream loss")
	}
}

func TestLiveSessionRejectsUntrustedCertificate(t *testing.T) {
	srv := newScriptedXMPPServer(t, defaultPeerConfig())
	_, otherRoots := makePeerCertificate(t, "example.com")
	dialer := srv.dialer("secret-value")
	dialer.PingInterval = time.Hour
	dialer.Creds.TLSConfig = &tls.Config{RootCAs: otherRoots}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if conn, err := dialer.Dial(ctx, identity.MustParseJID("me@example.com")); err == nil {
		_ = conn.Close()
		t.Fatal("untrusted TLS certificate was accepted")
	} else if strings.Contains(err.Error(), "secret-value") {
		t.Fatalf("TLS error leaked credentials: %v", err)
	}
	if methods := srv.authenticationMethods(); len(methods) != 0 {
		t.Fatalf("client authenticated before certificate verification: %v", methods)
	}
}

func TestLiveSessionResumesAuthenticatedStreamBeforeBinding(t *testing.T) {
	srv := newScriptedXMPPServer(t, defaultPeerConfig())
	store := &memoryResumeStore{}
	dialer := srv.dialer("secret")
	dialer.Store = store
	dialer.PingInterval = time.Hour
	dialer.AckTimeout = 2 * time.Second
	account := identity.MustParseJID("me@example.com")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	first, err := dialer.Dial(ctx, account)
	if err != nil {
		t.Fatalf("initial Dial failed: %v", err)
	}
	if saved := store.current(); saved == nil || saved.StreamID == "" {
		t.Fatalf("stream session was not persisted: %#v", saved)
	}
	firstPresence := len(srv.receivedLocal("presence"))
	srv.dropConnection()
	if _, err := first.Next(ctx); err == nil {
		t.Fatal("Next succeeded after the stream dropped")
	}
	_ = first.Close()

	resumed, err := dialer.Dial(ctx, account)
	if err != nil {
		t.Fatalf("resumed Dial failed: %v", err)
	}
	defer resumed.Close()
	resumable, ok := resumed.(xmppconn.ResumableConnection)
	if !ok || !resumable.Resumed() {
		t.Fatal("connection did not report a resumed stream")
	}
	if !srv.wasResumed() {
		t.Fatal("server did not process a stream resumption")
	}
	if methods := srv.authenticationMethods(); len(methods) != 2 || methods[0] != "PLAIN" || methods[1] != "PLAIN" {
		t.Fatalf("resumed stream authentication sequence = %v", methods)
	}
	if got := len(srv.receivedLocal("presence")); got != firstPresence {
		t.Fatalf("resumed stream replayed initial presence: %d -> %d", firstPresence, got)
	}

	msg := xmppwire.New(xmppwire.NSClient, "message").SetAttr("to", "peer@example.com").SetAttr("id", "after-resume")
	if err := resumed.Send(ctx, msg); err != nil {
		t.Fatalf("Send on resumed stream failed: %v", err)
	}
}

func TestLiveSessionFallsBackWhenResumptionIsRefused(t *testing.T) {
	cfg := defaultPeerConfig()
	cfg.refuseResume = true
	srv := newScriptedXMPPServer(t, cfg)
	account := identity.MustParseJID("me@example.com")
	store := &memoryResumeStore{session: &xmppconn.ResumableSession{
		StreamID: "expired-stream", Account: account.String(), Inbound: 0, ExpiresAt: time.Now().Add(time.Minute),
	}}
	dialer := srv.dialer("secret")
	dialer.Store = store
	dialer.PingInterval = time.Hour
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	conn, err := dialer.Dial(ctx, account)
	if err != nil {
		t.Fatalf("fallback Dial failed: %v", err)
	}
	defer conn.Close()
	if conn.(xmppconn.ResumableConnection).Resumed() {
		t.Fatal("refused resumption was reported as resumed")
	}
	if srv.connectionCount() < 2 {
		t.Fatalf("connections = %d, want a refused resume plus a fresh session", srv.connectionCount())
	}
	if methods := srv.authenticationMethods(); len(methods) < 2 || methods[0] != "PLAIN" || methods[1] != "PLAIN" {
		t.Fatalf("fallback authentication = %v", methods)
	}
	if saved := store.current(); saved == nil || saved.StreamID == "expired-stream" {
		t.Fatalf("fresh resumable session was not stored: %#v", saved)
	}
}

func TestLiveSessionFallsBackWhenResumptionIsNotAdvertised(t *testing.T) {
	cfg := defaultPeerConfig()
	cfg.omitSM = true
	srv := newScriptedXMPPServer(t, cfg)
	account := identity.MustParseJID("me@example.com")
	store := &memoryResumeStore{session: &xmppconn.ResumableSession{
		StreamID: "stale-stream", Account: account.String(), Inbound: 2, ExpiresAt: time.Now().Add(time.Minute),
	}}
	dialer := srv.dialer("secret")
	dialer.Store = store
	dialer.PingInterval = time.Hour
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	conn, err := dialer.Dial(ctx, account)
	if err != nil {
		t.Fatalf("fallback without advertised resumption failed: %v", err)
	}
	defer conn.Close()
	if conn.(xmppconn.ResumableConnection).Resumed() {
		t.Fatal("fresh fallback session was reported as resumed")
	}
	if srv.connectionCount() < 2 {
		t.Fatalf("connections = %d, want an unavailable resume plus a fresh session", srv.connectionCount())
	}
	if methods := srv.authenticationMethods(); len(methods) < 2 || methods[0] != "PLAIN" || methods[1] != "PLAIN" {
		t.Fatalf("fallback authentication = %v", methods)
	}
	if saved := store.current(); saved != nil {
		t.Fatalf("server without stream management stored resumable state: %#v", saved)
	}
}

func TestLiveSessionFallsBackAfterDirectTLSResumptionUnavailable(t *testing.T) {
	cfg := defaultPeerConfig()
	cfg.directTLS = true
	cfg.omitSM = true
	srv := newScriptedXMPPServer(t, cfg)
	account := identity.MustParseJID("me@example.com")
	store := &memoryResumeStore{session: &xmppconn.ResumableSession{
		StreamID: "stale-direct-stream", Account: account.String(), Inbound: 1, ExpiresAt: time.Now().Add(time.Minute),
	}}
	dialer := srv.dialer("secret")
	dialer.Store = store
	dialer.PingInterval = time.Hour
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	conn, err := dialer.Dial(ctx, account)
	if err != nil {
		t.Fatalf("direct-TLS fallback failed: %v", err)
	}
	defer conn.Close()
	if conn.(xmppconn.ResumableConnection).Resumed() {
		t.Fatal("fresh direct-TLS fallback was reported as resumed")
	}
	if srv.connectionCount() < 2 {
		t.Fatalf("connections = %d, want an unavailable resume plus a fresh session", srv.connectionCount())
	}
	if methods := srv.authenticationMethods(); len(methods) < 2 || methods[0] != "PLAIN" || methods[1] != "PLAIN" {
		t.Fatalf("fresh direct-TLS fallback authentication = %v", methods)
	}
	if saved := store.current(); saved != nil {
		t.Fatalf("server without stream management stored resumable state: %#v", saved)
	}
}

func TestLiveSessionContinuesWithoutStreamManagement(t *testing.T) {
	for _, tc := range []struct {
		name string
		cfg  func(*peerConfig)
	}{
		{name: "not advertised", cfg: func(cfg *peerConfig) { cfg.offerSM = false }},
		{name: "enable rejected", cfg: func(cfg *peerConfig) { cfg.failSMEnable = true }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := defaultPeerConfig()
			tc.cfg(&cfg)
			srv := newScriptedXMPPServer(t, cfg)
			dialer := srv.dialer("secret")
			dialer.PingInterval = time.Hour
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()

			conn, err := dialer.Dial(ctx, identity.MustParseJID("me@example.com"))
			if err != nil {
				t.Fatalf("Dial failed: %v", err)
			}
			defer conn.Close()
			if srv.streamManagementEnabled() {
				t.Fatal("server unexpectedly enabled stream management")
			}
			msg := xmppwire.New(xmppwire.NSClient, "message").SetAttr("to", "peer@example.com").SetAttr("id", "no-sm")
			if err := conn.Send(ctx, msg); err != nil {
				t.Fatalf("Send without stream management failed: %v", err)
			}
			if !srv.waitFor(time.Second, func() bool { return len(srv.receivedLocal("message")) == 1 }) {
				t.Fatal("message was not written to the server")
			}
		})
	}
}

func TestLiveSessionCarbonsErrorIsNonFatal(t *testing.T) {
	cfg := defaultPeerConfig()
	cfg.carbonsError = true
	srv := newScriptedXMPPServer(t, cfg)
	dialer := srv.dialer("secret")
	dialer.PingInterval = time.Hour
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	conn, err := dialer.Dial(ctx, identity.MustParseJID("me@example.com"))
	if err != nil {
		t.Fatalf("Dial failed because optional carbons errored: %v", err)
	}
	defer conn.Close()
	if !srv.waitFor(time.Second, func() bool {
		for _, node := range srv.receivedLocal("iq") {
			if node.child("urn:xmpp:carbons:2", "enable") != nil {
				return true
			}
		}
		return false
	}) {
		t.Fatal("carbons enable request was not sent")
	}
}

func TestLiveSessionAnswersPingAndRejectsUnknownIQ(t *testing.T) {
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

	srv.sendRawStanza(`<iq xmlns='jabber:client' type='get' id='server-ping' from='example.com'><ping xmlns='urn:xmpp:ping'/></iq>`)
	if !srv.waitFor(2*time.Second, func() bool {
		for _, node := range srv.receivedLocal("iq") {
			if node.attr("id") == "server-ping" && node.attr("type") == "result" {
				return true
			}
		}
		return false
	}) {
		t.Fatal("client did not answer a server ping")
	}

	srv.sendRawStanza(`<iq xmlns='jabber:client' type='get' id='server-unknown' from='example.com'><unknown xmlns='urn:example:test'/></iq>`)
	if !srv.waitFor(2*time.Second, func() bool {
		for _, node := range srv.receivedLocal("iq") {
			if node.attr("id") == "server-unknown" && node.attr("type") == "error" {
				return node.child("jabber:client", "error") != nil || len(node.Children) > 0
			}
		}
		return false
	}) {
		t.Fatal("client did not reject an unknown IQ get")
	}
}

func TestLiveSessionDoesNotAutoReplyToInboundIQSet(t *testing.T) {
	srv := newScriptedXMPPServer(t, defaultPeerConfig())
	dialer := srv.dialer("secret")
	dialer.PingInterval = time.Hour
	dialer.AckTimeout = 2 * time.Second
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	conn, err := dialer.Dial(ctx, identity.MustParseJID("me@example.com"))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	srv.sendRawStanza(`<iq xmlns='jabber:client' type='set' id='server-set-1' from='example.com'><unknown xmlns='urn:example:test'/></iq>`)
	stanza, err := conn.Next(ctx)
	if err != nil {
		t.Fatalf("Next failed: %v", err)
	}
	if stanza.Attr("type") != "set" || stanza.Attr("id") != "server-set-1" {
		t.Fatalf("received stanza = %#v", stanza)
	}
	// The transport must leave IQ set handling to the engine. A synthetic
	// Mellium service-unavailable reply here would be uncounted by XEP-0198 and
	// make the server's next acknowledgement exceed the client's sent count.
	time.Sleep(100 * time.Millisecond)
	for _, node := range srv.receivedLocal("iq") {
		if node.attr("id") == "server-set-1" {
			t.Fatalf("transport sent an unexpected IQ response: %#v", node)
		}
	}

	msg := xmppwire.New(xmppwire.NSClient, "message").SetAttr("to", "peer@example.com").SetAttr("id", "after-set")
	if err := conn.Send(ctx, msg); err != nil {
		t.Fatalf("stream became unusable after inbound IQ set: %v", err)
	}
}

func TestLiveSessionLivenessFailureClosesConnection(t *testing.T) {
	cfg := defaultPeerConfig()
	cfg.answerPings = false
	srv := newScriptedXMPPServer(t, cfg)
	dialer := srv.dialer("secret")
	dialer.PingInterval = 50 * time.Millisecond
	dialer.PingTimeout = 50 * time.Millisecond
	dialer.AckTimeout = time.Second
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	conn, err := dialer.Dial(ctx, identity.MustParseJID("me@example.com"))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if !srv.waitFor(time.Second, func() bool {
		for _, node := range srv.receivedLocal("iq") {
			if node.child("urn:xmpp:ping", "ping") != nil {
				return true
			}
		}
		return false
	}) {
		t.Fatal("liveness ping was not sent")
	}
	nextDone := make(chan error, 1)
	go func() {
		_, err := conn.Next(ctx)
		nextDone <- err
	}()
	select {
	case err := <-nextDone:
		if err == nil {
			t.Fatal("Next succeeded after failed liveness check")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("failed liveness check did not close the connection")
	}
}

func TestLiveSessionCloseIsIdempotentAndWakesReaders(t *testing.T) {
	srv := newScriptedXMPPServer(t, defaultPeerConfig())
	dialer := srv.dialer("secret")
	dialer.PingInterval = time.Hour
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	conn, err := dialer.Dial(ctx, identity.MustParseJID("me@example.com"))
	if err != nil {
		t.Fatal(err)
	}
	nextDone := make(chan error, 1)
	go func() {
		_, err := conn.Next(ctx)
		nextDone <- err
	}()
	if err := conn.Close(); err != nil {
		t.Fatalf("first Close failed: %v", err)
	}
	if err := conn.Close(); err != nil {
		t.Fatalf("second Close failed: %v", err)
	}
	select {
	case <-nextDone:
	case <-time.After(2 * time.Second):
		t.Fatal("Close did not unblock Next")
	}
	if err := conn.Send(ctx, xmppwire.New(xmppwire.NSClient, "message")); err == nil {
		t.Fatal("Send succeeded on a closed connection")
	}
}

func TestLiveSessionLivenessPingKeepsHealthyStreamAlive(t *testing.T) {
	srv := newScriptedXMPPServer(t, defaultPeerConfig())
	dialer := srv.dialer("secret")
	dialer.PingInterval = 40 * time.Millisecond
	dialer.PingTimeout = 200 * time.Millisecond
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	conn, err := dialer.Dial(ctx, identity.MustParseJID("me@example.com"))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if !srv.waitFor(time.Second, func() bool {
		for _, node := range srv.receivedLocal("iq") {
			if node.child("urn:xmpp:ping", "ping") != nil {
				return true
			}
		}
		return false
	}) {
		t.Fatal("liveness ping was not sent")
	}
	// Wait through another interval to prove answered pings do not tear down
	// the stream, then use it normally.
	time.Sleep(90 * time.Millisecond)
	msg := xmppwire.New(xmppwire.NSClient, "message").SetAttr("to", "peer@example.com")
	if err := conn.Send(ctx, msg); err != nil {
		t.Fatalf("healthy stream was closed by liveness checks: %v", err)
	}
}

func TestLiveSessionAnswersServerAcknowledgementRequest(t *testing.T) {
	srv := newScriptedXMPPServer(t, defaultPeerConfig())
	dialer := srv.dialer("secret")
	dialer.PingInterval = time.Hour
	dialer.AckTimeout = time.Second
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	conn, err := dialer.Dial(ctx, identity.MustParseJID("me@example.com"))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	srv.requestAck()
	if !srv.waitFor(time.Second, func() bool { return len(srv.incomingAcks()) > 0 }) {
		t.Fatal("client did not answer a server acknowledgement request")
	}
	msg := xmppwire.New(xmppwire.NSClient, "message").SetAttr("to", "peer@example.com").SetAttr("id", "after-r")
	if err := conn.Send(ctx, msg); err != nil {
		t.Fatalf("stream did not remain usable after answering <r/>: %v", err)
	}
}

func TestLiveSessionAcknowledgementsNeverMoveBackwards(t *testing.T) {
	srv := newScriptedXMPPServer(t, defaultPeerConfig())
	dialer := srv.dialer("secret")
	dialer.PingInterval = time.Hour
	dialer.AckTimeout = time.Second
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, err := dialer.Dial(ctx, identity.MustParseJID("me@example.com"))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ackConn := conn.(xmppconn.AckConnection)

	const count = 24
	stanzas := make([]*xmppwire.Element, 0, count)
	for len(stanzas) < count {
		srv.sendMessage("a", "peer@example.com", "message")
		readCtx, readCancel := context.WithTimeout(ctx, time.Second)
		stanza, err := conn.Next(readCtx)
		readCancel()
		if err != nil {
			t.Fatal(err)
		}
		if stanza.Name.Local == "message" {
			stanzas = append(stanzas, stanza)
		} else {
			_ = ackConn.Acknowledge(stanza)
		}
	}
	for _, stanza := range stanzas {
		if err := ackConn.Acknowledge(stanza); err != nil {
			t.Fatalf("acknowledging inbound stanza: %v", err)
		}
	}
	// Request several acknowledgements after the handled count reached its
	// final value; replies must never regress and the last must cover all
	// inbound stanzas including the initial carbons IQ result.
	for i := 0; i < 4; i++ {
		srv.requestAck()
	}
	if !srv.waitFor(3*time.Second, func() bool {
		acks := srv.incomingAcks()
		return len(acks) > 0 && acks[len(acks)-1] == count+1
	}) {
		t.Fatalf("client did not deliver final handled count: %v", srv.incomingAcks())
	}
	acks := srv.incomingAcks()
	for i := 1; i < len(acks); i++ {
		if acks[i] < acks[i-1] {
			t.Fatalf("handled count moved backwards: %v", acks)
		}
	}
}

func TestLiveSessionSkipsExpiredStoredResumption(t *testing.T) {
	srv := newScriptedXMPPServer(t, defaultPeerConfig())
	account := identity.MustParseJID("me@example.com")
	store := &memoryResumeStore{session: &xmppconn.ResumableSession{
		StreamID: "expired-stream", Account: account.String(), ExpiresAt: time.Now().Add(-time.Minute),
	}}
	dialer := srv.dialer("secret")
	dialer.Store = store
	dialer.PingInterval = time.Hour
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	conn, err := dialer.Dial(ctx, account)
	if err != nil {
		t.Fatalf("Dial with expired resumption state failed: %v", err)
	}
	defer conn.Close()
	if conn.(xmppconn.ResumableConnection).Resumed() || srv.wasResumed() {
		t.Fatal("expired resumption state was used")
	}
	if methods := srv.authenticationMethods(); len(methods) != 1 {
		t.Fatalf("authentication methods = %v, want fresh login", methods)
	}
}

func TestResumedStreamProcessesImmediateStanzaWithCarriedCounter(t *testing.T) {
	cfg := defaultPeerConfig()
	retransmitted := `<message xmlns='jabber:client' type='chat' id='retransmitted-1' from='peer@example.org/phone' to='me@example.com/phone'><body>missed</body></message>`
	cfg.resumeRaw = retransmitted
	srv := newScriptedXMPPServer(t, cfg)
	account := identity.MustParseJID("me@example.com")
	store := &memoryResumeStore{session: &xmppconn.ResumableSession{
		StreamID: "stream-old", Account: account.String(), Inbound: 5, ExpiresAt: time.Now().Add(time.Minute),
	}}
	srv.mu.Lock()
	srv.savedStreamID = "stream-old"
	srv.mu.Unlock()
	dialer := srv.dialer("secret")
	dialer.Store = store
	dialer.PingInterval = time.Hour
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	conn, err := dialer.Dial(ctx, account)
	if err != nil {
		t.Fatalf("Dial failed: %v", err)
	}
	defer conn.Close()
	stanza, err := conn.Next(ctx)
	if err != nil {
		t.Fatalf("Next failed: %v", err)
	}
	if stanza.Attr("id") != "retransmitted-1" {
		t.Fatalf("stanza id = %q", stanza.Attr("id"))
	}
	ack, ok := conn.(xmppconn.AckConnection)
	if !ok {
		t.Fatal("connection does not support Acknowledge")
	}
	if err := ack.Acknowledge(stanza); err != nil {
		t.Fatalf("Acknowledge failed: %v", err)
	}
	if !srv.waitFor(2*time.Second, func() bool {
		acks := srv.incomingAcks()
		return len(acks) > 0 && acks[len(acks)-1] == 6
	}) {
		t.Fatalf("incoming acknowledgements = %v, want final h=6", srv.incomingAcks())
	}
}

func TestResumedStreamRetransmitsUnacknowledgedOutboundStanzas(t *testing.T) {
	srv := newScriptedXMPPServer(t, defaultPeerConfig())
	account := identity.MustParseJID("me@example.com")
	first := xmppwire.New(xmppwire.NSClient, "message").SetAttr("to", "peer@example.org").SetAttr("type", "chat").SetAttr("id", "first")
	first.Add(xmppwire.WithText(xmppwire.NSClient, "body", "one"))
	second := xmppwire.New(xmppwire.NSClient, "message").SetAttr("to", "peer@example.org").SetAttr("type", "chat").SetAttr("id", "second")
	second.Add(xmppwire.WithText(xmppwire.NSClient, "body", "two"))
	store := &memoryResumeStore{session: &xmppconn.ResumableSession{
		StreamID: "stream-old", Account: account.String(), Sent: 2,
		Unacked:   []xmppconn.ResumableStanza{{Seq: 1, Stanza: first}, {Seq: 2, Stanza: second}},
		ExpiresAt: time.Now().Add(time.Minute),
	}}
	srv.mu.Lock()
	srv.savedStreamID = "stream-old"
	srv.mu.Unlock()
	dialer := srv.dialer("secret")
	dialer.Store = store
	dialer.PingInterval = time.Hour
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	conn, err := dialer.Dial(ctx, account)
	if err != nil {
		t.Fatalf("Dial failed: %v", err)
	}
	defer conn.Close()
	if !srv.waitFor(2*time.Second, func() bool {
		srv.mu.Lock()
		defer srv.mu.Unlock()
		return srv.clientStanzas >= 2
	}) {
		t.Fatal("unacknowledged stanzas were not retransmitted")
	}
	ids := map[string]bool{}
	for _, msg := range srv.receivedLocal("message") {
		ids[msg.attr("id")] = true
	}
	if !ids["first"] || !ids["second"] {
		t.Fatalf("retransmitted message ids = %v", ids)
	}
	deadline := time.Now().Add(2 * time.Second)
	for {
		saved := store.current()
		if saved == nil || len(saved.Unacked) == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("acknowledged stanzas remained in the resumption queue: %#v acks=%v", saved, srv.incomingAcks())
		}
		time.Sleep(5 * time.Millisecond)
	}
}
