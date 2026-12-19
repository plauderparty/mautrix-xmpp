package xmppclient

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/xml"
	"fmt"
	"io"
	"math/big"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"mellium.im/xmpp"
	"mellium.im/xmpp/jid"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
)

const (
	testNamespaceStream           = "http://etherx.jabber.org/streams"
	testNamespaceTLS              = "urn:ietf:params:xml:ns:xmpp-tls"
	testNamespaceSASL             = "urn:ietf:params:xml:ns:xmpp-sasl"
	testNamespaceBind             = "urn:ietf:params:xml:ns:xmpp-bind"
	testNamespaceStanzas          = "urn:ietf:params:xml:ns:xmpp-stanzas"
	testNamespaceStreamManagement = "urn:xmpp:sm:3"
)

type peerConfig struct {
	domain        string
	username      string
	password      string
	offerStartTLS bool
	directTLS     bool
	offerSM       bool
	omitPreAuthSM bool
	failSMEnable  bool
	autoAck       bool
	answerPings   bool
	carbonsError  bool
	refuseResume  bool
	resumeRaw     string
	omitBind      bool
	bindJID       string
}

func defaultPeerConfig() peerConfig {
	return peerConfig{
		domain:        "example.com",
		username:      "me",
		password:      "secret",
		offerStartTLS: true,
		offerSM:       true,
		autoAck:       true,
		answerPings:   true,
	}
}

type peerNode struct {
	XMLName  xml.Name
	Attrs    []xml.Attr `xml:",any,attr"`
	Text     string     `xml:",chardata"`
	Children []peerNode `xml:",any"`
}

func (n peerNode) attr(local string) string {
	for _, attr := range n.Attrs {
		if attr.Name.Local == local {
			return attr.Value
		}
	}
	return ""
}

func (n peerNode) child(space, local string) *peerNode {
	for i := range n.Children {
		child := &n.Children[i]
		if child.XMLName.Local == local && (space == "" || child.XMLName.Space == space) {
			return child
		}
	}
	return nil
}

type peerConnection struct {
	conn    net.Conn
	writeMu sync.Mutex
}

func (c *peerConnection) writeString(s string) error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	_ = c.conn.SetWriteDeadline(time.Now().Add(3 * time.Second))
	_, err := io.WriteString(c.conn, s)
	_ = c.conn.SetWriteDeadline(time.Time{})
	return err
}

func (c *peerConnection) close() {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	_ = c.conn.Close()
}

type scriptedXMPPServer struct {
	t        *testing.T
	cfg      peerConfig
	listener net.Listener
	cert     tls.Certificate
	roots    *x509.CertPool

	mu            sync.Mutex
	notify        chan struct{}
	active        *peerConnection
	connections   int
	received      []peerNode
	clientAcks    []uint64
	authMethods   []string
	authSentPlain bool
	startTLSSeen  bool
	smEnabled     bool
	clientStanzas uint64
	serverStanzas uint64
	autoAck       bool
	answerPings   bool
	savedStreamID string
	resumed       bool
	lastResumeH   uint64
	serverClosed  atomic.Bool
}

func newScriptedXMPPServer(t *testing.T, cfg peerConfig) *scriptedXMPPServer {
	t.Helper()
	cert, roots := makePeerCertificate(t, cfg.domain)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s := &scriptedXMPPServer{
		t: t, cfg: cfg, listener: listener, cert: cert, roots: roots,
		notify:      make(chan struct{}),
		autoAck:     cfg.autoAck,
		answerPings: cfg.answerPings,
	}
	go s.acceptLoop()
	t.Cleanup(func() {
		s.serverClosed.Store(true)
		_ = listener.Close()
		s.mu.Lock()
		if s.active != nil {
			s.active.close()
		}
		s.mu.Unlock()
	})
	return s
}

func (s *scriptedXMPPServer) acceptLoop() {
	for {
		conn, err := s.listener.Accept()
		if err != nil {
			return
		}
		if s.serverClosed.Load() {
			_ = conn.Close()
			return
		}
		s.mu.Lock()
		s.connections++
		s.mu.Unlock()
		go s.handleConnection(conn)
	}
}

func (s *scriptedXMPPServer) signalLocked() {
	close(s.notify)
	s.notify = make(chan struct{})
}

func (s *scriptedXMPPServer) setActive(conn net.Conn) *peerConnection {
	pc := &peerConnection{conn: conn}
	s.mu.Lock()
	s.active = pc
	s.signalLocked()
	s.mu.Unlock()
	return pc
}

func (s *scriptedXMPPServer) clearActive(pc *peerConnection) {
	s.mu.Lock()
	if s.active == pc {
		s.active = nil
	}
	s.signalLocked()
	s.mu.Unlock()
}

func (s *scriptedXMPPServer) handleConnection(raw net.Conn) {
	pc := s.setActive(raw)
	defer func() {
		s.clearActive(pc)
		pc.close()
	}()

	var dec *xml.Decoder
	if s.cfg.directTLS {
		tlsConn := tls.Server(raw, &tls.Config{Certificates: []tls.Certificate{s.cert}, MinVersion: tls.VersionTLS12})
		if err := tlsConn.Handshake(); err != nil {
			return
		}
		raw = tlsConn
		pc.conn = tlsConn
		dec = xml.NewDecoder(tlsConn)
		if err := s.expectStreamHeader(dec); err != nil {
			return
		}
	} else {
		// Plain stream and StartTLS.
		dec = xml.NewDecoder(raw)
		if err := s.expectStreamHeader(dec); err != nil {
			return
		}
		if !s.cfg.offerStartTLS {
			_ = pc.writeString(s.streamHeader(randomID()) + s.features(`<mechanisms xmlns='`+testNamespaceSASL+`'><mechanism>PLAIN</mechanism></mechanisms>`))
			// A client that refuses cleartext credentials must close without
			// sending an authentication element. Record it if it does not.
			if node, err := readPeerNode(dec); err == nil && node.XMLName.Local == "auth" {
				s.mu.Lock()
				s.authMethods = append(s.authMethods, node.attr("mechanism"))
				s.signalLocked()
				s.mu.Unlock()
			}
			return
		}
		if err := pc.writeString(s.streamHeader(randomID()) + s.features(`<starttls xmlns='`+testNamespaceTLS+`'><required/></starttls>`)); err != nil {
			return
		}
		node, err := readPeerNode(dec)
		if err != nil || node.XMLName.Local != "starttls" {
			return
		}
		s.mu.Lock()
		s.startTLSSeen = true
		s.signalLocked()
		s.mu.Unlock()
		if err := pc.writeString(`<proceed xmlns='` + testNamespaceTLS + `'/>`); err != nil {
			return
		}

		tlsConn := tls.Server(raw, &tls.Config{Certificates: []tls.Certificate{s.cert}, MinVersion: tls.VersionTLS12})
		if err := tlsConn.Handshake(); err != nil {
			return
		}
		raw = tlsConn
		pc.conn = tlsConn
		dec = xml.NewDecoder(tlsConn)
		if err := s.expectStreamHeader(dec); err != nil {
			return
		}
	}

	var featureOrder []string
	if s.cfg.offerSM && !s.cfg.omitPreAuthSM {
		featureOrder = append(featureOrder, `<sm xmlns='`+testNamespaceStreamManagement+`'/>`)
	}
	featureOrder = append(featureOrder, `<mechanisms xmlns='`+testNamespaceSASL+`'><mechanism>PLAIN</mechanism></mechanisms>`)
	featureOrder = append(featureOrder, `<bind xmlns='`+testNamespaceBind+`'/>`)
	if err := pc.writeString(s.streamHeader(randomID()) + s.features(strings.Join(featureOrder, ""))); err != nil {
		return
	}

	node, err := readPeerNode(dec)
	if err != nil {
		return
	}
	if node.XMLName.Local == "resume" && node.XMLName.Space == testNamespaceStreamManagement {
		s.handleResume(pc, node)
		if s.cfg.refuseResume {
			return
		}
		// The session is resumed; no further negotiation is needed.
		s.receiveLoop(pc, dec)
		return
	}
	if node.XMLName.Local != "auth" || node.XMLName.Space != testNamespaceSASL {
		return
	}
	method := node.attr("mechanism")
	s.mu.Lock()
	s.authMethods = append(s.authMethods, method)
	s.signalLocked()
	s.mu.Unlock()
	authOK := method == "PLAIN"
	if authOK {
		s.mu.Lock()
		s.authSentPlain = true
		s.mu.Unlock()
		decoded, err := base64.StdEncoding.DecodeString(strings.TrimSpace(node.Text))
		if err != nil {
			authOK = false
		} else {
			parts := bytes.Split(decoded, []byte{0})
			authOK = len(parts) == 3 && string(parts[1]) == s.cfg.username && string(parts[2]) == s.cfg.password
		}
	}
	if !authOK {
		_ = pc.writeString(`<failure xmlns='` + testNamespaceSASL + `'><not-authorized/><text>bad credentials</text></failure>`)
		return
	}
	if err := pc.writeString(`<success xmlns='` + testNamespaceSASL + `'/>`); err != nil {
		return
	}

	// New stream after SASL.
	dec = xml.NewDecoder(raw)
	if err := s.expectStreamHeader(dec); err != nil {
		return
	}
	postAuthFeatures := ""
	if !s.cfg.omitBind {
		postAuthFeatures = `<bind xmlns='` + testNamespaceBind + `'/>`
	}
	if s.cfg.offerSM {
		postAuthFeatures += `<sm xmlns='` + testNamespaceStreamManagement + `'/>`
	}
	if err := pc.writeString(s.streamHeader(randomID()) + s.features(postAuthFeatures)); err != nil {
		return
	}

	bind, err := readPeerNode(dec)
	if err != nil || bind.XMLName.Local != "iq" {
		return
	}
	resource := "test"
	if bound := bind.child(testNamespaceBind, "bind"); bound != nil {
		if requested := bound.child(testNamespaceBind, "resource"); requested != nil && requested.Text != "" {
			resource = requested.Text
		}
	}
	jidValue := s.cfg.username + "@" + s.cfg.domain + "/" + resource
	if s.cfg.bindJID != "" {
		jidValue = s.cfg.bindJID
	}
	payload := ""
	if jidValue != "-" {
		payload = `<jid>` + xmlEscape(jidValue) + `</jid>`
	}
	if err := pc.writeString(fmt.Sprintf(
		`<iq xmlns='jabber:client' type='result' id='%s'><bind xmlns='%s'>%s</bind></iq>`,
		xmlEscape(bind.attr("id")), testNamespaceBind, payload,
	)); err != nil {
		return
	}
	s.receiveLoop(pc, dec)
}

func (s *scriptedXMPPServer) handleResume(pc *peerConnection, node peerNode) {
	s.mu.Lock()
	s.signalLocked()
	refused := s.cfg.refuseResume || node.attr("previd") == "" || node.attr("previd") != s.savedStreamID
	streamID := ""
	if !refused {
		s.smEnabled = true
		s.resumed = true
		streamID = "stream-resumed"
		s.savedStreamID = streamID
	}
	h := s.clientStanzas
	s.mu.Unlock()
	if refused {
		_ = pc.writeString(`<failed xmlns='` + testNamespaceStreamManagement + `'><item-not-found xmlns='` + testNamespaceStanzas + `'/></failed>`)
		return
	}
	_ = pc.writeString(fmt.Sprintf(`<resumed xmlns='%s' h='%d' previd='%s' id='%s'/>`,
		testNamespaceStreamManagement, h, xmlEscape(node.attr("previd")), streamID))
	if s.cfg.resumeRaw != "" {
		s.sendStanza(s.cfg.resumeRaw)
	}
}

func (s *scriptedXMPPServer) expectStreamHeader(dec *xml.Decoder) error {
	for {
		token, err := dec.Token()
		if err != nil {
			return err
		}
		if start, ok := token.(xml.StartElement); ok && start.Name.Local == "stream" {
			return nil
		}
	}
}

func (s *scriptedXMPPServer) streamHeader(id string) string {
	return fmt.Sprintf(
		`<?xml version='1.0'?><stream:stream xmlns='jabber:client' xmlns:stream='%s' id='%s' from='%s' version='1.0'>`,
		testNamespaceStream, xmlEscape(id), xmlEscape(s.cfg.domain),
	)
}

func (s *scriptedXMPPServer) features(inner string) string {
	return `<stream:features xmlns:stream='` + testNamespaceStream + `'>` + inner + `</stream:features>`
}

func readPeerNode(dec *xml.Decoder) (peerNode, error) {
	for {
		token, err := dec.Token()
		if err != nil {
			return peerNode{}, err
		}
		if start, ok := token.(xml.StartElement); ok {
			var node peerNode
			if err := dec.DecodeElement(&node, &start); err != nil {
				return peerNode{}, err
			}
			return node, nil
		}
	}
}

func (s *scriptedXMPPServer) receiveLoop(pc *peerConnection, dec *xml.Decoder) {
	for {
		node, err := readPeerNode(dec)
		if err != nil {
			return
		}
		if node.XMLName.Space == testNamespaceStreamManagement {
			s.handleStreamElement(pc, node)
			continue
		}
		if node.XMLName.Space == testNamespaceTLS || node.XMLName.Space == testNamespaceSASL {
			continue
		}

		s.mu.Lock()
		s.received = append(s.received, node)
		isStanza := node.XMLName.Local == "message" || node.XMLName.Local == "presence" || node.XMLName.Local == "iq"
		if isStanza && s.smEnabled {
			s.clientStanzas++
		}
		stanzaNumber := s.clientStanzas
		autoAck := s.autoAck && isStanza
		answerPings := s.answerPings
		s.signalLocked()
		s.mu.Unlock()

		if autoAck && s.smEnabled {
			s.sendNonStanza(fmt.Sprintf(`<a xmlns='%s' h='%d'/>`, testNamespaceStreamManagement, stanzaNumber))
		}
		if node.XMLName.Local == "iq" {
			s.answerIQ(node, answerPings)
		}
	}
}

func (s *scriptedXMPPServer) handleStreamElement(pc *peerConnection, node peerNode) {
	switch node.XMLName.Local {
	case "enable":
		s.mu.Lock()
		enable := s.cfg.offerSM && !s.cfg.failSMEnable
		s.smEnabled = enable
		id := ""
		if enable {
			id = "stream-" + randomID()
			s.savedStreamID = id
		}
		answer := ""
		if enable {
			answer = fmt.Sprintf(`<enabled xmlns='%s' id='%s' resume='true' max='300'/>`, testNamespaceStreamManagement, id)
		} else {
			answer = `<failed xmlns='` + testNamespaceStreamManagement + `'/>`
		}
		s.signalLocked()
		s.mu.Unlock()
		_ = pc.writeString(answer)
	case "r":
		s.mu.Lock()
		answer := s.autoAck
		h := s.clientStanzas
		s.mu.Unlock()
		if answer {
			s.sendNonStanza(fmt.Sprintf(`<a xmlns='%s' h='%d'/>`, testNamespaceStreamManagement, h))
		}
	case "a":
		var h uint64
		if _, err := fmt.Sscanf(node.attr("h"), "%d", &h); err == nil {
			s.mu.Lock()
			s.clientAcks = append(s.clientAcks, h)
			s.signalLocked()
			s.mu.Unlock()
		}
	}
}

func (s *scriptedXMPPServer) answerIQ(node peerNode, answerPings bool) {
	id := node.attr("id")
	typ := node.attr("type")
	if typ != "get" && typ != "set" {
		return
	}
	if node.child("urn:xmpp:ping", "ping") != nil {
		if !answerPings {
			return
		}
		s.sendStanza(fmt.Sprintf(`<iq xmlns='jabber:client' type='result' id='%s'/>`, xmlEscape(id)))
		return
	}
	if node.child("urn:xmpp:carbons:2", "enable") != nil {
		if s.cfg.carbonsError {
			s.sendStanza(fmt.Sprintf(`<iq xmlns='jabber:client' type='error' id='%s'><error type='cancel'><service-unavailable xmlns='%s'/></error></iq>`, xmlEscape(id), testNamespaceStanzas))
			return
		}
	}
	s.sendStanza(fmt.Sprintf(`<iq xmlns='jabber:client' type='result' id='%s'/>`, xmlEscape(id)))
}

func (s *scriptedXMPPServer) sendNonStanza(raw string) {
	s.mu.Lock()
	pc := s.active
	s.mu.Unlock()
	if pc != nil {
		_ = pc.writeString(raw)
	}
}

// sendStanza writes one stanza and counts it toward the server-to-client
// stream management sequence when stream management is active.
func (s *scriptedXMPPServer) sendStanza(raw string) {
	s.mu.Lock()
	pc := s.active
	if s.smEnabled {
		s.serverStanzas++
	}
	s.mu.Unlock()
	if pc != nil {
		_ = pc.writeString(raw)
	}
}

func (s *scriptedXMPPServer) sendMessage(id, from, body string) {
	s.sendStanza(fmt.Sprintf(
		`<message xmlns='jabber:client' type='chat' id='%s' from='%s'><body>%s</body></message>`,
		xmlEscape(id), xmlEscape(from), xmlEscape(body),
	))
}

func (s *scriptedXMPPServer) sendRawStanza(raw string) {
	s.sendStanza(raw)
}

func (s *scriptedXMPPServer) requestAck() {
	s.sendNonStanza(`<r xmlns='` + testNamespaceStreamManagement + `'/>`)
}

func (s *scriptedXMPPServer) setAutoAck(value bool) {
	s.mu.Lock()
	s.autoAck = value
	s.mu.Unlock()
}

func (s *scriptedXMPPServer) dropConnection() {
	s.mu.Lock()
	pc := s.active
	s.mu.Unlock()
	if pc != nil {
		pc.close()
	}
}

func (s *scriptedXMPPServer) waitFor(timeout time.Duration, check func() bool) bool {
	s.t.Helper()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	for {
		s.mu.Lock()
		notify := s.notify
		s.mu.Unlock()
		if check() {
			return true
		}
		select {
		case <-notify:
		case <-timer.C:
			return false
		}
	}
}

func (s *scriptedXMPPServer) receivedLocal(local string) []peerNode {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []peerNode
	for _, node := range s.received {
		if node.XMLName.Local == local {
			out = append(out, node)
		}
	}
	return out
}

func (s *scriptedXMPPServer) incomingAcks() []uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]uint64(nil), s.clientAcks...)
}

func (s *scriptedXMPPServer) startedWithTLS() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.startTLSSeen
}

func (s *scriptedXMPPServer) authenticationMethods() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.authMethods...)
}

func (s *scriptedXMPPServer) streamManagementEnabled() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.smEnabled
}

func (s *scriptedXMPPServer) connectionCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.connections
}

func (s *scriptedXMPPServer) wasResumed() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.resumed
}

func (s *scriptedXMPPServer) dialer(password string) *Dialer {
	account := mustPeerJID(s.cfg.username + "@" + s.cfg.domain)
	return &Dialer{
		Creds: Credentials{
			Account:  account,
			Password: password,
			TLSConfig: &tls.Config{
				RootCAs: s.roots,
			},
		},
		dialSession: func(ctx context.Context, location, origin jid.JID, state xmpp.SessionState, negotiate xmpp.Negotiator) (*xmpp.Session, error) {
			var conn net.Conn
			var err error
			if s.cfg.directTLS {
				tlsDialer := &tls.Dialer{
					NetDialer: &net.Dialer{},
					Config: &tls.Config{
						RootCAs:    s.roots,
						ServerName: s.cfg.domain,
						MinVersion: tls.VersionTLS12,
					},
				}
				conn, err = tlsDialer.DialContext(ctx, "tcp", s.listener.Addr().String())
			} else {
				var d net.Dialer
				conn, err = d.DialContext(ctx, "tcp", s.listener.Addr().String())
			}
			if err != nil {
				return nil, err
			}
			return xmpp.NewSession(ctx, location, origin, conn, state, negotiate)
		},
	}
}

func mustPeerJID(raw string) identity.JID {
	return identity.MustParseJID(raw)
}

func makePeerCertificate(t *testing.T, domain string) (tls.Certificate, *x509.CertPool) {
	t.Helper()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	caTemplate := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "mautrix-xmpp test CA"},
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTemplate, caTemplate, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatal(err)
	}
	serverKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	serverTemplate := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: domain},
		DNSNames:     []string{domain},
		NotBefore:    now.Add(-time.Hour),
		NotAfter:     now.Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	serverDER, err := x509.CreateCertificate(rand.Reader, serverTemplate, caCert, &serverKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	roots.AddCert(caCert)
	return tls.Certificate{Certificate: [][]byte{serverDER, caDER}, PrivateKey: serverKey}, roots
}

func xmlEscape(value string) string {
	var buf bytes.Buffer
	_ = xml.EscapeText(&buf, []byte(value))
	return buf.String()
}

var randomCounter atomic.Uint64

func randomID() string {
	return fmt.Sprintf("id-%d", randomCounter.Add(1))
}
