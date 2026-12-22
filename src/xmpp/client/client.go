// Package xmppclient adapts a Mellium XMPP session to the account engine's
// transport contract. TLS is mandatory before SASL, and optional protocol
// features are used only after negotiation.
package xmppclient

import (
	"context"
	"crypto/tls"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rs/zerolog"
	"golang.org/x/net/idna"
	"mellium.im/sasl"
	"mellium.im/xmpp"
	"mellium.im/xmpp/dial"
	"mellium.im/xmpp/jid"
	"mellium.im/xmpp/stream"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	_ "github.com/mautrix-xmpp/mautrix-xmpp/src/internal/logsafe"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/xmpp/conn"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/xmpp/wire"
)

const (
	defaultPingInterval = 5 * time.Minute
	defaultPingTimeout  = 15 * time.Second
	defaultAckTimeout   = 30 * time.Second
	defaultWriteTimeout = 30 * time.Second
	featureTimeout      = 5 * time.Second
	maxQueuedEventBytes = 8 << 20
	maxUnackedStanzas   = 256
	maxUnackedBytes     = 8 << 20
	streamCounterMod    = uint64(1) << 32
)

// PresenceOptions is shared with the wire presence builder.
type PresenceOptions = xmppwire.PresenceOptions

// Credentials configures one XMPP account. Password is held in memory only for
// the lifetime of the dialer and is never included in errors.
type Credentials struct {
	Account  identity.JID
	Password string
	// TLSConfig may override ServerName and root CAs. MinVersion is raised to
	// TLS 1.2 if unset. InsecureSkipVerify is rejected by Dial.
	TLSConfig *tls.Config
	// Presence configures the account's initial available presence.
	Presence PresenceOptions
}

// Dialer implements the engine transport contract.
type Dialer struct {
	Creds        Credentials
	Log          zerolog.Logger
	PingInterval time.Duration
	PingTimeout  time.Duration
	AckTimeout   time.Duration
	// Store enables XEP-0198 stream resumption. Without it, acknowledgements
	// still work but fresh sessions are always established.
	Store xmppconn.ResumptionStore

	// dialSession is overridden by in-package tests to connect to a scripted
	// server without DNS/service discovery. Session negotiation itself remains
	// the real Mellium implementation.
	dialSession func(context.Context, jid.JID, jid.JID, xmpp.SessionState, xmpp.Negotiator) (*xmpp.Session, error)
}

var _ xmppconn.Dialer = (*Dialer)(nil)

func (d *Dialer) Dial(ctx context.Context, account identity.JID) (xmppconn.Connection, error) {
	conn, err := d.dial(ctx, account, true)
	if err != nil && (errors.Is(err, errStreamResumeRejected) || errors.Is(err, errStreamResumeUnavailable)) && d.Store != nil {
		// The old stream is gone or the server no longer offers resumption.
		// Discard its identifier and authenticate a fresh session; resumption
		// must never fall through into binding a new resource.
		if delErr := d.Store.DeleteResumableSession(ctx, account.Bare()); delErr != nil {
			d.Log.Warn().Err(delErr).Msg("Failed to remove unusable resumable stream state")
		}
		return d.dial(ctx, account, false)
	}
	return conn, err
}

func (d *Dialer) saslFeature() xmpp.StreamFeature {
	return xmpp.SASL("", d.Creds.Password,
		sasl.ScramSha256Plus, sasl.ScramSha256,
		sasl.ScramSha1Plus, sasl.ScramSha1,
		sasl.Plain,
	)
}

// prepareTLSConfig validates caller-supplied TLS policy and returns a safe
// configuration plus the DNS/TLS form of the XMPP service domain. It never
// permits certificate verification to be disabled or TLS below 1.2.
func prepareTLSConfig(creds Credentials) (*tls.Config, string, error) {
	tlsConfig := creds.TLSConfig
	if tlsConfig == nil {
		tlsConfig = &tls.Config{}
	} else {
		tlsConfig = tlsConfig.Clone()
	}
	if tlsConfig.InsecureSkipVerify {
		return nil, "", errors.New("TLS certificate verification cannot be disabled")
	}
	if tlsConfig.MinVersion == 0 {
		tlsConfig.MinVersion = tls.VersionTLS12
	}
	if tlsConfig.MinVersion < tls.VersionTLS12 {
		return nil, "", errors.New("TLS 1.2 or newer is required")
	}
	if tlsConfig.MaxVersion != 0 && tlsConfig.MaxVersion < tls.VersionTLS12 {
		return nil, "", errors.New("TLS 1.2 or newer is required")
	}
	if tlsConfig.Renegotiation != tls.RenegotiateNever {
		return nil, "", errors.New("TLS renegotiation is not allowed")
	}
	if err := validateCipherSuites(tlsConfig.CipherSuites); err != nil {
		return nil, "", err
	}
	networkDomain, err := prepareNetworkDomain(creds.Account.Domain)
	if err != nil {
		return nil, "", err
	}
	if tlsConfig.ServerName != "" {
		candidate, err := normalizeTLSName(tlsConfig.ServerName)
		if err != nil || !strings.EqualFold(candidate, networkDomain) {
			return nil, "", errors.New("TLS ServerName must match the XMPP service domain")
		}
	}
	tlsConfig.ServerName = networkDomain
	return tlsConfig, networkDomain, nil
}

func validateCipherSuites(suites []uint16) error {
	if len(suites) == 0 {
		return nil
	}
	insecure := make(map[uint16]struct{})
	for _, suite := range tls.InsecureCipherSuites() {
		insecure[suite.ID] = struct{}{}
	}
	secure := make(map[uint16]struct{})
	for _, suite := range tls.CipherSuites() {
		secure[suite.ID] = struct{}{}
	}
	for _, id := range suites {
		if _, bad := insecure[id]; bad {
			return fmt.Errorf("insecure TLS cipher suite 0x%04x is not allowed", id)
		}
		if _, ok := secure[id]; !ok {
			return fmt.Errorf("unsupported TLS cipher suite 0x%04x", id)
		}
	}
	return nil
}

// prepareNetworkDomain converts an XMPP domainpart into the IDNA A-label form
// used for DNS, SNI and certificate verification. Bracketed IPv6 literals are
// returned without brackets.
func prepareNetworkDomain(domain string) (string, error) {
	if strings.HasPrefix(domain, "[") && strings.HasSuffix(domain, "]") {
		ip := net.ParseIP(domain[1 : len(domain)-1])
		if ip == nil || ip.To4() != nil {
			return "", errors.New("invalid IPv6 literal domain")
		}
		return domain[1 : len(domain)-1], nil
	}
	if ip := net.ParseIP(domain); ip != nil {
		if ip.To4() == nil {
			return "", errors.New("IPv6 literal must be bracketed")
		}
		return domain, nil
	}
	ascii, err := idna.Lookup.ToASCII(domain)
	if err != nil {
		return "", fmt.Errorf("encode XMPP domain for DNS: %w", err)
	}
	return ascii, nil
}

func normalizeTLSName(name string) (string, error) {
	if strings.HasPrefix(name, "[") && strings.HasSuffix(name, "]") {
		ip := net.ParseIP(name[1 : len(name)-1])
		if ip == nil || ip.To4() != nil {
			return "", errors.New("invalid IPv6 TLS name")
		}
		return ip.String(), nil
	}
	if ip := net.ParseIP(name); ip != nil {
		return ip.String(), nil
	}
	ascii, err := idna.Lookup.ToASCII(name)
	if err != nil {
		return "", err
	}
	return ascii, nil
}

// dialNetworkSession resolves and connects using the IDNA A-label domain while
// keeping the RFC 7622 U-label JIDs as the session's XMPP addresses.
func dialNetworkSession(ctx context.Context, networkJID, location, origin jid.JID, tlsConfig *tls.Config, negotiate xmpp.Negotiator) (*xmpp.Session, error) {
	directTLSConfig := tlsConfig.Clone()
	if len(directTLSConfig.NextProtos) == 0 {
		directTLSConfig.NextProtos = []string{"xmpp-client"}
	}
	dialer := &dial.Dialer{TLSConfig: directTLSConfig}
	if net.ParseIP(networkJID.Domainpart()) != nil {
		dialer.NoLookup = true
	}
	raw, err := dialer.Dial(ctx, "tcp", networkJID)
	if err != nil {
		return nil, err
	}
	session, err := xmpp.NewSession(ctx, location, origin, raw, 0, negotiate)
	if err != nil {
		_ = raw.Close()
		return nil, err
	}
	return session, nil
}

func validateBoundSession(session *xmpp.Session, account jid.JID) error {
	if session == nil {
		return errors.New("session was not established")
	}
	local := session.LocalAddr()
	if local.Localpart() != account.Localpart() || local.Domainpart() != account.Domainpart() || local.Resourcepart() == "" {
		return errors.New("server did not bind the authenticated JID with a resource")
	}
	return nil
}

func (d *Dialer) dial(ctx context.Context, account identity.JID, allowResume bool) (xmppconn.Connection, error) {
	if !account.Bare().EqualBare(d.Creds.Account) {
		return nil, fmt.Errorf("dialer credential account does not match requested account")
	}
	if d.Creds.Password == "" {
		return nil, errors.New("XMPP password is empty")
	}
	tlsConfig, networkDomain, err := prepareTLSConfig(d.Creds)
	if err != nil {
		return nil, err
	}
	accountJID, err := jid.Parse(d.Creds.Account.Bare().String())
	if err != nil {
		return nil, fmt.Errorf("build XMPP JID: %w", err)
	}
	// DNS SRV and TLS use the IDNA A-label, while the XML stream and identity
	// layer keep the RFC 7622 U-label canonical form.
	networkJID := jid.NewUnsafe(accountJID.Localpart(), networkDomain, "").JID
	locationJID := jid.NewUnsafe("", accountJID.Domainpart(), "").JID

	// StartTLS is negotiated before SASL. Mellium marks the SASL feature as
	// necessary only after a secure stream, so PLAIN is never reachable in
	// cleartext even if a server omits StartTLS.
	var saved *xmppconn.ResumableSession
	if d.Store != nil && allowResume {
		var err error
		saved, err = d.Store.LoadResumableSession(ctx, d.Creds.Account.Bare())
		if err != nil {
			d.Log.Warn().Err(err).Msg("Failed to load resumable XMPP stream state")
		} else if saved != nil && !saved.ExpiresAt.IsZero() && !time.Now().Before(saved.ExpiresAt) {
			saved = nil
			_ = d.Store.DeleteResumableSession(ctx, d.Creds.Account.Bare())
		} else if saved != nil && !validResumableSession(saved, d.Creds.Account.Bare().String()) {
			saved = nil
			_ = d.Store.DeleteResumableSession(ctx, d.Creds.Account.Bare())
		}
	}
	outcome := &resumeOutcome{}
	startTLS := xmpp.StartTLS(tlsConfig)
	// XEP-0198 resumption is negotiated after SASL and before resource
	// binding. When a resumable session exists, omit binding so a refused
	// resume cannot fall through into a newly bound resource; Dial then
	// discards the stale session and reconnects with a fresh stream.
	features := []xmpp.StreamFeature{startTLS, d.saslFeature()}
	if saved != nil {
		features = append(features, resumptionFeature(saved, outcome))
	} else {
		features = append(features, xmpp.BindResource())
	}
	negotiate := xmpp.NewNegotiator(func(*xmpp.Session, *xmpp.StreamConfig) xmpp.StreamConfig {
		return xmpp.StreamConfig{Features: features}
	})
	dialSession := d.dialSession
	if dialSession == nil {
		dialSession = func(ctx context.Context, location, origin jid.JID, state xmpp.SessionState, negotiate xmpp.Negotiator) (*xmpp.Session, error) {
			return dialNetworkSession(ctx, networkJID, location, origin, tlsConfig, negotiate)
		}
	}
	session, err := dialSession(ctx, locationJID, accountJID, 0, negotiate)
	if err != nil {
		if session != nil && session.Conn() != nil {
			_ = session.Conn().Close()
		}
		if isPermanentAuthError(err) {
			return nil, xmppconn.Permanent("XMPP credentials rejected", errors.New("the server rejected authentication"))
		}
		if saved != nil && !outcome.advertised &&
			strings.Contains(err.Error(), "features advertised out of order") {
			return nil, fmt.Errorf("%w: %v", errStreamResumeUnavailable, err)
		}
		return nil, fmt.Errorf("establish XMPP session: %w", err)
	}
	if !outcome.resumed {
		if err := validateBoundSession(session, accountJID); err != nil {
			if session.Conn() != nil {
				_ = session.Conn().Close()
			}
			return nil, fmt.Errorf("validate resource binding: %w", err)
		}
	}

	pingInterval := d.PingInterval
	if pingInterval <= 0 {
		pingInterval = defaultPingInterval
	}
	pingTimeout := d.PingTimeout
	if pingTimeout <= 0 {
		pingTimeout = defaultPingTimeout
	}
	ackTimeout := d.AckTimeout
	if ackTimeout <= 0 {
		ackTimeout = defaultAckTimeout
	}
	resumed := outcome.resumed
	if saved != nil && !resumed {
		_ = session.Close()
		return nil, fmt.Errorf("%w: server did not offer the advertised resume feature", errStreamResumeRejected)
	}
	c := &connection{
		session:      session,
		log:          d.Log,
		resumeStore:  d.Store,
		account:      d.Creds.Account.Bare(),
		eventNotify:  make(chan struct{}, 1),
		eventSpace:   make(chan struct{}, 1),
		fatal:        make(chan error, 1),
		serveEnded:   make(chan struct{}),
		done:         make(chan struct{}),
		ackTimeout:   ackTimeout,
		pingInterval: pingInterval,
		pingTimeout:  pingTimeout,
		smEnabledCh:  make(chan error, 1),
		control:      make(map[string]chan *xmppwire.Element),
		smWaiters:    make(map[uint64]chan struct{}),
		smUnacked:    make(map[uint64]*xmppwire.Element),
		inboundSeqs:  make(map[*xmppwire.Element]uint64),
		inboundDone:  make(map[uint64]bool),
		pings:        make(map[string]chan struct{}),
	}
	if resumed {
		// Resumed counters must be installed before Serve can consume any
		// retransmitted stanzas from the server.
		c.configureResumedSession(saved, outcome)
		if err := c.persistResumeState(nil); err != nil {
			c.log.Warn().Err(err).Msg("Failed to persist resumed XMPP stream state")
		}
		go c.serve()
		if err := c.retransmitUnacked(ctx); err != nil {
			c.closeTransport()
			return nil, fmt.Errorf("retransmit unacknowledged stanzas: %w", err)
		}
		c.smMu.Lock()
		pending := len(c.smUnacked)
		c.smMu.Unlock()
		c.log.Info().Bool("stream_resumption", true).Int("pending_unacked", pending).Msg("Resumed XMPP stream")
	} else {
		// receiveLoop owns reading the negotiated stream so stream-management
		// bookkeeping stays explicit and IQ errors are counted uniformly.
		go c.serve()
		if err := c.enableStreamManagement(ctx); err != nil {
			c.closeTransport()
			return nil, err
		}
		if err := c.Send(ctx, xmppwire.BuildPresenceOptions(d.Creds.Presence)); err != nil {
			c.closeTransport()
			return nil, fmt.Errorf("send initial presence: %w", err)
		}
		// XEP-0280 §4 enables carbons with an IQ set; failure is not fatal
		// because MAM catch-up still supplies messages.
		// Sending initial presence first is harmless local ordering, not a
		// protocol prerequisite.
		if err := c.requestControl(ctx, "enable-carbons", xmppwire.BuildCarbonsEnable("enable-carbons")); err != nil {
			c.log.Debug().Err(err).Msg("Message carbons were not enabled")
		} else {
			c.log.Debug().Bool("carbons", true).Msg("Message carbons enabled")
		}
	}
	go c.livenessLoop()
	return c, nil
}

func validResumableSession(saved *xmppconn.ResumableSession, account string) bool {
	if saved == nil || saved.StreamID == "" || saved.Account != account {
		return false
	}
	if uint64(len(saved.Unacked)) > saved.Sent || len(saved.Unacked) > maxUnackedStanzas {
		return false
	}
	first := saved.Sent - uint64(len(saved.Unacked)) + 1
	totalBytes := 0
	for i, item := range saved.Unacked {
		if item.Stanza == nil || item.Seq != first+uint64(i) {
			return false
		}
		totalBytes += item.Stanza.EstimatedSize()
		if totalBytes > maxUnackedBytes {
			return false
		}
	}
	return true
}

func isPermanentAuthError(err error) bool {
	if errors.Is(err, sasl.ErrAuthn) {
		return true
	}
	if permanent, ok := permanentSASLError(err); ok {
		return permanent
	}
	// Only structured SASL failures are permanent. Scanning arbitrary
	// transport/resume error text could turn a recoverable error containing a
	// stanza condition such as "not-authorized" into a permanent auth stop.
	return false
}

// permanentSASLError recognizes Mellium's SASL failure condition even when the
// server included human-readable text that replaces the condition in Error().
func permanentSASLError(err error) (permanent, known bool) {
	for err != nil {
		v := reflect.ValueOf(err)
		for v.IsValid() && (v.Kind() == reflect.Pointer || v.Kind() == reflect.Interface) {
			if v.IsNil() {
				break
			}
			v = v.Elem()
		}
		if v.IsValid() && v.Kind() == reflect.Struct && v.Type().Name() == "Error" &&
			strings.HasSuffix(v.Type().PkgPath(), "/saslerr") {
			field := v.FieldByName("Condition")
			if !field.IsValid() || !field.CanUint() {
				return false, false
			}
			// SASL condition values: 0=none, 11=temporary-auth-failure.
			// Everything else is permanent for this account's credentials.
			condition := field.Uint()
			return condition != 0 && condition != 11, true
		}
		err = errors.Unwrap(err)
	}
	return false, false
}

type connection struct {
	session      *xmpp.Session
	log          zerolog.Logger
	resumeStore  xmppconn.ResumptionStore
	account      identity.JID
	resumeMu     sync.Mutex
	resumeSaveMu sync.Mutex
	resume       *xmppconn.ResumableSession
	resumed      bool
	ackMu        sync.Mutex

	eventMu         sync.Mutex
	eventQueue      []queuedEvent
	eventQueueBytes int
	eventNotify     chan struct{}
	eventSpace      chan struct{}
	fatal           chan error
	serveEnded      chan struct{}
	done            chan struct{}
	closed          atomic.Bool
	closeOne        sync.Once

	ackTimeout   time.Duration
	pingInterval time.Duration
	pingTimeout  time.Duration

	// writeMu orders sequence assignment with the actual stream write. Stream
	// management counts every stanza, not just messages, so handler responses
	// must use the same counter as Send.
	writeMu sync.Mutex

	smMu          sync.Mutex
	smEnabled     bool
	smNegotiating bool
	smSent        uint64
	smAcked       uint64
	smWaiters     map[uint64]chan struct{}
	smUnacked     map[uint64]*xmppwire.Element
	smEnabledCh   chan error
	smEnabledOne  sync.Once
	smResumeID    string
	smResume      bool

	inboundMu    sync.Mutex
	inboundSeq   uint64
	inboundAcked uint64
	inboundDone  map[uint64]bool
	inboundSeqs  map[*xmppwire.Element]uint64

	pingMu      sync.Mutex
	pings       map[string]chan struct{}
	lastInbound atomic.Int64

	controlMu sync.Mutex
	control   map[string]chan *xmppwire.Element
}

func (c *connection) Send(ctx context.Context, stanza *xmppwire.Element) error {
	if stanza == nil {
		return errors.New("cannot send nil stanza")
	}
	if c.closed.Load() {
		return errors.New("XMPP connection is closed")
	}
	c.writeMu.Lock()
	if c.closed.Load() {
		c.writeMu.Unlock()
		return errors.New("XMPP connection is closed")
	}
	seq, wait, enabled, err := c.prepareOutboundLocked(stanza, true)
	if err != nil {
		c.writeMu.Unlock()
		return err
	}
	// Keep the transport failure distinguishable from a pre-write error.
	// Once a stream write is attempted, a returned error may hide a partial
	// write that the server accepted, so the engine must not retry it as if
	// the stanza never reached the wire.
	writeCtx := ctx
	var cancelWrite context.CancelFunc
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		writeCtx, cancelWrite = context.WithTimeout(ctx, defaultWriteTimeout)
		defer cancelWrite()
	}
	if err := c.sendTokenReader(writeCtx, xmppwire.NewTokenReader(stanza)); err != nil {
		if enabled {
			c.smMu.Lock()
			if c.smWaiters != nil {
				delete(c.smWaiters, seq)
			}
			c.smMu.Unlock()
		}
		c.writeMu.Unlock()
		c.fail(fmt.Errorf("XMPP write failed: %w", err))
		c.closeTransport()
		return fmt.Errorf("%w: send XMPP stanza: %w", xmppconn.ErrAmbiguousSend, err)
	}
	if enabled {
		// Asking for an acknowledgement avoids waiting for the server's own
		// batching interval. It is a stream element, not a counted stanza.
		_ = c.sendTokenReader(writeCtx, xmppwire.NewTokenReader(xmppwire.New(xmppwire.NSStreamManagement, "r")))
	}
	c.writeMu.Unlock()
	if !enabled {
		return nil
	}
	waitCtx := ctx
	var cancel context.CancelFunc
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		waitCtx, cancel = context.WithTimeout(ctx, c.ackTimeout)
		defer cancel()
	}
	c.smMu.Lock()
	alreadyAcked := c.smAcked >= seq
	c.smMu.Unlock()
	if alreadyAcked {
		return nil
	}
	select {
	case <-wait:
		return nil
	case <-waitCtx.Done():
		return fmt.Errorf("%w: %v", xmppconn.ErrAmbiguousSend, waitCtx.Err())
	case <-c.done:
		return fmt.Errorf("%w: stream closed before acknowledgement", xmppconn.ErrAmbiguousSend)
	}
}

type queuedEvent struct {
	element *xmppwire.Element
	size    int
}

func (c *connection) Next(ctx context.Context) (*xmppwire.Element, error) {
	for {
		c.eventMu.Lock()
		if len(c.eventQueue) > 0 {
			queued := c.eventQueue[0]
			c.eventQueue[0] = queuedEvent{}
			c.eventQueue = c.eventQueue[1:]
			c.eventQueueBytes -= queued.size
			if len(c.eventQueue) == 0 {
				c.eventQueue = nil
				c.eventQueueBytes = 0
			}
			c.eventMu.Unlock()
			select {
			case c.eventSpace <- struct{}{}:
			default:
			}
			return queued.element, nil
		}
		c.eventMu.Unlock()
		select {
		case <-c.eventNotify:
		case err := <-c.fatal:
			return nil, err
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-c.done:
			select {
			case err := <-c.fatal:
				return nil, err
			default:
				return nil, io.EOF
			}
		case <-c.serveEnded:
			// Drain any stanza queued just before the reader stopped before
			// reporting the stream error.
			c.eventMu.Lock()
			empty := len(c.eventQueue) == 0
			c.eventMu.Unlock()
			if empty {
				select {
				case err := <-c.fatal:
					return nil, err
				default:
					return nil, io.EOF
				}
			}
		}
	}
}

func (c *connection) enqueueEvent(stanza *xmppwire.Element) error {
	size := stanza.EstimatedSize()
	for {
		c.eventMu.Lock()
		if c.closed.Load() {
			c.eventMu.Unlock()
			return io.EOF
		}
		// Always allow at least one stanza through so an item can never wait on
		// space that only consuming that same item can create.
		if len(c.eventQueue) == 0 || c.eventQueueBytes+size <= maxQueuedEventBytes {
			c.eventQueue = append(c.eventQueue, queuedEvent{element: stanza, size: size})
			c.eventQueueBytes += size
			c.eventMu.Unlock()
			select {
			case c.eventNotify <- struct{}{}:
			default:
			}
			return nil
		}
		c.eventMu.Unlock()
		select {
		case <-c.eventSpace:
		case <-c.done:
			return io.EOF
		}
	}
}

func (c *connection) Acknowledge(stanza *xmppwire.Element) error {
	c.ackMu.Lock()
	defer c.ackMu.Unlock()
	c.inboundMu.Lock()
	seq, ok := c.inboundSeqs[stanza]
	if !ok {
		c.inboundMu.Unlock()
		return nil
	}
	c.inboundDone[seq] = true
	newH := c.inboundAcked
	for c.inboundDone[newH+1] {
		newH++
	}
	c.inboundMu.Unlock()
	if newH > c.inboundAcked {
		// Persist the handled count before telling the server. If this fails
		// the stanza remains mapped and marked done locally, so a later ack
		// retries the save and the server may replay without losing the message.
		if err := c.saveResumeState(newH); err != nil {
			return fmt.Errorf("persist stream acknowledgement: %w", err)
		}
	}
	c.inboundMu.Lock()
	delete(c.inboundSeqs, stanza)
	if newH > c.inboundAcked {
		c.inboundAcked = newH
		for s := range c.inboundDone {
			if s <= newH {
				delete(c.inboundDone, s)
			}
		}
	}
	ack := c.inboundAcked
	c.inboundMu.Unlock()
	return c.sendAcknowledgement(ack)
}

func (c *connection) Resumed() bool { return c.resumed }

func (c *connection) configureResumedSession(saved *xmppconn.ResumableSession, outcome *resumeOutcome) {
	c.resumed = true
	id := saved.StreamID
	if outcome.streamID != "" {
		id = outcome.streamID
	}
	rec := *saved
	rec.StreamID = id
	c.resumeMu.Lock()
	c.resume = &rec
	c.resumeMu.Unlock()

	c.smMu.Lock()
	c.smEnabled = true
	c.smSent = saved.Sent
	c.smAcked = outcome.serverH
	c.smWaiters = make(map[uint64]chan struct{})
	c.smUnacked = make(map[uint64]*xmppwire.Element)
	for _, item := range saved.Unacked {
		if item.Stanza == nil || item.Seq <= outcome.serverH || item.Seq > saved.Sent {
			continue
		}
		c.smUnacked[item.Seq] = item.Stanza
	}
	c.smMu.Unlock()
	c.inboundMu.Lock()
	c.inboundAcked = saved.Inbound
	c.inboundSeq = saved.Inbound
	c.inboundMu.Unlock()
}

// persistResumeState writes a consistent snapshot of the stream's handled
// count and unacknowledged outbound queue. inboundOverride is used when an
// acknowledgement is about to be committed to memory and must be durable
// before the server is told.
func (c *connection) persistResumeState(inboundOverride *uint64) error {
	c.resumeSaveMu.Lock()
	defer c.resumeSaveMu.Unlock()
	return c.persistResumeStateLocked(inboundOverride)
}

// persistResumeStateLocked requires resumeSaveMu to be held.
func (c *connection) persistResumeStateLocked(inboundOverride *uint64) error {
	if c.resumeStore == nil {
		return nil
	}
	c.resumeMu.Lock()
	if c.resume == nil {
		c.resumeMu.Unlock()
		return nil
	}
	rec := *c.resume
	originalID := rec.StreamID
	c.resumeMu.Unlock()

	c.inboundMu.Lock()
	inbound := c.inboundAcked
	if inboundOverride != nil && *inboundOverride > inbound {
		inbound = *inboundOverride
	}
	c.inboundMu.Unlock()
	if inbound > rec.Inbound {
		rec.Inbound = inbound
	}

	c.smMu.Lock()
	rec.Sent = c.smSent
	rec.Unacked = nil
	for seq, stanza := range c.smUnacked {
		if seq <= c.smAcked || stanza == nil {
			continue
		}
		rec.Unacked = append(rec.Unacked, xmppconn.ResumableStanza{Seq: seq, Stanza: stanza})
	}
	sort.Slice(rec.Unacked, func(i, j int) bool { return rec.Unacked[i].Seq < rec.Unacked[j].Seq })
	c.smMu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := c.resumeStore.SaveResumableSession(ctx, c.account, rec); err != nil {
		return err
	}
	c.resumeMu.Lock()
	if c.resume != nil && c.resume.StreamID == originalID {
		c.resume = &rec
	}
	c.resumeMu.Unlock()
	return nil
}

func (c *connection) saveResumeState(inbound uint64) error {
	return c.persistResumeState(&inbound)
}

func (c *connection) retransmitUnacked(ctx context.Context) error {
	c.smMu.Lock()
	stanzas := make([]xmppconn.ResumableStanza, 0, len(c.smUnacked))
	for seq, stanza := range c.smUnacked {
		if seq > c.smAcked && stanza != nil {
			stanzas = append(stanzas, xmppconn.ResumableStanza{Seq: seq, Stanza: stanza})
		}
	}
	c.smMu.Unlock()
	if len(stanzas) == 0 {
		return nil
	}
	sort.Slice(stanzas, func(i, j int) bool { return stanzas[i].Seq < stanzas[j].Seq })
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	for _, item := range stanzas {
		c.smMu.Lock()
		alreadyAcked := item.Seq <= c.smAcked
		c.smMu.Unlock()
		if alreadyAcked {
			continue
		}
		if err := c.sendTokenReader(ctx, xmppwire.NewTokenReader(item.Stanza)); err != nil {
			return err
		}
	}
	if err := c.sendTokenReader(ctx, xmppwire.NewTokenReader(xmppwire.New(xmppwire.NSStreamManagement, "r"))); err != nil {
		return err
	}
	return nil
}

func wireStreamCounter(h uint64) string {
	return strconv.FormatUint(h%streamCounterMod, 10)
}

// resolveStreamAck maps the 32-bit counter on the wire back to the local
// monotonic counter. XEP-0198 counters wrap modulo 2^32, while the local
// counter remains monotonic so persisted stream state cannot jump backwards.
func resolveStreamAck(sent, wire uint64) (uint64, bool) {
	if wire >= streamCounterMod {
		return 0, false
	}
	candidate := (sent &^ (streamCounterMod - 1)) | wire
	if candidate > sent {
		if candidate < streamCounterMod {
			return 0, false
		}
		candidate -= streamCounterMod
	}
	if sent-candidate >= streamCounterMod {
		return 0, false
	}
	return candidate, true
}

func (c *connection) sendAcknowledgement(h uint64) error {
	if !c.smActive() {
		return nil
	}
	el := xmppwire.New(xmppwire.NSStreamManagement, "a").SetAttr("h", wireStreamCounter(h))
	return c.writeNonStanza(el)
}

func (c *connection) smActive() bool {
	c.smMu.Lock()
	defer c.smMu.Unlock()
	return c.smEnabled
}

func (c *connection) enableStreamManagement(ctx context.Context) error {
	if _, ok := c.session.Feature(xmppwire.NSStreamManagement); !ok {
		c.log.Debug().Msg("XMPP server does not advertise stream management")
		return nil
	}
	enable := xmppwire.New(xmppwire.NSStreamManagement, "enable")
	if c.resumeStore != nil {
		enable.SetAttr("resume", "true")
	}
	c.smMu.Lock()
	c.smNegotiating = true
	c.smMu.Unlock()
	c.writeMu.Lock()
	err := c.sendTokenReader(ctx, xmppwire.NewTokenReader(enable))
	c.writeMu.Unlock()
	if err != nil {
		c.smMu.Lock()
		c.smNegotiating = false
		c.smMu.Unlock()
		return fmt.Errorf("request XMPP stream management: %w", err)
	}
	timer := time.NewTimer(featureTimeout)
	defer timer.Stop()
	select {
	case err := <-c.smEnabledCh:
		if err != nil {
			// An explicit <failed/> means the server declined cleanly, so the
			// session can continue in legacy write-accepted mode.
			c.log.Debug().Err(err).Msg("XMPP stream management was not enabled")
			return nil
		}
		c.smMu.Lock()
		id, canResume := c.smResumeID, c.smResume
		c.smMu.Unlock()
		if canResume && id != "" && c.resumeStore != nil {
			if err := c.persistResumeState(nil); err != nil {
				c.log.Warn().Err(err).Msg("Failed to persist resumable XMPP stream state")
				c.resumeMu.Lock()
				if c.resume != nil && c.resume.StreamID == id {
					c.resume = nil
				}
				c.resumeMu.Unlock()
			}
		}
		c.log.Debug().Bool("stream_management", true).Bool("resumable", canResume).Msg("XMPP stream management enabled")
		return nil
	case <-timer.C:
		// No response means it is unknown whether counters started. Continuing
		// would make acknowledgement numbers unsafe.
		return errors.New("XMPP server did not answer stream management enable")
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (c *connection) livenessLoop() {
	step := c.pingInterval / 2
	if step <= 0 {
		step = time.Millisecond
	}
	ticker := time.NewTicker(step)
	defer ticker.Stop()
	for {
		select {
		case <-c.done:
			return
		case <-ticker.C:
		}
		last := c.lastInbound.Load()
		if last != 0 && time.Since(time.Unix(0, last)) < c.pingInterval {
			continue
		}
		if err := c.ping(); err != nil {
			c.log.Debug().Err(err).Msg("XMPP liveness ping failed")
			c.fail(fmt.Errorf("XMPP liveness check failed: %w", err))
			c.closeTransport()
			return
		}
	}
}

func (c *connection) ping() error {
	id := fmt.Sprintf("mx-ping-%d", time.Now().UnixNano())
	response := make(chan struct{})
	c.pingMu.Lock()
	c.pings[id] = response
	c.pingMu.Unlock()
	defer func() {
		c.pingMu.Lock()
		delete(c.pings, id)
		c.pingMu.Unlock()
	}()
	ctx, cancel := context.WithTimeout(context.Background(), c.pingTimeout)
	defer cancel()
	ping := xmppwire.New(xmppwire.NSClient, "iq").SetAttr("type", "get").SetAttr("id", id)
	ping.Add(xmppwire.New(xmppwire.NSPing, "ping"))
	if err := c.Send(ctx, ping); err != nil {
		return err
	}
	select {
	case <-response:
		c.lastInbound.Store(time.Now().UnixNano())
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-c.done:
		return io.EOF
	}
}

func (c *connection) Close() error {
	if c.closed.Swap(true) {
		return nil
	}
	c.closeTransport()
	return nil
}

func (c *connection) closeTransport() {
	c.closed.Store(true)
	c.closeOne.Do(func() {
		close(c.done)
		if c.session != nil {
			if conn := c.session.Conn(); conn != nil {
				// XEP-0198 §7 expects a clean stream close. Give the closing
				// stream tag a short write budget before the socket goes away.
				_ = conn.SetWriteDeadline(time.Now().Add(time.Second))
				_ = c.session.Close()
				_ = conn.Close()
				return
			}
			_ = c.session.Close()
		}
	})
}

type protocolError struct {
	condition string
	text      string
	err       error
}

func (e *protocolError) Error() string {
	if e.err != nil {
		return fmt.Sprintf("XMPP %s: %v", e.condition, e.err)
	}
	return "XMPP " + e.condition
}

func (e *protocolError) Unwrap() error { return e.err }

func (c *connection) serve() {
	defer close(c.serveEnded)
	err := c.receiveLoop()
	if err == nil || errors.Is(err, io.EOF) {
		c.closeTransport()
		return
	}
	var protoErr *protocolError
	if errors.As(err, &protoErr) {
		c.sendStreamError(protoErr.condition, protoErr.text)
	}
	// Publish the error before closing done so a waiting Next observes the
	// failure rather than a generic EOF.
	c.fail(err)
	c.closeTransport()
}

// sendStreamError writes one RFC 6120 stream error and closes the output
// stream. It is best effort: the peer or network may already be gone.
func (c *connection) sendStreamError(condition, text string) {
	if c.session == nil {
		return
	}
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if c.closed.Load() {
		return
	}
	if conn := c.session.Conn(); conn != nil {
		_ = conn.SetWriteDeadline(time.Now().Add(featureTimeout))
	}
	se := stream.Error{Err: condition}
	if text != "" {
		se.Text = []struct {
			Lang  string
			Value string
		}{{Value: text}}
	}
	w := c.session.TokenWriter()
	_, err := se.WriteXML(w)
	if closeErr := w.Close(); err == nil {
		err = closeErr
	}
	if err == nil {
		_ = c.session.Close()
	}
}

func classifyReadError(err error) error {
	if err == nil {
		return nil
	}
	var protoErr *protocolError
	if errors.As(err, &protoErr) {
		return err
	}
	var serverErr stream.Error
	if errors.As(err, &serverErr) {
		// The peer already closed the stream with its own stream error.
		return err
	}
	var syntaxErr *xml.SyntaxError
	if errors.As(err, &syntaxErr) {
		return &protocolError{condition: "not-well-formed", text: "malformed XML", err: err}
	}
	if errors.Is(err, xmppwire.ErrRestrictedXML) {
		return &protocolError{condition: "restricted-xml", text: "restricted XML construct", err: err}
	}
	if errors.Is(err, xmppwire.ErrTooLarge) {
		return &protocolError{condition: "policy-violation", text: "XML resource limit exceeded", err: err}
	}
	if errors.Is(err, io.ErrUnexpectedEOF) {
		return &protocolError{condition: "not-well-formed", text: "truncated XML stanza", err: err}
	}
	lower := strings.ToLower(err.Error())
	switch {
	case strings.Contains(lower, "disallowed xml"):
		return &protocolError{condition: "restricted-xml", text: "restricted XML construct", err: err}
	case strings.Contains(lower, "unknown stream level element"):
		return &protocolError{condition: "unsupported-stanza-type", text: "unknown stream element", err: err}
	}
	return err
}

// receiveLoop owns all reads from the negotiated Mellium stream. It
// deliberately does not use xmpp.Session.Serve: Serve synthesizes a
// service-unavailable IQ error whenever a handler returns without writing a
// response. Engine-owned IQ set requests are answered asynchronously through
// Send, so that synthetic reply would both duplicate the real response and
// bypass stream-management counting and persistence, corrupting the server's
// handled count relative to smSent.
func (c *connection) receiveLoop() error {
	for {
		reader := c.session.TokenReader()
		err := c.receiveElement(reader)
		if closeErr := reader.Close(); err == nil {
			err = closeErr
		}
		if err != nil {
			return classifyReadError(err)
		}
	}
}

func (c *connection) receiveElement(reader xml.TokenReader) error {
	token, err := reader.Token()
	if err != nil {
		return err
	}
	switch token := token.(type) {
	case xml.StartElement:
		return c.handle(reader, &token)
	case xml.CharData:
		// Mellium's stream reader only allows whitespace keepalive here.
		return nil
	default:
		return &protocolError{
			condition: "bad-format",
			text:      "unexpected token at top level",
			err:       fmt.Errorf("expected start element or whitespace but got %T", token),
		}
	}
}

// normalizeInboundStart applies RFC 6120 §8.1.2.1 rule 4: a stanza without a
// 'from' attribute is treated as originating from the user's own account.
func (c *connection) normalizeInboundStart(start *xml.StartElement) {
	if !isStanza(start.Name.Local) {
		return
	}
	local := c.session.LocalAddr().Bare().String()
	for i := range start.Attr {
		attr := &start.Attr[i]
		if attr.Name.Local == "from" && attr.Name.Space == "" {
			if attr.Value == "" || attr.Value == local {
				attr.Value = local
			}
			return
		}
	}
	start.Attr = append(start.Attr, xml.Attr{Name: xml.Name{Local: "from"}, Value: local})
}

func (c *connection) fail(err error) {
	select {
	case c.fatal <- fmt.Errorf("XMPP stream ended: %w", err):
	default:
	}
}

func (c *connection) handle(reader xml.TokenReader, start *xml.StartElement) error {
	if start.Name.Space == xmppwire.NSStreamManagement {
		return c.handleStreamManagement(reader, start)
	}
	if start.Name.Space != "" && start.Name.Space != xmppwire.NSClient {
		return &protocolError{
			condition: "invalid-namespace",
			text:      "stanza is not in the client stream namespace",
			err:       fmt.Errorf("unexpected stanza namespace %q", start.Name.Space),
		}
	}
	if !isStanza(start.Name.Local) {
		return &protocolError{
			condition: "unsupported-stanza-type",
			text:      "unknown top-level element",
			err:       fmt.Errorf("unsupported top-level element %q", start.Name.Local),
		}
	}
	c.normalizeInboundStart(start)
	el, err := xmppwire.ParseElementReader(reader, *start)
	if err != nil {
		if errors.Is(err, xmppwire.ErrTooLarge) {
			return &protocolError{condition: "policy-violation", text: "XML resource limit exceeded", err: err}
		}
		return &protocolError{condition: "not-well-formed", text: "malformed stanza XML", err: err}
	}
	c.lastInbound.Store(time.Now().UnixNano())

	seq := c.nextInboundSequence(el)
	if el.Name.Local == "iq" && (el.Attr("type") == "result" || el.Attr("type") == "error") {
		if ch := c.takeControl(el.Attr("id")); ch != nil {
			ch <- el
			c.markInboundHandled(seq, el)
			return nil
		}
	}
	// IQ results for our liveness pings are consumed here and never reach
	// the account engine. Ping and unsupported IQ gets are answered here;
	// disco#info is forwarded to the engine which owns this resource's
	// advertised features.
	if el.Name.Local == "iq" && (el.Attr("type") == "result" || el.Attr("type") == "error") {
		if ch := c.takePing(el.Attr("id")); ch != nil {
			close(ch)
			c.markInboundHandled(seq, el)
			return nil
		}
	}
	if el.Name.Local == "iq" && el.Attr("type") == "get" {
		if len(el.Children) != 1 {
			if el.Attr("id") != "" {
				if err := c.writeStanza(xmppwire.BuildIQError(el, "modify", "bad-request")); err != nil {
					return err
				}
			}
			c.markInboundHandled(seq, el)
			return nil
		}
		query := el.Children[0]
		if query.Name.Space != xmppwire.NSDiscoInfo || query.Name.Local != "query" {
			var err error
			if query.Name.Space == xmppwire.NSPing && query.Name.Local == "ping" {
				err = c.writeStanza(xmppwire.BuildIQResult(el))
			} else {
				err = c.writeStanza(xmppwire.BuildIQError(el, "cancel", "service-unavailable"))
			}
			if err != nil {
				return err
			}
			c.markInboundHandled(seq, el)
			return nil
		}
	}
	if c.closed.Load() {
		return io.EOF
	}
	if err := c.enqueueEvent(el); err != nil {
		return err
	}
	return nil
}

func isStanza(local string) bool {
	return local == "message" || local == "presence" || local == "iq"
}

func (c *connection) nextInboundSequence(el *xmppwire.Element) uint64 {
	c.inboundMu.Lock()
	defer c.inboundMu.Unlock()
	c.inboundSeq++
	c.inboundSeqs[el] = c.inboundSeq
	return c.inboundSeq
}

func (c *connection) markInboundHandled(seq uint64, el *xmppwire.Element) {
	c.ackMu.Lock()
	defer c.ackMu.Unlock()
	c.inboundMu.Lock()
	delete(c.inboundSeqs, el)
	c.inboundDone[seq] = true
	for c.inboundDone[c.inboundAcked+1] {
		c.inboundAcked++
		delete(c.inboundDone, c.inboundAcked)
	}
	c.inboundMu.Unlock()
}

func (c *connection) handleStreamManagement(reader xml.TokenReader, start *xml.StartElement) error {
	switch start.Name.Local {
	case "enabled":
		c.smMu.Lock()
		negotiating := c.smNegotiating
		c.smNegotiating = false
		c.smMu.Unlock()
		if !negotiating {
			return &protocolError{condition: "unexpected-request", text: "unsolicited stream management enable"}
		}
		var id string
		lifetime := time.Duration(0)
		canResume := false
		for _, attr := range start.Attr {
			switch attr.Name.Local {
			case "id":
				id = attr.Value
			case "resume":
				canResume = attr.Value == "true" || attr.Value == "1"
			case "max":
				if seconds, err := strconv.ParseUint(attr.Value, 10, 32); err == nil {
					lifetime = time.Duration(seconds) * time.Second
				}
			}
		}
		if canResume && lifetime <= 0 {
			lifetime = 5 * time.Minute
		}
		c.smMu.Lock()
		c.smResumeID, c.smResume = id, canResume
		c.smMu.Unlock()
		// Install the resumable session record before enabling counting so an
		// inbound stanza answered immediately after <enabled/> cannot advance
		// stream state while c.resume is still nil. The caller saves the
		// snapshot under resumeSaveMu before Dial returns.
		if canResume && id != "" && c.resumeStore != nil {
			rec := &xmppconn.ResumableSession{
				StreamID: id, Account: c.account.Bare().String(), Server: c.session.LocalAddr().Domain().String(),
				Resource: c.session.LocalAddr().Resourcepart(), ExpiresAt: time.Now().UTC().Add(lifetime), Lifetime: lifetime,
			}
			c.resumeMu.Lock()
			c.resume = rec
			c.resumeMu.Unlock()
		}
		c.smMu.Lock()
		c.smEnabled = true
		c.smMu.Unlock()
		c.smEnabledOne.Do(func() { c.smEnabledCh <- nil })
		return c.skipElement(reader, start)
	case "failed":
		c.smMu.Lock()
		negotiating := c.smNegotiating
		c.smNegotiating = false
		c.smEnabled = false
		c.smMu.Unlock()
		if !negotiating {
			return &protocolError{condition: "unexpected-request", text: "unsolicited stream management failure"}
		}
		err := errors.New("stream management failed")
		c.smEnabledOne.Do(func() { c.smEnabledCh <- err })
		return c.skipElement(reader, start)
	case "a":
		if !c.smActive() {
			return &protocolError{condition: "unexpected-request", text: "stream acknowledgement while management is disabled"}
		}
		var raw string
		for _, attr := range start.Attr {
			if attr.Name.Local == "h" && attr.Name.Space == "" {
				raw = attr.Value
				break
			}
		}
		h, err := strconv.ParseUint(raw, 10, 32)
		if err != nil {
			return fmt.Errorf("invalid stream acknowledgement counter")
		}
		if !c.applyOutboundAck(h) {
			return fmt.Errorf("stream acknowledgement exceeds sent stanza count")
		}
		return c.skipElement(reader, start)
	case "r":
		if !c.smActive() {
			return &protocolError{condition: "unexpected-request", text: "stream acknowledgement request while management is disabled"}
		}
		// Serialize with Acknowledge and transport-handled updates so the
		// advertised handled count can never move backwards on the wire.
		c.ackMu.Lock()
		defer c.ackMu.Unlock()
		c.inboundMu.Lock()
		h := c.inboundAcked
		c.inboundMu.Unlock()
		if err := c.saveResumeState(h); err != nil {
			return fmt.Errorf("persist stream handled count: %w", err)
		}
		if err := c.writeNonStanza(xmppwire.New(xmppwire.NSStreamManagement, "a").SetAttr("h", wireStreamCounter(h))); err != nil {
			return err
		}
		return c.skipElement(reader, start)
	default:
		return c.skipElement(reader, start)
	}
}

func (c *connection) requestControl(ctx context.Context, id string, stanza *xmppwire.Element) error {
	ch := make(chan *xmppwire.Element, 1)
	c.controlMu.Lock()
	c.control[id] = ch
	c.controlMu.Unlock()
	defer func() {
		c.controlMu.Lock()
		delete(c.control, id)
		c.controlMu.Unlock()
	}()
	if err := c.Send(ctx, stanza); err != nil {
		return err
	}
	timer := time.NewTimer(featureTimeout)
	defer timer.Stop()
	select {
	case response := <-ch:
		if response.Attr("type") == "error" {
			return errors.New("server returned an IQ error")
		}
		return nil
	case <-timer.C:
		return errors.New("server did not answer the request")
	case <-ctx.Done():
		return ctx.Err()
	case <-c.done:
		return io.EOF
	}
}

func (c *connection) takeControl(id string) chan *xmppwire.Element {
	c.controlMu.Lock()
	defer c.controlMu.Unlock()
	ch := c.control[id]
	delete(c.control, id)
	return ch
}

// applyOutboundAck records a server acknowledgement. Sequence numbers are
// cumulative: acknowledging 5 also accepts every lower stanza, and a delayed
// lower acknowledgement must never move the high-water mark backwards.
func (c *connection) smUnackedSizeLocked() int {
	total := 0
	for _, stanza := range c.smUnacked {
		total += stanza.EstimatedSize()
	}
	return total
}

func (c *connection) applyOutboundAck(wireH uint64) bool {
	c.smMu.Lock()
	h, ok := resolveStreamAck(c.smSent, wireH)
	if !ok {
		c.smMu.Unlock()
		return false
	}
	changed := false
	if h > c.smAcked {
		c.smAcked = h
		changed = true
	}
	for seq, wait := range c.smWaiters {
		if seq <= c.smAcked {
			close(wait)
			delete(c.smWaiters, seq)
		}
	}
	for seq := range c.smUnacked {
		if seq <= c.smAcked {
			delete(c.smUnacked, seq)
		}
	}
	c.smMu.Unlock()
	if changed {
		if err := c.persistResumeState(nil); err != nil {
			c.log.Warn().Err(err).Msg("Failed to persist stream acknowledgement")
		}
	}
	return true
}

func (c *connection) skipElement(reader xml.TokenReader, start *xml.StartElement) error {
	return skipXMLTokens(reader, start)
}

func (c *connection) writeStanza(el *xmppwire.Element) error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if _, _, _, err := c.prepareOutboundLocked(el, false); err != nil {
		return err
	}
	return c.sendElementLocked(el)
}

func (c *connection) writeNonStanza(el *xmppwire.Element) error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if c.closed.Load() {
		return nil
	}
	return c.sendElementLocked(el)
}

func (c *connection) sendElementLocked(el *xmppwire.Element) error {
	return c.sendTokenReader(context.Background(), xmppwire.NewTokenReader(el))
}

// sendTokenReader writes one XML token stream with deadline/cancellation
// handling owned by the bridge. The caller holds writeMu.
//
// Mellium's Session.Send cancels its internal deadline watcher asynchronously
// after returning. Reusing the connection immediately with a freshly canceled
// context can therefore observe the stale "a long time ago" deadline and fail
// an unrelated write with an immediate i/o timeout. Passing Background to
// Mellium disables that watcher, while this helper waits for its own watcher
// before clearing the deadline, keeping back-to-back writes serialized.
func (c *connection) sendTokenReader(ctx context.Context, reader xml.TokenReader) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	conn := c.session.Conn()
	deadline := time.Now().Add(defaultWriteTimeout)
	if ctxDeadline, ok := ctx.Deadline(); ok && ctxDeadline.Before(deadline) {
		deadline = ctxDeadline
	}
	if conn != nil {
		_ = conn.SetWriteDeadline(deadline)
	}
	done := make(chan struct{})
	var cancelWatch sync.WaitGroup
	if ctx.Done() != nil {
		cancelWatch.Add(1)
		go func() {
			defer cancelWatch.Done()
			select {
			case <-ctx.Done():
				if conn != nil {
					_ = conn.SetWriteDeadline(time.Unix(1, 0))
				}
			case <-done:
			}
		}()
	}
	err := c.session.Send(context.Background(), reader)
	close(done)
	cancelWatch.Wait()
	if conn != nil {
		_ = conn.SetWriteDeadline(time.Time{})
	}
	return err
}

// prepareOutboundLocked assigns the next stream-management sequence and
// persists the stanza before it can be written. The caller holds writeMu.
func (c *connection) prepareOutboundLocked(stanza *xmppwire.Element, withWaiter bool) (uint64, chan struct{}, bool, error) {
	c.resumeSaveMu.Lock()
	defer c.resumeSaveMu.Unlock()
	c.smMu.Lock()
	seq, wait, enabled, err := c.registerUnackedLocked(stanza, withWaiter)
	c.smMu.Unlock()
	if err != nil || !enabled {
		return 0, nil, false, err
	}
	// Persist the stanza before writing so a reconnect can retransmit it
	// without re-encrypting or changing its origin ID. resumeSaveMu is held
	// across sequence assignment and persistence so no concurrent snapshot can
	// observe an unpersisted sequence.
	if err := c.persistResumeStateLocked(nil); err != nil {
		c.smMu.Lock()
		c.rollbackUnackedLocked(seq)
		c.smMu.Unlock()
		return 0, nil, false, fmt.Errorf("persist outbound XMPP stanza: %w", err)
	}
	return seq, wait, true, nil
}

// registerUnackedLocked assigns the next stream-management sequence and
// records an outbound stanza. The caller holds writeMu, resumeSaveMu and smMu.
func (c *connection) registerUnackedLocked(stanza *xmppwire.Element, withWaiter bool) (uint64, chan struct{}, bool, error) {
	if !c.smEnabled {
		return 0, nil, false, nil
	}
	if len(c.smUnacked) >= maxUnackedStanzas || c.smUnackedSizeLocked()+stanza.EstimatedSize() > maxUnackedBytes {
		return 0, nil, true, errors.New("too many unacknowledged XMPP stanzas")
	}
	seq := c.smSent + 1
	c.smSent = seq
	if c.smUnacked == nil {
		c.smUnacked = make(map[uint64]*xmppwire.Element)
	}
	c.smUnacked[seq] = stanza
	var wait chan struct{}
	if withWaiter {
		if c.smWaiters == nil {
			c.smWaiters = make(map[uint64]chan struct{})
		}
		wait = make(chan struct{})
		c.smWaiters[seq] = wait
	}
	return seq, wait, true, nil
}

// rollbackUnackedLocked reverses a pre-write registration after persistence
// failed. The caller holds resumeSaveMu and smMu.
func (c *connection) rollbackUnackedLocked(seq uint64) {
	if c.smWaiters != nil {
		delete(c.smWaiters, seq)
	}
	delete(c.smUnacked, seq)
	if c.smSent == seq {
		c.smSent--
	}
}

func (c *connection) takePing(id string) chan struct{} {
	if !strings.HasPrefix(id, "mx-ping-") {
		return nil
	}
	c.pingMu.Lock()
	defer c.pingMu.Unlock()
	ch := c.pings[id]
	delete(c.pings, id)
	return ch
}
