// Package xmppclient adapts Mellium XMPP sessions to the account engine's
// Connection contract. It performs TLS before SASL and never falls back to
// cleartext authentication.
package xmppclient

import (
	"context"
	"crypto/tls"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"sync"

	"mellium.im/sasl"
	"mellium.im/xmlstream"
	"mellium.im/xmpp"
	"mellium.im/xmpp/jid"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/engine"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/xmppwire"
)

// Credentials configures one XMPP account. Password is held in memory only for
// the lifetime of the dialer and is never included in errors.
type Credentials struct {
	Account  identity.JID
	Password string
	// TLSConfig may override ServerName and root CAs. MinVersion is raised to
	// TLS 1.2 if unset. InsecureSkipVerify is rejected by Dial.
	TLSConfig *tls.Config
}

// Dialer implements engine.Dialer.
type Dialer struct {
	Creds Credentials
}

var _ engine.Dialer = (*Dialer)(nil)

func (d *Dialer) Dial(ctx context.Context, account identity.JID) (engine.Connection, error) {
	if !account.Bare().EqualBare(d.Creds.Account) {
		return nil, fmt.Errorf("dialer credential account does not match requested account")
	}
	if d.Creds.Password == "" {
		return nil, errors.New("XMPP password is empty")
	}
	tlsConfig := d.Creds.TLSConfig
	if tlsConfig == nil {
		tlsConfig = &tls.Config{}
	} else {
		tlsConfig = tlsConfig.Clone()
	}
	if tlsConfig.InsecureSkipVerify {
		return nil, errors.New("TLS certificate verification cannot be disabled")
	}
	if tlsConfig.ServerName == "" {
		tlsConfig.ServerName = d.Creds.Account.Domain
	}
	if tlsConfig.MinVersion == 0 {
		tlsConfig.MinVersion = tls.VersionTLS12
	}
	accountJID, err := jid.Parse(d.Creds.Account.Bare().String())
	if err != nil {
		return nil, fmt.Errorf("build XMPP JID: %w", err)
	}

	// StartTLS is negotiated before SASL. PLAIN is last and therefore only
	// reachable inside a verified TLS stream.
	session, err := xmpp.DialClientSession(ctx, accountJID,
		xmpp.StartTLS(tlsConfig),
		xmpp.SASL("", d.Creds.Password,
			sasl.ScramSha256Plus, sasl.ScramSha256,
			sasl.ScramSha1Plus, sasl.ScramSha1,
			sasl.Plain,
		),
		xmpp.BindResource(),
	)
	if err != nil {
		return nil, fmt.Errorf("establish XMPP session: %w", err)
	}

	c := &connection{
		session: session,
		events:  make(chan *xmppwire.Element, 64),
		fatal:   make(chan error, 1),
		done:    make(chan struct{}),
	}
	if err := session.Send(ctx, xmppwire.NewTokenReader(xmppwire.BuildPresence(""))); err != nil {
		c.closeTransport()
		return nil, fmt.Errorf("send initial presence: %w", err)
	}
	// Carbons enable is a stream operation. The server's result is consumed by
	// Serve and ignored; a server without carbons still bridges direct traffic.
	if err := session.Send(ctx, xmppwire.NewTokenReader(xmppwire.BuildCarbonsEnable("enable-carbons"))); err != nil {
		c.closeTransport()
		return nil, fmt.Errorf("enable message carbons: %w", err)
	}
	go c.serve()
	return c, nil
}

type connection struct {
	session  *xmpp.Session
	events   chan *xmppwire.Element
	fatal    chan error
	done     chan struct{}
	closeOne sync.Once
	closed   bool
	closeMu  sync.Mutex
}

func (c *connection) Send(ctx context.Context, stanza *xmppwire.Element) error {
	if stanza == nil {
		return errors.New("cannot send nil stanza")
	}
	c.closeMu.Lock()
	closed := c.closed
	c.closeMu.Unlock()
	if closed {
		return errors.New("XMPP connection is closed")
	}
	if err := c.session.Send(ctx, xmppwire.NewTokenReader(stanza)); err != nil {
		return fmt.Errorf("send XMPP stanza: %w", err)
	}
	return nil
}

func (c *connection) Next(ctx context.Context) (*xmppwire.Element, error) {
	select {
	case stanza, ok := <-c.events:
		if !ok {
			select {
			case err := <-c.fatal:
				return nil, err
			default:
				return nil, io.EOF
			}
		}
		return stanza, nil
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
	}
}

func (c *connection) Close() error {
	c.closeMu.Lock()
	if c.closed {
		c.closeMu.Unlock()
		return nil
	}
	c.closed = true
	c.closeMu.Unlock()
	c.closeTransport()
	return nil
}

func (c *connection) closeTransport() {
	c.closeOne.Do(func() {
		close(c.done)
		if c.session != nil {
			_ = c.session.Close()
			if conn := c.session.Conn(); conn != nil {
				_ = conn.Close()
			}
		}
	})
}

func (c *connection) serve() {
	defer close(c.events)
	err := c.session.Serve(xmpp.HandlerFunc(c.handle))
	if err != nil && !errors.Is(err, io.EOF) {
		c.fail(err)
	}
}

func (c *connection) fail(err error) {
	select {
	case c.fatal <- fmt.Errorf("XMPP stream ended: %w", err):
	default:
	}
}

func (c *connection) handle(reader xmlstream.TokenReadEncoder, start *xml.StartElement) error {
	dec := xml.NewTokenDecoder(reader)
	el, err := xmppwire.ParseElement(dec, *start)
	if err != nil {
		c.fail(err)
		return err
	}
	// Mellium requires an IQ get to be answered from inside the handler,
	// otherwise Serve writes a service-unavailable error. Answer pings here so
	// the response is ordered with the request and not sent twice.
	if el.Name.Local == "iq" && el.Attr("type") == "get" && el.Child(xmppwire.NSPing, "ping") != nil {
		return writeTokens(reader, xmppwire.BuildIQResult(el))
	}
	// IQ results and errors must reach the engine so RequestIQ callers can
	// complete. Unknown result IDs are ignored there. IQ gets other than ping
	// are left for Serve to reject with service-unavailable.
	select {
	case c.events <- el:
		return nil
	case <-c.done:
		return io.EOF
	}
}

func writeTokens(writer xmlstream.TokenWriter, el *xmppwire.Element) error {
	reader := xmppwire.NewTokenReader(el)
	for {
		token, err := reader.ReadToken()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		if err := writer.EncodeToken(token); err != nil {
			return err
		}
	}
}
