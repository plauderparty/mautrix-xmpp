// Package xmppconn defines the boundary between the XMPP transport and the
// account engine. It deliberately contains no Mellium or bridgev2 types so
// either side can be replaced or tested independently.
package xmppconn

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/xmpp/wire"
)

// Connection is one authenticated XMPP session.
//
// Send must return only after the server has accepted the stanza. A transport
// with stream management waits for the acknowledgement covering the stanza; a
// transport without it can only report that the stream accepted the write.
// Next and Send may be called concurrently, but only one goroutine may call
// Next. Next must unblock when ctx is cancelled or the stream dies.
type Connection interface {
	Send(ctx context.Context, stanza *xmppwire.Element) error
	Next(ctx context.Context) (*xmppwire.Element, error)
	Close() error
}

// Dialer establishes a fresh authenticated session. TLS and SASL belong to the
// transport. Reconnection and backoff belong to the engine.
type Dialer interface {
	Dial(ctx context.Context, account identity.JID) (Connection, error)
}

// ErrAmbiguousSend means the stanza may have reached the server, but the
// transport lost the stream before it could confirm acceptance. Callers must
// not blindly retry it: doing so can duplicate a message.
var ErrAmbiguousSend = errors.New("XMPP stanza was written but acceptance is unconfirmed")

// PermanentError marks a failure that reconnecting cannot fix, such as rejected
// credentials. The engine stops the account instead of retrying it.
type PermanentError struct {
	Kind string
	Err  error
}

func (e *PermanentError) Error() string {
	if e.Err == nil {
		return e.Kind
	}
	return fmt.Sprintf("%s: %v", e.Kind, e.Err)
}

func (e *PermanentError) Unwrap() error { return e.Err }

func Permanent(kind string, err error) error {
	return &PermanentError{Kind: kind, Err: err}
}

func IsPermanent(err error) bool {
	var permanent *PermanentError
	return errors.As(err, &permanent)
}

// AckConnection is implemented by transports that can defer an inbound
// acknowledgement until the caller has persistently stored the stanza.
// Acknowledging after parsing alone loses a message if the process crashes
// before it is handed to bridgev2.
type AckConnection interface {
	Acknowledge(stanza *xmppwire.Element) error
}

// ResumableConnection is implemented by transports that resumed an existing
// XEP-0198 session rather than binding a fresh resource. On a resumed stream
// the server retains presence and room state, so callers must not replay them
// as if reconnect were a fresh login.
type ResumableConnection interface {
	Resumed() bool
}

// ResumableStanza is one unacknowledged outbound stanza retained for XEP-0198
// retransmission after stream resumption. Seq is the stream-management
// sequence number assigned before the original write.
type ResumableStanza struct {
	Seq    uint64            `json:"seq"`
	Stanza *xmppwire.Element `json:"stanza"`
}

// ResumableSession is the state needed to resume a stream. StreamID and the
// unacknowledged stanza queue are sensitive session state and must be encrypted
// at rest.
type ResumableSession struct {
	StreamID  string            `json:"stream_id"`
	Account   string            `json:"account"`
	Resource  string            `json:"resource"`
	Server    string            `json:"server"`
	Inbound   uint64            `json:"inbound"`
	Sent      uint64            `json:"sent,omitempty"`
	Unacked   []ResumableStanza `json:"unacked,omitempty"`
	ExpiresAt time.Time         `json:"expires_at"`
	Lifetime  time.Duration     `json:"lifetime,omitempty"`
}

// ResumptionStore persists at most one resumable stream per account.
type ResumptionStore interface {
	LoadResumableSession(ctx context.Context, account identity.JID) (*ResumableSession, error)
	SaveResumableSession(ctx context.Context, account identity.JID, session ResumableSession) error
	DeleteResumableSession(ctx context.Context, account identity.JID) error
}
