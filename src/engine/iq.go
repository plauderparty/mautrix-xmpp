package engine

import (
	"context"
	"errors"
	"fmt"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/xmppwire"
)

type iqResponse struct {
	element *xmppwire.Element
	err     error
}

// IQError is an IQ error stanza returned by the peer. Condition is the XMPP
// defined-condition name (for example "precondition-not-met").
type IQError struct {
	Condition string
}

func (e *IQError) Error() string {
	if e == nil || e.Condition == "" {
		return "IQ request failed: unknown error"
	}
	return "IQ request failed: " + e.Condition
}

// RequestIQ sends an IQ get/set and waits for the matching result or error.
// Every request must carry an ID. On disconnect all pending callers receive an
// error instead of blocking forever.
func (e *Engine) RequestIQ(ctx context.Context, iq *xmppwire.Element) (*xmppwire.Element, error) {
	return e.RequestIQFrom(ctx, iq, "")
}

// RequestIQFrom additionally requires the response sender to match
// expectedBare. A missing from attribute is accepted only when the request
// targets the local account bare JID: RFC 6120 §8.1.2.1 rules 3-4 allow a
// server-generated stanza on behalf of the account to omit from (or use that
// JID). Remote peers must always include a matching sender.
func (e *Engine) RequestIQFrom(ctx context.Context, iq *xmppwire.Element, expectedBare string) (*xmppwire.Element, error) {
	if iq == nil || iq.Attr("id") == "" {
		return nil, errors.New("IQ request requires an ID")
	}
	conn := e.connection()
	if conn == nil {
		return nil, ErrNotConnected
	}
	id := iq.Attr("id")
	ch := make(chan iqResponse, 1)
	e.mu.Lock()
	e.requests[id] = ch
	e.mu.Unlock()
	defer func() {
		e.mu.Lock()
		if e.requests[id] == ch {
			delete(e.requests, id)
		}
		e.mu.Unlock()
	}()
	if err := conn.Send(ctx, iq); err != nil {
		return nil, fmt.Errorf("send IQ request: %w", err)
	}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case res := <-ch:
		if res.err != nil {
			return nil, res.err
		}
		if res.element == nil {
			return nil, errors.New("empty IQ response")
		}
		if expectedBare != "" {
			expected, expErr := identity.ParseJID(expectedBare)
			from := res.element.Attr("from")
			if from == "" {
				if expErr != nil || !expected.Bare().EqualBare(e.cfg.Account.Bare()) {
					return nil, errors.New("IQ response is missing sender")
				}
				return res.element, nil
			}
			fromJID, parseErr := identity.ParseJID(from)
			if parseErr != nil || expErr != nil || !fromJID.Bare().EqualBare(expected.Bare()) {
				return nil, errors.New("IQ response sender does not match the request target")
			}
		}
		return res.element, nil
	}
}

func (e *Engine) failRequests(err error) {
	e.mu.Lock()
	pending := e.requests
	e.requests = make(map[string]chan iqResponse)
	e.mu.Unlock()
	for _, ch := range pending {
		ch <- iqResponse{err: err}
	}
}
