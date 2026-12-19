package engine

import (
	"context"
	"errors"
	"fmt"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/xmpp/wire"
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
	if iq == nil {
		return nil, errors.New("IQ request is nil")
	}
	expected := iq.Attr("to")
	if expected == "" {
		expected = e.cfg.Account.Bare().String()
	}
	return e.RequestIQFrom(ctx, iq, expected)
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
			if res.element.Attr("from") == "" {
				if !e.iqTargetAllowsMissingSender(expectedBare) {
					return nil, errors.New("IQ response is missing sender")
				}
			} else if !e.iqResponseSenderValid(res.element, expectedBare) {
				return nil, errors.New("IQ response sender does not match the request target")
			}
		}
		return res.element, nil
	}
}

// iqResponseSenderValid enforces RFC 6120 §8.1.2.1 response addressing. A
// missing sender is only allowed for the account's own archive/account
// target; server-generated replies may also carry the account's server domain.
func (e *Engine) iqTargetAllowsMissingSender(expectedRaw string) bool {
	expected, err := identity.ParseJID(expectedRaw)
	if err != nil {
		return false
	}
	account := e.cfg.Account.Bare()
	return expected.Bare().EqualBare(account) ||
		(expected.Local == "" && expected.Domain == account.Domain)
}

func (e *Engine) iqResponseSenderValid(iq *xmppwire.Element, expectedRaw string) bool {
	expected, err := identity.ParseJID(expectedRaw)
	if err != nil {
		return false
	}
	expected = expected.Bare()
	account := e.cfg.Account.Bare()
	ownTarget := expected.EqualBare(account)
	serverTarget := expected.Local == "" && expected.Domain == account.Domain
	raw := iq.Attr("from")
	if raw == "" {
		return ownTarget || serverTarget
	}
	from, err := identity.ParseJID(raw)
	if err != nil {
		return false
	}
	from = from.Bare()
	if from.EqualBare(expected) {
		return true
	}
	return (ownTarget || serverTarget) && from.Local == "" && from.Domain == account.Domain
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
