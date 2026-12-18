package engine

import (
	"context"
	"errors"
	"fmt"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/xmppwire"
)

type iqResponse struct {
	element *xmppwire.Element
	err     error
}

// RequestIQ sends an IQ get/set and waits for the matching result or error.
// Every request must carry an ID. On disconnect all pending callers receive an
// error instead of blocking forever.
func (e *Engine) RequestIQ(ctx context.Context, iq *xmppwire.Element) (*xmppwire.Element, error) {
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
