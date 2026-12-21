package engine

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"time"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/messaging"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/xmpp/wire"
)

type queryResult struct {
	fin *xmppwire.MAMFin
	err error
}

type mamQuery struct {
	queryID string
	archive identity.JID
	result  chan queryResult
	capture chan *messaging.Event
}

func randomID(prefix string) string {
	var b [12]byte
	if _, err := rand.Read(b[:]); err != nil {
		return fmt.Sprintf("%s%d", prefix, time.Now().UnixNano())
	}
	return prefix + hex.EncodeToString(b[:])
}

// FetchMAM requests one forward archive page from after and hands every result
// message to the sink before returning. The saved cursor is advanced only when
// the sink accepted the page (the receive loop handles results before fin).
func (e *Engine) FetchMAM(ctx context.Context, chat messaging.Chat, after string) (FetchResult, error) {
	_, result, err := e.fetchMAM(ctx, chat, nil, after, false)
	return result, err
}

// FetchMAMPage requests one archive page for bridgev2 backfill and returns the
// events instead of delivering them. A nil before means no RSM before element;
// a pointer to an empty string fetches the newest page.
func (e *Engine) FetchMAMPage(ctx context.Context, chat messaging.Chat, before *string, after string) ([]*messaging.Event, FetchResult, error) {
	return e.fetchMAM(ctx, chat, before, after, true)
}

func (e *Engine) fetchMAM(ctx context.Context, chat messaging.Chat, before *string, after string, captureMode bool) ([]*messaging.Event, FetchResult, error) {
	if !chat.Valid() {
		return nil, FetchResult{}, fmt.Errorf("invalid chat for archive query")
	}
	return e.fetchMAMQuery(ctx, &chat, before, after, e.cfg.MAMPageSize, captureMode)
}

// fetchMAMQuery runs one MAM page. A nil chat queries the account's global
// archive without a "with" filter. The caller must not hold mamMu.
func (e *Engine) fetchMAMQuery(ctx context.Context, chat *messaging.Chat, before *string, after string, pageSize int, captureMode bool) ([]*messaging.Event, FetchResult, error) {
	if chat != nil && !chat.Valid() {
		return nil, FetchResult{}, fmt.Errorf("invalid chat for archive query")
	}
	if pageSize <= 0 {
		pageSize = e.cfg.MAMPageSize
	}
	if pageSize <= 0 {
		pageSize = 50
	}
	e.mamMu.Lock()
	defer e.mamMu.Unlock()
	conn := e.connection()
	if conn == nil {
		return nil, FetchResult{}, ErrNotConnected
	}
	queryID := randomID("mam-")
	resultCh := make(chan queryResult, 1)
	var captureCh chan *messaging.Event
	if captureMode {
		captureCh = make(chan *messaging.Event, pageSize*2+16)
	}
	to, with := "", ""
	archive := e.cfg.Account.Bare()
	if chat != nil {
		if chat.Kind == messaging.ChatGroup {
			archive = chat.Peer.Bare()
			to = archive.String()
		} else {
			with = chat.Peer.Bare().String()
		}
	}
	e.mu.Lock()
	e.queries[queryID] = &mamQuery{queryID: queryID, archive: archive, result: resultCh, capture: captureCh}
	e.mu.Unlock()
	defer func() {
		e.mu.Lock()
		delete(e.queries, queryID)
		e.mu.Unlock()
	}()

	iq := xmppwire.BuildMAMQueryPage(queryID, to, with, before, after, pageSize)
	if err := conn.Send(ctx, iq); err != nil {
		return nil, FetchResult{}, fmt.Errorf("send archive query: %w", err)
	}
	var events []*messaging.Event
	for {
		select {
		case <-ctx.Done():
			return events, FetchResult{}, ctx.Err()
		case event := <-captureCh:
			events = append(events, event)
		case res := <-resultCh:
			if captureMode {
				// Results precede fin in the stanza stream. Drain anything that
				// was already queued before returning the page.
			drain:
				for {
					select {
					case event := <-captureCh:
						events = append(events, event)
					default:
						break drain
					}
				}
			}
			if res.err != nil {
				return events, FetchResult{}, res.err
			}
			out := FetchResult{First: res.fin.First, Last: res.fin.Last, Count: res.fin.Count, Complete: res.fin.Complete}
			if !captureMode && out.Last != "" && chat != nil {
				if err := e.store.SetCursor(ctx, e.cfg.Account, MAMCursorScope(*chat), out.Last); err != nil {
					return events, out, fmt.Errorf("save archive cursor: %w", err)
				}
			}
			return events, out, nil
		}
	}
}

// MAMCursorScope is the CursorStore key for one conversation's archive.
func MAMCursorScope(chat messaging.Chat) string {
	return "mam:" + chat.PortalID()
}

func (e *Engine) activeMAMContext(queryID string) *xmppwire.MAMContext {
	if queryID == "" {
		return nil
	}
	e.mu.Lock()
	query := e.queries[queryID]
	e.mu.Unlock()
	if query == nil || query.archive.IsZero() {
		return nil
	}
	return &xmppwire.MAMContext{QueryID: query.queryID, Archive: query.archive}
}

// finishMAMQuery removes an active query by its IQ id and delivers the final
// result. A missing fin or a mismatched queryid is a protocol failure rather
// than a silent hang.
func (e *Engine) finishMAMQuery(iq *xmppwire.Element, fin *xmppwire.MAMFin, err error) {
	if iq == nil {
		return
	}
	id := iq.Attr("id")
	e.mu.Lock()
	query := e.queries[id]
	if query != nil {
		delete(e.queries, id)
	}
	e.mu.Unlock()
	if query == nil {
		return
	}
	switch {
	case err != nil:
		query.result <- queryResult{err: err}
	case fin == nil:
		query.result <- queryResult{err: ErrMAMUnsupported}
	case fin.QueryID != "" && fin.QueryID != query.queryID:
		query.result <- queryResult{err: errors.New("archive query returned a mismatched queryid")}
	default:
		fin.QueryID = query.queryID
		query.result <- queryResult{fin: fin}
	}
}

func (e *Engine) failQueries(err error) {
	e.mu.Lock()
	pending := e.queries
	e.queries = make(map[string]*mamQuery)
	e.mu.Unlock()
	for _, query := range pending {
		query.result <- queryResult{err: err}
	}
}

// archiveCaptureActive reports whether this MAM result belongs to a backfill
// query that captures events instead of delivering them live.
func (e *Engine) archiveCaptureActive(info *xmppwire.MessageInfo) bool {
	if info == nil || !info.MAM || info.MAMQueryID == "" {
		return false
	}
	e.mu.Lock()
	query := e.queries[info.MAMQueryID]
	e.mu.Unlock()
	return query != nil && query.capture != nil
}

func (e *Engine) captureArchiveEvent(ctx context.Context, info *xmppwire.MessageInfo, event *messaging.Event) bool {
	if !e.archiveCaptureActive(info) {
		return false
	}
	e.mu.Lock()
	query := e.queries[info.MAMQueryID]
	e.mu.Unlock()
	if query == nil || query.capture == nil {
		return false
	}
	if event.RemoteID == "" {
		event.RemoteID = assignRemoteID(event)
	}
	select {
	case query.capture <- event:
		return true
	case <-ctx.Done():
		// The query disappeared or its caller was cancelled. Report that the
		// event was not captured so the caller can fall back to delivery.
		return false
	}
}
