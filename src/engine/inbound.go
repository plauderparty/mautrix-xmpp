package engine

import (
	"context"
	"errors"
	"fmt"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/messaging"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/xmppwire"
)

func (e *Engine) receiveLoop(ctx context.Context, conn Connection) error {
	for {
		stanza, err := conn.Next(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return err
		}
		if stanza == nil {
			continue
		}
		switch stanza.Name.Local {
		case "message":
			if err := e.handleMessage(ctx, conn, stanza); err != nil {
				// A single malformed stanza must not tear down the session.
				e.log.Warn().Err(err).Msg("Ignoring undecodable message stanza")
			}
		case "iq":
			e.handleIQ(stanza)
		case "presence":
			e.handleMUCPresence(ctx, stanza)
			if room, subject, ok, err := xmppwire.DecodeMUCSubject(stanza); ok && err == nil {
				e.handleMUCSubject(ctx, room, subject)
			}
		}
	}
}

func (e *Engine) handleMessage(ctx context.Context, conn Connection, stanza *xmppwire.Element) error {
	if fin, ok := xmppwire.DecodeMAMFin(stanza); ok {
		e.completeQuery(fin)
		return nil
	}
	if room, subject, ok, err := xmppwire.DecodeMUCSubject(stanza); ok {
		if err == nil {
			e.handleMUCSubject(ctx, room, subject)
		}
		if stanza.Child("", "body") == nil && stanza.Child(xmppwire.NSClient, "body") == nil {
			return nil
		}
	}
	info, err := xmppwire.InspectMessage(stanza)
	if errors.Is(err, xmppwire.ErrNotMessage) {
		return nil
	}
	if err != nil {
		return err
	}
	chat, err := e.resolveChat(info)
	if err != nil {
		return err
	}
	event, err := xmppwire.DecodeMessage(stanza, xmppwire.DecodeOptions{
		Account:      e.cfg.Account,
		Chat:         chat,
		AllowRealJID: e.cfg.AllowRealJID,
		AllowHTTP:    e.cfg.AllowHTTP,
		Now:          e.cfg.Now(),
	})
	if errors.Is(err, xmppwire.ErrNotMessage) {
		return nil
	}
	if err != nil {
		return err
	}
	if chat.Kind == messaging.ChatGroup && e.isSelfOccupant(chat.Peer, event.OccupantID, event.OccupantNick) {
		event.FromSelf = true
		event.Sender = e.cfg.Account.Bare()
	}
	if chat.Kind == messaging.ChatGroup && e.cfg.AllowRealJID && event.DisclosedRealJID == nil {
		if real := e.disclosedRealJID(chat.Peer, event.OccupantID, event.OccupantNick); real != nil {
			event.DisclosedRealJID, event.Sender = real, real.Bare()
		}
	}
	if e.captureArchiveEvent(ctx, info, event) {
		return nil
	}

	if event.OriginID != "" {
		suppressed, err := e.store.IsBridgeOrigin(ctx, e.cfg.Account, chat.PortalID(), event.OriginID)
		if err != nil {
			return fmt.Errorf("check bridge echo suppression: %w", err)
		}
		if suppressed {
			return nil
		}
	}

	event.RemoteID = assignRemoteID(event)

	keys := event.DedupKeys()
	first, err := e.store.Claim(ctx, keys, e.cfg.Now())
	if err != nil {
		return fmt.Errorf("claim inbound identifiers: %w", err)
	}
	if !first {
		return nil
	}
	if err := e.sink.HandleEvent(ctx, event); err != nil {
		if releaseErr := e.store.Release(ctx, keys); releaseErr != nil {
			e.log.Warn().Err(releaseErr).Msg("Failed to release inbound claim")
		}
		return fmt.Errorf("hand event to Matrix side: %w", err)
	}
	if err := e.store.Commit(ctx, keys); err != nil {
		return fmt.Errorf("commit inbound identifiers: %w", err)
	}

	// Receipts are best-effort and only meaningful for direct inbound messages.
	if e.cfg.AutoReceipts && event.Kind == messaging.EventMessage && event.ReceiptRequested &&
		chat.Kind == messaging.ChatDirect && event.RawID != "" && !event.Sender.Bare().EqualBare(e.cfg.Account) {
		to := event.Sender
		to.Resource = event.SenderResource
		if err := conn.Send(ctx, xmppwire.BuildReceipt(to.String(), event.RawID)); err != nil {
			e.log.Debug().Err(err).Msg("Failed to send XEP-0184 receipt")
		}
	}
	return nil
}

func (e *Engine) resolveChat(info *xmppwire.MessageInfo) (messaging.Chat, error) {
	if info.From.Local == "" {
		return messaging.Chat{}, errors.New("message without a localpart sender")
	}
	e.mu.Lock()
	state := e.rooms[info.From.Bare().String()]
	joined := state != nil && state.joined
	room := info.From.Bare()
	e.mu.Unlock()
	if info.Type == "groupchat" {
		if !joined {
			return messaging.Chat{}, fmt.Errorf("group message from unjoined room %s", room)
		}
		return messaging.GroupChat(room), nil
	}
	if joined && !info.From.IsBare() {
		return messaging.GroupChat(room), nil
	}
	// A sent carbon or an own archive entry has the account as From, so the
	// peer is the recipient. This also covers a note-to-self conversation.
	if info.From.Bare().EqualBare(e.cfg.Account) && !info.To.IsZero() {
		return messaging.DirectChat(info.To.Bare()), nil
	}
	return messaging.DirectChat(info.From.Bare()), nil
}

func assignRemoteID(event *messaging.Event) string {
	key, ok := event.PrimaryIDKey()
	if !ok {
		key = event.FallbackIDKey()
	}
	return identity.MessageID(key)
}

func (e *Engine) handleIQ(stanza *xmppwire.Element) {
	id := stanza.Attr("id")
	if id == "" {
		return
	}
	isError := stanza.Attr("type") == "error"
	e.mu.Lock()
	requestCh := e.requests[id]
	if requestCh != nil {
		delete(e.requests, id)
	}
	var queryResultCh chan queryResult
	if isError {
		if query := e.queries[id]; query != nil {
			queryResultCh = query.result
			delete(e.queries, id)
		}
	}
	e.mu.Unlock()
	if requestCh != nil {
		if isError {
			requestCh <- iqResponse{err: fmt.Errorf("IQ request failed: %s", iqErrorCondition(stanza))}
		} else {
			requestCh <- iqResponse{element: stanza}
		}
	}
	if queryResultCh != nil {
		queryResultCh <- queryResult{err: fmt.Errorf("archive query failed: %s", iqErrorCondition(stanza))}
	}
}

func iqErrorCondition(stanza *xmppwire.Element) string {
	errEl := stanza.Child(xmppwire.NSClient, "error")
	if errEl == nil {
		errEl = stanza.Child("", "error")
	}
	if errEl == nil {
		return "unknown error"
	}
	for _, child := range errEl.Children {
		if child.Name.Space == "urn:ietf:params:xml:ns:xmpp-stanzas" {
			return child.Name.Local
		}
	}
	return "unknown error"
}
