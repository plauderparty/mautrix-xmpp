package engine

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/groups"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/messaging"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/omemo"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/xmpp/wire"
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
				if errors.Is(err, ErrStorage) {
					return err
				}
				// A malformed stanza cannot become valid by replaying it. Drop it
				// and acknowledge so it cannot poison every reconnect.
				e.log.Warn().Err(err).Msg("Ignoring undecodable message stanza")
				acknowledge(conn, stanza)
			}
		case "iq":
			if typ := stanza.Attr("type"); typ == "get" || typ == "set" {
				if len(stanza.Children) != 1 {
					if stanza.Attr("id") != "" {
						if err := conn.Send(ctx, xmppwire.BuildIQError(stanza, "modify", "bad-request")); err != nil {
							e.log.Debug().Err(err).Msg("Failed to reject malformed IQ without one child")
						}
					}
					acknowledge(conn, stanza)
					continue
				}
			}
			if e.handleBlockingIQ(ctx, conn, stanza) {
				acknowledge(conn, stanza)
				continue
			}
			if e.handleRosterPush(ctx, conn, stanza) {
				acknowledge(conn, stanza)
				continue
			}
			if e.handleDiscoInfoIQ(ctx, conn, stanza) {
				acknowledge(conn, stanza)
				continue
			}
			switch stanza.Attr("type") {
			case "result", "error":
				e.handleIQ(stanza)
			case "get", "set":
				if stanza.Attr("id") != "" {
					if err := conn.Send(ctx, xmppwire.BuildIQError(stanza, "cancel", "service-unavailable")); err != nil {
						e.log.Debug().Err(err).Msg("Failed to send IQ error for unsupported request")
					}
				}
			default:
				if stanza.Attr("id") != "" {
					if err := conn.Send(ctx, xmppwire.BuildIQError(stanza, "modify", "bad-request")); err != nil {
						e.log.Debug().Err(err).Msg("Failed to send IQ error for malformed request")
					}
				}
			}
			acknowledge(conn, stanza)
		case "presence":
			if e.handleSubscriptionPresence(ctx, stanza) {
				acknowledge(conn, stanza)
				continue
			}
			if !e.handleMUCPresence(ctx, stanza) {
				e.handleRosterPresence(ctx, stanza)
			}
			if room, subject, ok, err := xmppwire.DecodeMUCSubject(stanza); ok && err == nil {
				e.handleMUCSubject(ctx, room, subject)
			}
			acknowledge(conn, stanza)
		}
	}
}

func (e *Engine) handleMessage(ctx context.Context, conn Connection, stanza *xmppwire.Element) error {
	// Successful paths acknowledge explicitly. The caller only acknowledges
	// errors, so a stanza is never reported handled twice.
	if event, ok := xmppwire.DecodeUserNickPEPEvent(stanza); ok {
		e.handleUserNickPEPEvent(ctx, event)
		if stanza.Child("", "body") == nil && stanza.Child(xmppwire.NSClient, "body") == nil {
			acknowledge(conn, stanza)
			return nil
		}
	}
	if event, ok := xmppwire.DecodeAvatarPEPEvent(stanza); ok {
		e.handleAvatarPEPEvent(ctx, event)
		acknowledge(conn, stanza)
		return nil
	}
	if room, subject, ok, err := xmppwire.DecodeMUCSubject(stanza); ok {
		if err == nil {
			e.handleMUCSubject(ctx, room, subject)
		}
		if stanza.Child("", "body") == nil && stanza.Child(xmppwire.NSClient, "body") == nil {
			acknowledge(conn, stanza)
			return nil
		}
	}
	if invite, ok, err := xmppwire.DecodeMUCInvite(stanza, e.cfg.Account); ok {
		if err != nil {
			return err
		}
		return e.handleMUCInvite(ctx, conn, invite, stanza)
	}
	if invite, ok, err := xmppwire.DecodeDirectMUCInvite(stanza, e.cfg.Account); ok {
		if err != nil {
			return err
		}
		return e.handleMUCInvite(ctx, conn, invite, stanza)
	}
	opts := xmppwire.DecodeOptions{
		Account:   e.cfg.Account,
		AllowHTTP: e.cfg.AllowHTTP,
		Now:       e.cfg.Now(),
	}
	if queryID, isMAM := xmppwire.MAMResultQueryID(stanza); isMAM {
		opts.MAM = e.activeMAMContext(queryID)
		if opts.MAM == nil {
			// Unsolicited or stale archive results must not be delivered as
			// live messages (XEP-0313 §8.2).
			acknowledge(conn, stanza)
			return nil
		}
	}
	info, err := xmppwire.InspectMessage(stanza, opts)
	if errors.Is(err, xmppwire.ErrNotMessage) {
		acknowledge(conn, stanza)
		return nil
	}
	if err != nil {
		return err
	}
	chat, err := e.resolveChat(info)
	if err != nil {
		return err
	}
	if blocked, err := e.inboundDirectBlocked(ctx, info, chat); err != nil {
		return fmt.Errorf("%w: check XMPP block list: %v", ErrStorage, err)
	} else if blocked {
		e.log.Debug().Str("from", info.From.String()).Msg("Dropping direct message from blocked XMPP user")
		acknowledge(conn, stanza)
		return nil
	}
	opts.Chat = chat
	if chat.Kind == messaging.ChatGroup && e.roomSupportsOccupantID(chat.Peer) {
		opts.TrustOccupantID = true
	}
	// Enforce a known MUC private occupant's real-JID block before any OMEMO
	// decryption attempts, matching the direct-chat ordering invariant.
	selfPrivate := false
	if chat.Kind == messaging.ChatPM {
		if occ, ok := e.occupantByID(chat.Peer, chat.OccupantID); ok {
			if occ.RealJID != nil {
				blocked, blockErr := e.IsBlocked(ctx, *occ.RealJID)
				if blockErr != nil {
					return fmt.Errorf("%w: check XMPP block list: %v", ErrStorage, blockErr)
				}
				if blocked {
					e.log.Debug().Str("from", occ.RealJID.String()).Str("room", chat.Peer.String()).Msg("Dropping MUC private message from blocked XMPP user")
					acknowledge(conn, stanza)
					return nil
				}
			}
			selfPrivate = e.isSelfOccupant(chat.Peer, occ.ID)
		}
	}
	var omemoRec *omemo.StoredAccount
	if store, ok := e.omemoInfra(); ok && chat.Kind == messaging.ChatDirect {
		rec, loadErr := store.LoadOMEMOAccount(ctx, e.cfg.Account)
		if loadErr != nil {
			return fmt.Errorf("%w: load OMEMO account state: %v", ErrStorage, loadErr)
		}
		if rec == nil {
			rec = &omemo.StoredAccount{Status: omemo.StatusPending, Desired: omemo.DesiredEnabled}
		}
		rec.Normalize()
		omemoRec = rec
		if rec.Status == omemo.StatusActive && rec.Sealed != "" && rec.DeviceID != 0 {
			enc, found, parseErr := xmppwire.DecodeEncryptedInbound(stanza, opts, e.cfg.Account, rec.DeviceID)
			if found && parseErr == nil && enc.Protocol == omemo.Protocol2 {
				handled, handleErr := e.handleOMEMOInbound(ctx, conn, stanza, info, enc, opts)
				if handleErr != nil {
					return handleErr
				}
				if handled {
					return nil
				}
			} else if found && parseErr == nil && enc.Protocol == omemo.ProtocolLegacy {
				handled, handleErr := e.handleLegacyOMEMOInbound(ctx, conn, stanza, info, enc, opts)
				if handleErr != nil {
					return handleErr
				}
				if handled {
					return nil
				}
			} else if found && parseErr != nil {
				isCarbon := enc.Base != nil && enc.Base.IsCarbon
				if (info.MAM || isCarbon) && errors.Is(parseErr, omemo.ErrNotForUs) {
					// Archived and carbon copies encrypted only for other
					// devices are not content for this bridge endpoint and are
					// often older than the bridge device itself. Do not turn
					// them into visible unsupported-content placeholders. Never
					// expose a fallback body while skipping the stanza.
					e.log.Debug().
						Str("error_type", errorCategory(parseErr)).
						Bool("is_mam", info.MAM).
						Bool("is_carbon", isCarbon).
						Msg("Skipping OMEMO copy not addressed to this account device")
					acknowledge(conn, stanza)
					return nil
				}
				e.log.Debug().
					Str("error_type", errorCategory(parseErr)).
					Bool("is_mam", info.MAM).
					Msg("Encrypted OMEMO stanza could not be decoded; showing placeholder")
			}
		}
	}
	event, err := xmppwire.DecodeMessage(stanza, opts)
	if errors.Is(err, xmppwire.ErrNotMessage) {
		acknowledge(conn, stanza)
		return nil
	}
	if err != nil {
		return err
	}
	if chat.Kind == messaging.ChatDirect && !event.IsMAM && omemoContentEvent(event) {
		encryptedMarker := false
		for _, marker := range event.Unsupported {
			if strings.HasPrefix(marker, "encrypted:") {
				encryptedMarker = true
				break
			}
		}
		if !encryptedMarker {
			if store, ok := e.omemoInfra(); ok {
				if mode, modeErr := store.GetOMEMOChatMode(ctx, e.cfg.Account, chat.PortalID()); modeErr == nil && mode == omemo.ChatEncrypted {
					event.CleartextInEncrypted = true
				}
			}
		}
	}
	omemoRecoveryCandidate := false
	encryptedMarker := ""
	chatModeBefore := ""
	if _, ok := e.omemoInfra(); ok {
		store := e.store.(OMEMOStore)
		for _, unsupported := range event.Unsupported {
			if strings.HasPrefix(unsupported, "encrypted:") {
				encryptedMarker = unsupported
				if omemoSupportedMarker(unsupported) {
					if before, _, modeErr := e.ensureOMEMOChatEncrypted(ctx, store, chat); modeErr != nil {
						e.log.Warn().Err(modeErr).Msg("Failed to persist encrypted OMEMO chat policy")
					} else {
						chatModeBefore = before
					}
				}
				omemoRecoveryCandidate = chat.Kind == messaging.ChatDirect && !event.IsMAM &&
					omemoSupportedMarker(unsupported) && !event.Sender.IsZero() &&
					!event.Sender.EqualBare(e.cfg.Account)
				break
			}
		}
	}
	if chat.Kind == messaging.ChatPM {
		if occ, ok := e.occupantByID(chat.Peer, chat.OccupantID); ok {
			event.OccupantID, event.OccupantNick = occ.ID, occ.Nick
			if occ.RealJID != nil {
				// Preserve the known real JID for deferred inbox delivery and
				// blocking checks after the live roster has been discarded.
				event.DisclosedRealJID = occ.RealJID
			}
		}
		if selfPrivate {
			event.FromSelf = true
			event.Sender = e.cfg.Account.Bare()
		}
	}
	if chat.Kind == messaging.ChatGroup {
		// Resolve the room-scoped resource against presence learned from the
		// room service. A message's extension elements are never authoritative
		// unless the room advertised XEP-0421 and the decoder used its stable
		// identifier.
		var (
			occ groups.Occupant
			ok  bool
		)
		if opts.TrustOccupantID && info.OccupantID != "" {
			occ, ok = e.occupantByID(chat.Peer, event.OccupantID)
		}
		if !ok {
			occ, ok = e.occupantByNick(chat.Peer, event.OccupantNick)
		}
		if ok {
			event.OccupantID, event.OccupantNick = occ.ID, occ.Nick
			if e.cfg.AllowRealJID && occ.RealJID != nil {
				real := occ.RealJID.Bare()
				event.DisclosedRealJID, event.Sender = &real, real
			}
			if e.isSelfOccupant(chat.Peer, occ.ID) {
				event.FromSelf = true
				event.Sender = e.cfg.Account.Bare()
			}
		}
	}
	if event.Kind == messaging.EventTyping || info.ChatState != "" {
		if typing := e.inboundTypingEvent(info, event); typing != nil {
			e.deliverTyping(ctx, typing)
		}
		if event.Kind == messaging.EventTyping {
			acknowledge(conn, stanza)
			return nil
		}
	}
	if e.captureArchiveEvent(ctx, info, event) {
		acknowledge(conn, stanza)
		return nil
	}

	if event.OriginID != "" {
		suppressed, err := e.store.IsBridgeOrigin(ctx, e.cfg.Account, chat.PortalID(), event.OriginID)
		if err != nil {
			return fmt.Errorf("%w: check bridge echo suppression: %v", ErrStorage, err)
		}
		if suppressed {
			e.recordSuppressedEchoAliases(ctx, event)
			acknowledge(conn, stanza)
			return nil
		}
	}

	if encryptedMarker != "" {
		if waiting, err := e.deferredOMEMOBlocked(ctx, event); err != nil {
			return fmt.Errorf("%w: %v", ErrStorage, err)
		} else if waiting {
			acknowledge(conn, stanza)
			return nil
		}
	}

	if omemoRecoveryCandidate {
		if deferrable, triggerRecovery := omemoInboundDeferDecision(omemoRec); deferrable {
			event.RemoteID = assignRemoteID(event)
			notify := chatModeBefore != omemo.ChatPlaintext &&
				(triggerRecovery || chatModeBefore != omemo.ChatEncrypted)
			handled, err := e.deferOMEMOInbound(ctx, stanza, event, triggerRecovery, notify)
			if err != nil {
				return err
			}
			if handled {
				if triggerRecovery {
					e.scheduleOMEMOAutoEnable(ctx, chat)
				}
				acknowledge(conn, stanza)
				return nil
			}
		}
		e.scheduleOMEMOAutoEnable(ctx, chat)
	}

	event.RemoteID = assignRemoteID(event)

	id, inserted, err := e.persistInbound(ctx, event)
	if err != nil {
		return err
	}
	// The stanza is durable now. Acknowledge before doing potentially slow
	// Matrix-side work; a later crash will replay from the inbox instead of
	// asking the XMPP server to redeliver to a process that may have acked it.
	acknowledge(conn, stanza)
	if !inserted {
		return nil
	}
	if e.claimInboxDelivery(id) {
		e.deliverClaimedInbox(ctx, id, event, 0, e.cfg.Now())
	}
	return nil
}

// recordSuppressedEchoAliases stores additional identifiers (for example
// server-assigned XEP-0359 stanza IDs) observed on an own-message echo that was
// suppressed as a bridge origin. It is best effort: the echo is already
// acknowledged and legacy stores without alias support remain valid.
func (e *Engine) recordSuppressedEchoAliases(ctx context.Context, event *messaging.Event) {
	if event == nil || event.OriginID == "" {
		return
	}
	if aliaser, ok := e.store.(EchoRefAliaser); ok {
		aliases := make([]string, 0, len(event.StanzaIDs)+1)
		for _, sid := range event.StanzaIDs {
			if sid.ID != "" && sid.ID != event.OriginID {
				aliases = append(aliases, sid.ID)
			}
		}
		if event.RawID != "" && event.RawID != event.OriginID {
			aliases = append(aliases, event.RawID)
		}
		if len(aliases) > 0 {
			if err := aliaser.AliasBridgeOriginRefs(ctx, e.cfg.Account, event.Chat.PortalID(), event.OriginID, aliases); err != nil {
				e.log.Debug().Err(err).Str("portal", event.Chat.PortalID()).Msg("Failed to store echo identifier aliases")
			}
		}
	}
	if sink, ok := e.sink.(EchoSink); ok {
		sink.HandleSuppressedEcho(ctx, event)
	}
}

func (e *Engine) inboundTypingEvent(info *xmppwire.MessageInfo, event *messaging.Event) *messaging.Event {
	if event == nil || info == nil || info.ChatState == "" || event.IsMAM {
		return nil
	}
	if event.Chat.Kind == messaging.ChatDirect && event.Sender.EqualBare(e.cfg.Account.Bare()) {
		return nil
	}
	if event.Chat.Kind == messaging.ChatPM && event.DisclosedRealJID != nil &&
		event.DisclosedRealJID.Bare().EqualBare(e.cfg.Account.Bare()) {
		return nil
	}
	if event.FromSelf {
		return nil
	}
	var typing bool
	switch info.ChatState {
	case "composing":
		typing = true
	case "paused", "active", "inactive", "gone":
	default:
		return nil
	}
	return &messaging.Event{
		Kind: messaging.EventTyping, Account: event.Account, Chat: event.Chat,
		Timestamp: event.Timestamp, Sender: event.Sender, SenderResource: event.SenderResource,
		OccupantID: event.OccupantID, OccupantNick: event.OccupantNick,
		DisclosedRealJID: event.DisclosedRealJID, FromSelf: event.FromSelf, Typing: typing,
	}
}

func (e *Engine) resolveChat(info *xmppwire.MessageInfo) (messaging.Chat, error) {
	if info.From.Local == "" {
		return messaging.Chat{}, errors.New("message without a localpart sender")
	}
	e.mu.Lock()
	state := e.rooms[info.From.Bare().String()]
	roomKnown := state != nil
	joined := roomKnown && state.joined
	room := info.From.Bare()
	e.mu.Unlock()
	if info.Type == "groupchat" {
		if !joined {
			return messaging.Chat{}, fmt.Errorf("group message from unjoined room %s", room)
		}
		return messaging.GroupChat(room), nil
	}
	if roomKnown && !joined && !info.From.IsBare() {
		// A room-scoped message from a known but unjoined MUC must never fall
		// through and create a direct portal addressed to the room JID.
		return messaging.Chat{}, fmt.Errorf("message from unjoined MUC %s", room)
	}
	if joined && !info.From.IsBare() {
		// A chat-type message from room/nick is a private message, not a
		// group message reflected by the room. If the sender is not in the
		// live roster it must not fall through and become a public message.
		if info.Type == "chat" || info.Type == "normal" || info.Type == "" {
			var (
				occ groups.Occupant
				ok  bool
			)
			if e.roomSupportsOccupantID(room) && info.OccupantID != "" {
				occ, ok = e.occupantByID(room, info.OccupantID)
			}
			if !ok {
				occ, ok = e.occupantByNick(room, info.From.Resource)
			}
			if ok && occ.ID != "" {
				return messaging.PrivateChat(room, occ.ID), nil
			}
			return messaging.Chat{}, fmt.Errorf("private message from unknown occupant %s", info.From)
		}
		return messaging.GroupChat(room), nil
	}
	// A sent carbon or an own archive entry has the account as From, so the
	// peer is the recipient. A carbon addressed to room/nick is a private
	// message from this account; treating its bare room as a direct peer would
	// create a bogus direct portal for the whole room.
	if info.From.Bare().EqualBare(e.cfg.Account) && !info.To.IsZero() {
		e.mu.Lock()
		roomState := e.rooms[info.To.Bare().String()]
		toRoom := roomState != nil && roomState.joined
		e.mu.Unlock()
		if toRoom && !info.To.IsBare() {
			return messaging.Chat{}, errors.New("sent private-message carbons are not yet represented")
		}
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
	var query *mamQuery
	if query = e.queries[id]; query != nil && isError {
		if e.iqResponseSenderValid(stanza, query.archive.String()) {
			delete(e.queries, id)
			queryResultCh = query.result
		} else {
			e.log.Warn().Str("id", id).Msg("Ignoring MAM error IQ from an unexpected sender")
			query = nil
		}
	}
	e.mu.Unlock()
	if requestCh != nil {
		if isError {
			requestCh <- iqResponse{err: &IQError{Condition: iqErrorCondition(stanza)}}
		} else {
			requestCh <- iqResponse{element: stanza}
		}
	}
	if queryResultCh != nil {
		queryResultCh <- queryResult{err: fmt.Errorf("archive query failed: %s", iqErrorCondition(stanza))}
		return
	}
	if query != nil && !isError && stanza.Attr("type") == "result" {
		if !e.iqResponseSenderValid(stanza, query.archive.String()) {
			e.log.Warn().Str("id", id).Msg("Ignoring MAM result IQ from an unexpected sender")
			return
		}
		fin, ok := xmppwire.DecodeMAMFin(stanza)
		if !ok {
			e.finishMAMQuery(stanza, nil, ErrMAMUnsupported)
			return
		}
		e.finishMAMQuery(stanza, fin, nil)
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

func (e *Engine) inboundDirectBlocked(ctx context.Context, info *xmppwire.MessageInfo, chat messaging.Chat) (bool, error) {
	if chat.Kind != messaging.ChatDirect {
		return false, nil
	}
	blocked, err := e.IsBlocked(ctx, chat.Peer.Bare())
	if err != nil || blocked {
		return blocked, err
	}
	if info != nil && !info.From.IsZero() && !info.From.Bare().EqualBare(e.cfg.Account) {
		blocked, err = e.IsBlocked(ctx, info.From)
	}
	return blocked, err
}

func (e *Engine) eventBlocked(ctx context.Context, event *messaging.Event) (bool, error) {
	if event == nil {
		return false, nil
	}
	if event.Chat.Kind == messaging.ChatPM {
		if event.DisclosedRealJID != nil && !event.DisclosedRealJID.IsZero() {
			return e.IsBlocked(ctx, *event.DisclosedRealJID)
		}
		return e.PrivateChatBlocked(ctx, event.Chat)
	}
	if event.Chat.Kind != messaging.ChatDirect {
		return false, nil
	}
	blocked, err := e.IsBlocked(ctx, event.Chat.Peer.Bare())
	if err != nil || blocked {
		return blocked, err
	}
	if !event.Sender.IsZero() && !event.Sender.Bare().EqualBare(e.cfg.Account) {
		sender := event.Sender.Bare()
		sender.Resource = event.SenderResource
		blocked, err = e.IsBlocked(ctx, sender)
	}
	return blocked, err
}
