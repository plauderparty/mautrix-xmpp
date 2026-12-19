package engine

import (
	"context"
	"errors"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/messaging"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/xmpp/wire"
)

type typingUpdate struct {
	chat   messaging.Chat
	typing bool
}

// SendTyping queues an ephemeral XEP-0085 state for delivery on the current
// connection. It never enters the durable outbox, never retries, and silently
// drops when offline. A newer state for the same portal replaces an unsent one.
func (e *Engine) SendTyping(ctx context.Context, chat messaging.Chat, typing bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !chat.Valid() {
		return errors.New("invalid chat for typing state")
	}
	e.typingMu.Lock()
	if e.typingConn == nil {
		e.typingMu.Unlock()
		return nil
	}
	e.typingPending[chat.PortalID()] = typingUpdate{chat: chat, typing: typing}
	e.typingMu.Unlock()
	select {
	case e.typingWake <- struct{}{}:
	default:
	}
	return nil
}

func (e *Engine) startTypingSession(conn Connection) {
	e.typingMu.Lock()
	e.typingConn = conn
	clear(e.typingPending)
	e.typingMu.Unlock()
}

func (e *Engine) endTypingSession(conn Connection) {
	e.typingMu.Lock()
	if e.typingConn == conn {
		e.typingConn = nil
		clear(e.typingPending)
	}
	e.typingMu.Unlock()
}

func (e *Engine) typingLoop(ctx context.Context, conn Connection) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-e.typingWake:
		}
		e.typingMu.Lock()
		if e.typingConn != conn {
			e.typingMu.Unlock()
			return
		}
		pending := e.typingPending
		e.typingPending = make(map[string]typingUpdate)
		e.typingMu.Unlock()
		for _, update := range pending {
			if ctx.Err() != nil {
				return
			}
			e.sendTypingOnce(ctx, conn, update)
		}
	}
}

func (e *Engine) sendTypingOnce(ctx context.Context, conn Connection, update typingUpdate) {
	chat := update.chat
	target := identity.JID{}
	switch chat.Kind {
	case messaging.ChatDirect:
		blocked, err := e.IsBlocked(ctx, chat.Peer.Bare())
		if err != nil {
			e.log.Debug().Err(err).Msg("Could not check block list for typing state")
			return
		}
		if blocked {
			return
		}
	case messaging.ChatGroup:
		if !e.isRoomJoined(chat.Peer) {
			return
		}
	case messaging.ChatPM:
		if !e.isRoomJoined(chat.Peer) {
			return
		}
		blocked, err := e.PrivateChatBlocked(ctx, chat)
		if err != nil || blocked {
			return
		}
		var ok bool
		target, ok = e.privateTarget(chat.Peer, chat.OccupantID)
		if !ok {
			return
		}
	default:
		return
	}
	stanza, err := xmppwire.BuildChatState(chat, target, update.typing, "")
	if err != nil {
		e.log.Debug().Err(err).Msg("Could not build typing state")
		return
	}
	if err := conn.Send(ctx, stanza); err != nil {
		// Typing is advisory and time-bounded by the Matrix client. Never retry
		// it, especially when the write outcome is ambiguous.
		e.log.Debug().Err(err).Str("portal", chat.PortalID()).Msg("Failed to send typing state")
	}
}

// DeliverTyping forwards an inbound chat state to an optional ephemeral sink.
// It never persists the state or creates a Matrix portal.
func (e *Engine) deliverTyping(ctx context.Context, event *messaging.Event) {
	sink, ok := e.sink.(TypingSink)
	if !ok || event == nil {
		return
	}
	if err := sink.HandleTyping(ctx, event); err != nil {
		e.log.Debug().Err(err).Str("portal", event.Chat.PortalID()).Msg("Failed to forward typing state")
	}
}
