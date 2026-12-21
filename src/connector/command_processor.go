package connector

import (
	"context"
	"sync"
	"time"

	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/status"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

const commandRateLimit = time.Second

// connectorCommandProcessor combines pending-decision interception with
// per-user command rate limiting. It is installed after every command handler
// (including framework and main-package handlers) has been registered, so the
// concrete *commands.Processor remains available during initialization.
type connectorCommandProcessor struct {
	inner bridgev2.CommandProcessor
	conn  *Connector

	mu   sync.Mutex
	last map[id.UserID]time.Time
}

func (c *Connector) commandTime() time.Time {
	if c != nil && c.commandNow != nil {
		return c.commandNow()
	}
	return time.Now()
}

// InstallCommandHooks installs the runtime command processor wrapper. It is
// idempotent and must be called after all command handlers have been added.
func (c *Connector) InstallCommandHooks() {
	if c == nil || c.br == nil || c.br.Commands == nil {
		return
	}
	if _, ok := c.br.Commands.(*connectorCommandProcessor); ok {
		return
	}
	c.br.Commands = &connectorCommandProcessor{inner: c.br.Commands, conn: c}
}

func (p *connectorCommandProcessor) allowCommand(userID id.UserID) bool {
	if userID == "" || p.conn == nil {
		return true
	}
	now := p.conn.commandTime()
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.last == nil {
		p.last = make(map[id.UserID]time.Time)
	}
	if last, ok := p.last[userID]; ok {
		elapsed := now.Sub(last)
		if elapsed >= 0 && elapsed < commandRateLimit {
			return false
		}
	}
	p.last[userID] = now
	if len(p.last) > 4096 {
		cutoff := now.Add(-time.Minute)
		for uid, ts := range p.last {
			if ts.Before(cutoff) {
				delete(p.last, uid)
			}
		}
	}
	return true
}

func sendCommandStatusSuccess(ctx context.Context, conn *Connector, roomID id.RoomID, eventID id.EventID, user *bridgev2.User) {
	if conn == nil || conn.br == nil || conn.br.Matrix == nil || eventID == "" || user == nil {
		return
	}
	conn.br.Matrix.SendMessageStatus(ctx, &bridgev2.MessageStatus{
		Step:   status.MsgStepCommand,
		Status: event.MessageStatusSuccess,
	}, &bridgev2.MessageStatusEventInfo{
		RoomID:        roomID,
		SourceEventID: eventID,
		EventType:     event.EventMessage,
		MessageType:   event.MsgText,
		Sender:        user.MXID,
	})
}

func (p *connectorCommandProcessor) Handle(ctx context.Context, roomID id.RoomID, eventID id.EventID, user *bridgev2.User, message string, replyTo id.EventID) {
	if p == nil || p.inner == nil {
		return
	}
	if p.conn != nil && p.conn.decisions != nil &&
		p.conn.decisions.handleBotMessage(ctx, roomID, eventID, user, message) {
		sendCommandStatusSuccess(ctx, p.conn, roomID, eventID, user)
		return
	}
	if user != nil && !p.allowCommand(user.MXID) {
		if p.conn != nil && p.conn.br != nil {
			p.conn.br.Log.Debug().
				Stringer("user_id", user.MXID).
				Stringer("room_id", roomID).
				Msg("Dropping command due to rate limit")
		}
		sendCommandStatusSuccess(ctx, p.conn, roomID, eventID, user)
		return
	}
	p.inner.Handle(ctx, roomID, eventID, user, message, replyTo)
}
