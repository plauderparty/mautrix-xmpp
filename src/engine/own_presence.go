package engine

import (
	"context"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/presence"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/xmpp/wire"
)

// SetOwnPresence changes the desired presence of the XMPP account. It is
// ephemeral live state: the latest value is coalesced and sent on the current
// connection when it differs from the last advertised presence. It never
// enters the durable outbox or retries after a disconnect.
func (e *Engine) SetOwnPresence(opts presence.Options) {
	if e == nil {
		return
	}
	opts = presence.NormalizeOptions(opts)
	e.ownPresenceMu.Lock()
	changed := e.ownPresenceDesired != opts
	e.ownPresenceDesired = opts
	e.ownPresenceMu.Unlock()
	if changed {
		select {
		case e.ownPresenceWake <- struct{}{}:
		default:
		}
	}
}

func (e *Engine) startOwnPresenceSession(conn Connection, resumed bool) {
	e.ownPresenceMu.Lock()
	e.ownPresenceConn = conn
	if !resumed {
		// The transport already sent the configured baseline presence on a
		// fresh session before exposing the connection to the engine.
		e.ownPresenceLast = e.cfg.Presence
		e.ownPresenceHasLast = true
	}
	e.ownPresenceMu.Unlock()
	select {
	case e.ownPresenceWake <- struct{}{}:
	default:
	}
}

func (e *Engine) endOwnPresenceSession(conn Connection) {
	e.ownPresenceMu.Lock()
	if e.ownPresenceConn == conn {
		e.ownPresenceConn = nil
	}
	e.ownPresenceMu.Unlock()
}

func (e *Engine) ownPresenceLoop(ctx context.Context, conn Connection) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-e.ownPresenceWake:
		}
		for {
			e.ownPresenceMu.Lock()
			if e.ownPresenceConn != conn {
				e.ownPresenceMu.Unlock()
				return
			}
			desired := e.ownPresenceDesired
			if e.ownPresenceHasLast && e.ownPresenceLast == desired {
				e.ownPresenceMu.Unlock()
				break
			}
			e.ownPresenceMu.Unlock()

			if err := conn.Send(ctx, xmppwire.BuildPresenceOptions(desired)); err != nil {
				e.log.Debug().Err(err).Msg("Failed to send updated XMPP presence")
				return
			}
			e.ownPresenceMu.Lock()
			if e.ownPresenceConn == conn {
				e.ownPresenceLast = desired
				e.ownPresenceHasLast = true
			}
			unchanged := e.ownPresenceDesired == desired
			e.ownPresenceMu.Unlock()
			if unchanged {
				break
			}
		}
	}
}
