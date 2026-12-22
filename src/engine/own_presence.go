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
		// fresh session before exposing the connection to the engine. It
		// includes the empty XEP-0153 update element, so the last advertised
		// avatar state is "not ready" until the avatar worker reconciles it.
		e.ownPresenceLast = e.cfg.Presence
		e.ownPresenceLastAvatar = false
		e.ownPresenceLastAvaHash = ""
		e.ownPresenceLastNick = ""
		e.ownPresenceHasLast = true
	}
	e.ownPresenceMu.Unlock()
	select {
	case e.ownPresenceWake <- struct{}{}:
	default:
	}
}

// setOwnAvatarPresence records the XMPP account's current avatar hash for
// XEP-0153 presence broadcasts. known=false emits the empty update element
// ("not ready"); known=true with an empty hash advertises photo removal.
func (e *Engine) setOwnAvatarPresence(known bool, hash string) {
	if e == nil {
		return
	}
	e.ownPresenceMu.Lock()
	changed := e.ownAvatarPresenceKnown != known || e.ownAvatarPresenceHash != hash
	e.ownAvatarPresenceKnown = known
	e.ownAvatarPresenceHash = hash
	e.ownPresenceMu.Unlock()
	if changed {
		signalChannel(e.ownPresenceWake)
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
			desired, nickname := e.effectiveOwnPresence(e.ownPresenceDesired)
			avatarKnown := e.ownAvatarPresenceKnown
			avatarHash := e.ownAvatarPresenceHash
			if e.ownPresenceHasLast && e.ownPresenceLast == desired &&
				e.ownPresenceLastAvatar == avatarKnown && e.ownPresenceLastAvaHash == avatarHash &&
				e.ownPresenceLastNick == nickname {
				e.ownPresenceMu.Unlock()
				break
			}
			e.ownPresenceMu.Unlock()

			var stanza *xmppwire.Element
			if avatarKnown {
				stanza = xmppwire.BuildPresenceOptionsWithAvatar(desired, avatarHash)
			} else {
				stanza = xmppwire.BuildPresenceOptions(desired)
			}
			xmppwire.AddUserNickPresence(stanza, nickname)
			if err := conn.Send(ctx, stanza); err != nil {
				e.log.Debug().Err(err).Msg("Failed to send updated XMPP presence")
				return
			}
			e.ownPresenceMu.Lock()
			if e.ownPresenceConn == conn {
				e.ownPresenceLast = desired
				e.ownPresenceLastAvatar = avatarKnown
				e.ownPresenceLastAvaHash = avatarHash
				e.ownPresenceLastNick = nickname
				e.ownPresenceHasLast = true
			}
			currentDesired, currentNick := e.effectiveOwnPresence(e.ownPresenceDesired)
			unchanged := currentDesired == desired && currentNick == nickname &&
				e.ownAvatarPresenceKnown == avatarKnown && e.ownAvatarPresenceHash == avatarHash
			e.ownPresenceMu.Unlock()
			if unchanged {
				break
			}
		}
	}
}
