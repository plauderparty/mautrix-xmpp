package engine

import (
	"context"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/presence"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/xmpp/wire"
)

func (e *Engine) resetPresence() {
	e.presenceMu.Lock()
	e.presence.Reset()
	e.presenceMu.Unlock()
}

// Presence returns the aggregated roster availability seen on the current
// connection. Without a live connection every contact is offline.
func (e *Engine) Presence(jid identity.JID) presence.Summary {
	if jid.IsZero() || jid.Local == "" {
		return presence.Summary{}
	}
	if e.connection() == nil {
		return presence.Summary{}
	}
	e.presenceMu.Lock()
	defer e.presenceMu.Unlock()
	return e.presence.Summary(jid.Bare().String())
}

func (e *Engine) handleRosterPresence(ctx context.Context, stanza *xmppwire.Element) {
	info, err := xmppwire.DecodePresence(stanza)
	if err != nil {
		e.log.Debug().Err(err).Msg("Ignoring invalid roster presence")
		return
	}
	switch info.Type {
	case "", "available", "unavailable", "error":
	default:
		// Subscription stanzas are handled separately. Probes must not mutate
		// cached availability.
		return
	}
	bare := info.From.Bare()
	if bare.EqualBare(e.cfg.Account) {
		return
	}
	blocked, err := e.IsBlocked(ctx, bare)
	if err != nil {
		e.log.Debug().Err(err).Str("jid", bare.String()).Msg("Failed to check block list for presence")
		return
	}
	if blocked {
		e.presenceMu.Lock()
		e.presence.Update(bare.String(), info.From.Resource, false, "", "", 0)
		e.presenceMu.Unlock()
		return
	}
	if store := e.contactStore(); store != nil {
		rec, err := store.GetContact(ctx, e.cfg.Account, bare)
		if err != nil {
			e.log.Debug().Err(err).Str("jid", bare.String()).Msg("Failed to load contact for presence")
			return
		}
		if rec == nil || (!rec.Accepted && !rec.SubscribedTo) {
			return
		}
	}
	available := info.Type == "" || info.Type == "available"
	e.presenceMu.Lock()
	e.presence.Update(bare.String(), info.From.Resource, available, info.Show, info.Status, info.Priority)
	e.presenceMu.Unlock()
}

func (e *Engine) clearPresence(jid identity.JID) {
	e.presenceMu.Lock()
	e.presence.Update(jid.Bare().String(), "", false, "", "", 0)
	e.presenceMu.Unlock()
}
