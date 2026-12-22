package engine

import (
	"context"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/contacts"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/presence"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/presence/nick"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/xmpp/wire"
)

func (e *Engine) resetPresence(ctx context.Context) {
	e.presenceMu.Lock()
	entries := e.presence.Snapshot()
	e.presence.Reset()
	e.presenceMu.Unlock()
	for _, entry := range entries {
		jid, err := identity.ParseJID(entry.Bare)
		if err != nil {
			continue
		}
		e.notifyRosterPresence(ctx, jid.Bare(), presence.Summary{})
	}
}

// Presence returns the aggregated roster availability seen on the current
// connection. Without a live connection, or before presence is observed, the
// result has Known=false.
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

func (e *Engine) notifyRosterPresence(ctx context.Context, jid identity.JID, summary presence.Summary) {
	if e == nil || e.sink == nil || jid.IsZero() {
		return
	}
	sink, ok := e.sink.(RosterPresenceSink)
	if !ok {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := sink.HandleRosterPresence(ctx, jid.Bare(), summary); err != nil {
		e.log.Debug().Err(err).Str("jid", jid.String()).Msg("Failed to forward roster presence update")
	}
}

func (e *Engine) handleRosterPresence(ctx context.Context, stanza *xmppwire.Element) {
	info, err := xmppwire.DecodePresence(stanza)
	if err != nil {
		e.log.Debug().Err(err).Msg("Ignoring invalid roster presence")
		return
	}
	switch info.Type {
	case "", "unavailable":
	default:
		// Subscription stanzas are handled separately. Probes and error
		// stanzas must not mutate cached availability.
		return
	}
	bare := info.From.Bare()
	if bare.EqualBare(e.cfg.Account) {
		if info.Type == "" {
			if update, updateErr := xmppwire.DecodePresenceVCardUpdate(stanza); updateErr == nil && update.Supported && update.HasPhoto {
				expected, known := e.ownAvatarExpectedHash()
				if !known || update.PhotoHash != expected {
					e.requestOwnAvatarRefresh()
				}
			}
		}
		return
	}
	blocked, err := e.IsBlocked(ctx, bare)
	if err != nil {
		e.log.Debug().Err(err).Str("jid", bare.String()).Msg("Failed to check block list for presence")
		return
	}
	if blocked {
		emptyNick, emptyStatus := "", ""
		e.updateAdvertisedProfile(ctx, bare, &emptyNick, &emptyStatus)
		e.forgetPresence(ctx, bare)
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
	available := info.Type == ""
	advertised := ""
	if available {
		advertised = contacts.NormalizeDisplayName(nick.DecodePresence(stanza))
		if update, updateErr := xmppwire.DecodePresenceVCardUpdate(stanza); updateErr == nil {
			e.observeContactAvatarPresence(ctx, bare, update)
		}
	}
	e.presenceMu.Lock()
	before := e.presence.Summary(bare.String())
	e.presence.Update(bare.String(), info.From.Resource, available, info.Show, info.Status, advertised, info.Priority)
	after := e.presence.Summary(bare.String())
	observedNick, observedStatus := "", ""
	if after.Online {
		observedNick = e.presence.AdvertisedNickname(bare.String())
		observedStatus = after.Status
	}
	e.presenceMu.Unlock()
	if before != after {
		e.notifyRosterPresence(ctx, bare, after)
	}
	if after.Online {
		e.observePresenceProfile(ctx, bare, observedNick, observedStatus)
		e.profileMu.Lock()
		_, seen := e.profileSeen[bare.String()]
		if !seen && len(e.profileSeen) < maxQueuedProfileFetches {
			e.profileSeen[bare.String()] = struct{}{}
		}
		e.profileMu.Unlock()
		if !seen {
			e.queueContactProfileFetch(bare, false)
		}
	}
}

func (e *Engine) forgetPresence(ctx context.Context, jid identity.JID) {
	if jid.IsZero() {
		return
	}
	bare := jid.Bare()
	e.presenceMu.Lock()
	before := e.presence.Summary(bare.String())
	e.presence.Forget(bare.String())
	e.presenceMu.Unlock()
	if before.Known {
		e.notifyRosterPresence(ctx, bare, presence.Summary{})
	}
}
