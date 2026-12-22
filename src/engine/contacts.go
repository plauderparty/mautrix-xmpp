package engine

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/contacts"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/contacts/roster"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/xmpp/wire"
)

func (e *Engine) contactStore() contacts.Store {
	store, _ := e.store.(contacts.Store)
	return store
}

// AcceptContact grants local consent for a direct peer and queues approval of
// an incoming subscription and an outgoing subscription request. It only
// persists intent; network I/O happens on the account worker.
func (e *Engine) AcceptContact(ctx context.Context, jid identity.JID) error {
	store := e.contactStore()
	if store == nil {
		return nil
	}
	_, err := store.MutateContact(ctx, e.cfg.Account, jid.Bare(), func(rec *contacts.Record) {
		if !rec.Exists {
			rec.Accepted = false
		}
		rec.Accept()
	})
	if err != nil {
		return fmt.Errorf("accept XMPP contact: %w", err)
	}
	e.queueContactAvatarFetch(jid.Bare(), "", false, avatarSourceInitial)
	e.signalContacts()
	return nil
}

// RemoveContact withdraws consent, resets message-request state at the caller,
// and durably queues revocation of both subscription directions and the roster
// item. It is safe to call while offline.
func (e *Engine) RemoveContact(ctx context.Context, jid identity.JID) error {
	store := e.contactStore()
	if store == nil {
		return nil
	}
	changed := false
	result, err := store.MutateContact(ctx, e.cfg.Account, jid.Bare(), func(rec *contacts.Record) {
		beforeRoster, beforeNick, beforeStatus := rec.RosterName, rec.AdvertisedNick, rec.AdvertisedStatus
		rec.Remove()
		changed = rec.RosterName != beforeRoster || rec.AdvertisedNick != beforeNick || rec.AdvertisedStatus != beforeStatus
	})
	if err != nil {
		return fmt.Errorf("remove XMPP contact: %w", err)
	}
	if changed && result != nil {
		e.notifyContactProfile(ctx, result.JID, result.RosterName, result.AdvertisedNick, result.AdvertisedStatus)
	}
	e.forgetPresence(ctx, jid)
	e.forgetCachedUserAvatar(jid)
	e.signalContacts()
	return nil
}

// ContactNameHints returns the roster name and last advertised XEP-0172
// nickname for a contact. Both are empty when the contact is unknown or has
// not provided that hint. They are display text, never contact identity.
func (e *Engine) ContactNameHints(ctx context.Context, jid identity.JID) (rosterName, advertisedNick string, err error) {
	rosterName, advertisedNick, _, err = e.ContactProfileHints(ctx, jid)
	return
}

// ContactProfileHints returns the roster name and last advertised nickname and
// status for a contact. They are display hints, never contact identity.
func (e *Engine) ContactProfileHints(ctx context.Context, jid identity.JID) (rosterName, advertisedNick, advertisedStatus string, err error) {
	store := e.contactStore()
	if store == nil {
		return "", "", "", nil
	}
	rec, err := store.GetContact(ctx, e.cfg.Account, jid.Bare())
	if err != nil {
		return "", "", "", fmt.Errorf("read XMPP contact profile: %w", err)
	}
	if rec == nil {
		return "", "", "", nil
	}
	return rec.RosterName, rec.AdvertisedNick, rec.AdvertisedStatus, nil
}

func (e *Engine) updateAdvertisedNick(ctx context.Context, jid identity.JID, advertisedNick string) {
	e.updateAdvertisedProfile(ctx, jid, &advertisedNick, nil)
}

// updateAdvertisedProfile persists whichever profile hints have a new
// authoritative observation. A nil field keeps its previous value; a non-nil
// empty value clears the hint. Live presence values are authoritative while
// the contact is online, and vCard/PEP fetches only supply missing fields.
func (e *Engine) updateAdvertisedProfile(ctx context.Context, jid identity.JID, advertisedNick, advertisedStatus *string) {
	store := e.contactStore()
	if store == nil {
		return
	}
	current, err := store.GetContact(ctx, e.cfg.Account, jid.Bare())
	if err != nil {
		e.log.Debug().Err(err).Str("jid", jid.String()).Msg("Failed to read XMPP contact for advertised profile")
		return
	}
	if current == nil || (!current.Accepted && !current.SubscribedTo) {
		return
	}
	changed := false
	result, err := store.MutateContact(ctx, e.cfg.Account, jid.Bare(), func(rec *contacts.Record) {
		if !rec.Exists || (!rec.Accepted && !rec.SubscribedTo) {
			return
		}
		beforeNick, beforeStatus := rec.AdvertisedNick, rec.AdvertisedStatus
		if advertisedNick != nil {
			rec.SetAdvertisedNick(*advertisedNick)
		}
		if advertisedStatus != nil {
			rec.SetAdvertisedStatus(*advertisedStatus)
		}
		changed = rec.AdvertisedNick != beforeNick || rec.AdvertisedStatus != beforeStatus
	})
	if err != nil {
		e.log.Debug().Err(err).Str("jid", jid.String()).Msg("Failed to store XMPP advertised profile")
		return
	}
	if changed && result != nil {
		e.notifyContactProfile(ctx, result.JID, result.RosterName, result.AdvertisedNick, result.AdvertisedStatus)
	}
}

func (e *Engine) notifyContactProfile(ctx context.Context, jid identity.JID, rosterName, advertisedNick, advertisedStatus string) {
	if e == nil || e.sink == nil || jid.IsZero() {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if sink, ok := e.sink.(ContactProfileSink); ok {
		if err := sink.HandleContactProfile(ctx, jid.Bare(), rosterName, advertisedNick, advertisedStatus); err != nil {
			e.log.Debug().Err(err).Str("jid", jid.String()).Msg("Failed to forward XMPP contact profile update")
		}
		return
	}
	e.notifyContactName(ctx, jid, rosterName, advertisedNick)
}

func (e *Engine) notifyContactName(ctx context.Context, jid identity.JID, rosterName, advertisedNick string) {
	if e == nil || e.sink == nil || jid.IsZero() {
		return
	}
	sink, ok := e.sink.(ContactNameSink)
	if !ok {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := sink.HandleContactName(ctx, jid.Bare(), rosterName, advertisedNick); err != nil {
		e.log.Debug().Err(err).Str("jid", jid.String()).Msg("Failed to forward XMPP contact name update")
	}
}

// ContactAccepted reports whether the peer may send without becoming a new
// message request.
func (e *Engine) ContactAccepted(ctx context.Context, jid identity.JID) (bool, error) {
	store := e.contactStore()
	if store == nil {
		return false, nil
	}
	rec, err := store.GetContact(ctx, e.cfg.Account, jid.Bare())
	if err != nil {
		return false, fmt.Errorf("read XMPP contact: %w", err)
	}
	return rec != nil && rec.Accepted, nil
}

func (e *Engine) signalContacts() {
	select {
	case e.contactWake <- struct{}{}:
	default:
	}
}

func (e *Engine) contactLoop(ctx context.Context, conn Connection) {
	if e.contactStore() == nil {
		return
	}
	// Roster synchronization is best effort. Pending local operations are still
	// applied if the roster query fails, and the periodic pass retries the query.
	syncedNames := make(map[string]struct{})
	if err := e.fetchRoster(ctx, syncedNames); err != nil && ctx.Err() == nil {
		e.log.Warn().Err(err).Msg("Failed to fetch XMPP roster")
	}
	e.applyContacts(ctx, conn)
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-e.contactWake:
		case <-ticker.C:
			_ = e.fetchRoster(ctx, syncedNames)
		}
		e.applyContacts(ctx, conn)
	}
}

func (e *Engine) fetchRoster(ctx context.Context, syncedNames map[string]struct{}) error {
	queryCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	resp, err := e.RequestIQ(queryCtx, roster.BuildRosterGet(randomID("roster-get")))
	if err != nil {
		return err
	}
	items, err := roster.DecodeRoster(resp)
	if err != nil {
		return err
	}
	store := e.contactStore()
	for _, item := range items {
		if item.Subscription == "remove" {
			continue
		}
		changed := false
		result, err := store.MutateContact(ctx, e.cfg.Account, item.JID, func(rec *contacts.Record) {
			if !rec.Exists {
				*rec = contacts.NewFromRoster(item.JID)
			}
			beforeRoster, beforeStatus := rec.RosterName, rec.AdvertisedStatus
			rec.AppliedRosterItem(item.Subscription, item.Ask, true)
			rec.SetRosterName(item.Name)
			changed = rec.RosterName != beforeRoster || rec.AdvertisedStatus != beforeStatus
		})
		if err != nil {
			return fmt.Errorf("merge roster item: %w", err)
		}
		if result == nil {
			continue
		}
		reconcileFallback := result.RosterName == "" && result.AdvertisedNick == "" && result.AdvertisedStatus == "" &&
			result.JID.Domain == e.cfg.Account.Domain
		if reconcileFallback && syncedNames != nil {
			key := result.JID.String()
			if _, ok := syncedNames[key]; ok {
				reconcileFallback = false
			} else {
				syncedNames[key] = struct{}{}
			}
		}
		if changed || reconcileFallback {
			// Same-server contacts without a name fall back to their local
			// part. Notifying once per session repairs rooms created before
			// display-name handling existed; the connector skips unchanged
			// portals.
			e.notifyContactProfile(ctx, result.JID, result.RosterName, result.AdvertisedNick, result.AdvertisedStatus)
		}
	}
	return nil
}

func (e *Engine) applyContacts(ctx context.Context, conn Connection) {
	store := e.contactStore()
	if store == nil {
		return
	}
	list, err := store.ListContacts(ctx, e.cfg.Account)
	if err != nil {
		e.log.Warn().Err(err).Msg("Failed to list XMPP contacts for synchronization")
		return
	}
	for _, listed := range list {
		if ctx.Err() != nil {
			return
		}
		if !listed.NeedsRevoke && !listed.NeedsAccept && !listed.NeedsSubscribe {
			continue
		}
		// Re-read before each network operation so an acceptance or removal
		// that raced the snapshot is not overwritten when the operation clears.
		rec, err := store.GetContact(ctx, e.cfg.Account, listed.JID)
		if err != nil || rec == nil {
			if err != nil {
				e.log.Warn().Err(err).Str("jid", listed.JID.String()).Msg("Failed to reload XMPP contact")
			}
			continue
		}
		if rec.NeedsRevoke {
			if err := e.revokeContact(ctx, conn, rec.JID); err != nil {
				e.log.Warn().Err(err).Str("jid", rec.JID.String()).Msg("Failed to revoke XMPP contact; will retry")
				continue
			}
			_, _ = store.MutateContact(ctx, e.cfg.Account, rec.JID, func(cur *contacts.Record) {
				cur.Revoked()
			})
		}
		rec, err = store.GetContact(ctx, e.cfg.Account, rec.JID)
		if err != nil || rec == nil {
			continue
		}
		if rec.NeedsAccept && rec.Accepted {
			if err := conn.Send(ctx, roster.BuildPresenceSubscription(rec.JID, "subscribed", randomID("subscribed-"))); err != nil {
				e.log.Warn().Err(err).Str("jid", rec.JID.String()).Msg("Failed to approve XMPP subscription; will retry")
				continue
			}
			_, _ = store.MutateContact(ctx, e.cfg.Account, rec.JID, func(cur *contacts.Record) {
				if cur.Accepted && cur.NeedsAccept {
					cur.NeedsAccept = false
					cur.SubscribedFrom = true
				}
			})
		}
		rec, err = store.GetContact(ctx, e.cfg.Account, rec.JID)
		if err != nil || rec == nil {
			continue
		}
		if rec.NeedsSubscribe && rec.Accepted {
			if err := e.ensureRosterItem(ctx, rec.JID); err != nil {
				e.log.Warn().Err(err).Str("jid", rec.JID.String()).Msg("Failed to add XMPP roster item; will retry")
				continue
			}
			if err := conn.Send(ctx, roster.BuildPresenceSubscription(rec.JID, "subscribe", randomID("subscribe-"))); err != nil {
				e.log.Warn().Err(err).Str("jid", rec.JID.String()).Msg("Failed to request XMPP subscription; will retry")
				continue
			}
			_, _ = store.MutateContact(ctx, e.cfg.Account, rec.JID, func(cur *contacts.Record) {
				if cur.Accepted && cur.NeedsSubscribe {
					cur.NeedsSubscribe = false
					cur.SubscribePending = true
				}
			})
		}
	}
}

func (e *Engine) revokeContact(ctx context.Context, conn Connection, jid identity.JID) error {
	if err := conn.Send(ctx, roster.BuildPresenceSubscription(jid, "unsubscribe", randomID("unsubscribe-"))); err != nil {
		return err
	}
	if err := conn.Send(ctx, roster.BuildPresenceSubscription(jid, "unsubscribed", randomID("unsubscribed-"))); err != nil {
		return err
	}
	_, err := e.RequestIQ(ctx, roster.BuildRosterRemove(randomID("roster-remove"), jid))
	if err != nil {
		var iqErr *IQError
		if errors.As(err, &iqErr) && (iqErr.Condition == "item-not-found" || iqErr.Condition == "feature-not-implemented") {
			return nil
		}
		return err
	}
	return nil
}

func (e *Engine) ensureRosterItem(ctx context.Context, jid identity.JID) error {
	_, err := e.RequestIQ(ctx, roster.BuildRosterSet(randomID("roster-set"), jid))
	if err != nil {
		return err
	}
	return nil
}

func (e *Engine) handleRosterPush(ctx context.Context, conn Connection, stanza *xmppwire.Element) bool {
	if stanza.Attr("type") != "set" || stanza.Child(roster.NSRoster, "query") == nil {
		return false
	}
	if !e.validRosterSender(stanza.Attr("from")) {
		e.log.Warn().Str("from", stanza.Attr("from")).Msg("Rejecting XMPP roster push from an unexpected sender")
		if stanza.Attr("id") != "" {
			if err := conn.Send(ctx, xmppwire.BuildIQError(stanza, "cancel", "service-unavailable")); err != nil {
				e.log.Debug().Err(err).Msg("Failed to answer unauthorized roster push")
			}
		}
		return true
	}
	items, err := roster.DecodeRoster(stanza)
	if err == nil && len(items) != 1 {
		err = errors.New("roster push must contain exactly one item")
	}
	if err != nil {
		e.log.Warn().Err(err).Msg("Rejecting malformed XMPP roster push")
		if err := conn.Send(ctx, xmppwire.BuildIQError(stanza, "modify", "bad-request")); err != nil {
			e.log.Debug().Err(err).Msg("Failed to answer malformed roster push")
		}
		return true
	}
	store := e.contactStore()
	if store != nil {
		for _, item := range items {
			existed := false
			wasAccepted := false
			if current, getErr := store.GetContact(ctx, e.cfg.Account, item.JID); getErr == nil && current != nil {
				existed, wasAccepted = current.Exists, current.Accepted
			}
			if item.Subscription == "remove" && !existed {
				continue
			}
			nameChanged := false
			result, err := store.MutateContact(ctx, e.cfg.Account, item.JID, func(rec *contacts.Record) {
				if !rec.Exists && item.Subscription != "remove" {
					*rec = contacts.NewFromRoster(item.JID)
				}
				beforeRoster, beforeNick, beforeStatus := rec.RosterName, rec.AdvertisedNick, rec.AdvertisedStatus
				rec.AppliedRosterItem(item.Subscription, item.Ask, item.Subscription != "remove")
				if item.Subscription != "remove" {
					rec.SetRosterName(item.Name)
				}
				nameChanged = rec.RosterName != beforeRoster || rec.AdvertisedNick != beforeNick || rec.AdvertisedStatus != beforeStatus
			})
			if err != nil {
				e.log.Warn().Err(err).Str("jid", item.JID.String()).Msg("Failed to apply XMPP roster push")
				continue
			}
			if nameChanged && result != nil {
				e.notifyContactProfile(ctx, result.JID, result.RosterName, result.AdvertisedNick, result.AdvertisedStatus)
			}
			if item.Subscription == "remove" || (item.Subscription != "to" && item.Subscription != "both") {
				e.forgetPresence(ctx, item.JID)
			}
			if existed && wasAccepted && item.Subscription == "remove" {
				if sink, ok := e.sink.(ContactSink); ok {
					if err := sink.HandleContactRemoved(ctx, item.JID); err != nil {
						e.log.Warn().Err(err).Str("jid", item.JID.String()).Msg("Failed to update Matrix after external contact removal")
					}
				}
			}
		}
	}
	if id := stanza.Attr("id"); id != "" {
		if err := conn.Send(ctx, xmppwire.BuildIQResult(stanza)); err != nil {
			e.log.Debug().Err(err).Msg("Failed to acknowledge XMPP roster push")
		}
	}
	return true
}

func (e *Engine) validRosterSender(from string) bool {
	if from == "" {
		return true
	}
	parsed, err := identity.ParseJID(from)
	if err != nil || !parsed.IsBare() || parsed.Local == "" {
		return false
	}
	return parsed.EqualBare(e.cfg.Account.Bare())
}

func (e *Engine) handleSubscriptionPresence(ctx context.Context, stanza *xmppwire.Element) bool {
	jid, kind, ok := roster.DecodeSubscriptionPresence(stanza)
	if !ok || jid.EqualBare(e.cfg.Account) {
		return false
	}
	if blocked, err := e.IsBlocked(ctx, jid); err != nil {
		e.log.Warn().Err(err).Str("jid", jid.String()).Msg("Failed to check XMPP block list for subscription presence")
		return true
	} else if blocked {
		e.log.Debug().Str("jid", jid.String()).Msg("Ignoring subscription presence from blocked XMPP user")
		return true
	}
	store := e.contactStore()
	if store == nil {
		return true
	}
	notifyRequest := false
	_, err := store.MutateContact(ctx, e.cfg.Account, jid, func(rec *contacts.Record) {
		if kind == "subscribe" && !rec.Accepted && !rec.PendingIn {
			notifyRequest = true
		}
		rec.AppliedSubscription(kind)
	})
	if err != nil {
		e.log.Warn().Err(err).Str("jid", jid.String()).Msg("Failed to persist XMPP subscription presence")
		return true
	}
	if kind == "unsubscribed" {
		e.forgetPresence(ctx, jid)
	}
	if notifyRequest {
		if sink, ok := e.sink.(ContactRequestSink); ok {
			if err := sink.HandleContactSubscriptionRequest(ctx, e.cfg.Account, jid); err != nil {
				e.log.Warn().Err(err).Str("jid", jid.String()).Msg("Failed to notify Matrix user about XMPP subscription request")
			}
		}
	}
	if kind == "subscribe" {
		if accepted, _ := e.ContactAccepted(ctx, jid); accepted {
			e.signalContacts()
		}
	}
	return true
}
