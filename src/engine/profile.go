package engine

import (
	"context"
	"errors"
	"time"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/contacts"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/presence"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/xmpp/wire"
)

const (
	maxQueuedProfileFetches = 1024
	profileRequestTimeout   = 20 * time.Second
	ownProfileTimeout       = 30 * time.Second
)

type ownProfileState struct {
	Nickname      string
	NicknameKnown bool
	Status        string
	StatusKnown   bool
}

type profileFetchRequest struct {
	jid identity.JID
	pep bool
}

func normalizeProfileText(value string) string {
	return contacts.NormalizeDisplayName(value)
}

// SetOwnProfile records Matrix-authoritative nickname and/or description text
// for this XMPP account. Nil fields leave that part unchanged. The latest value
// is coalesced and reapplied after reconnects; failures never block messaging.
func (e *Engine) SetOwnProfile(_ context.Context, nickname, status *string) error {
	if e == nil {
		return errors.New("engine is unavailable")
	}
	if nickname == nil && status == nil {
		return nil
	}
	e.ownProfileMu.Lock()
	if nickname != nil {
		e.ownProfileDesired.Nickname = normalizeProfileText(*nickname)
		e.ownProfileDesired.NicknameKnown = true
	}
	if status != nil {
		e.ownProfileDesired.Status = normalizeProfileText(*status)
		e.ownProfileDesired.StatusKnown = true
	}
	e.ownProfileDesiredGen++
	e.ownProfileMu.Unlock()
	signalChannel(e.ownProfileWake)
	// Status and nickname are also advertised in the next presence stanza.
	// Signal it immediately instead of waiting for the vCard round trip.
	signalChannel(e.ownPresenceWake)
	return nil
}

func (e *Engine) ownProfileSnapshot() (ownProfileState, uint64) {
	e.ownProfileMu.Lock()
	defer e.ownProfileMu.Unlock()
	return e.ownProfileDesired, e.ownProfileDesiredGen
}

func (e *Engine) resetProfileSession() {
	e.profileMu.Lock()
	clear(e.profileSeen)
	e.profileMu.Unlock()
}

func (e *Engine) queueContactProfileFetch(jid identity.JID, pep bool) {
	if e == nil || jid.IsZero() || jid.Local == "" {
		return
	}
	jid = jid.Bare()
	key := jid.String()
	e.profileMu.Lock()
	if req, ok := e.profileQueue[key]; ok {
		req.pep = req.pep || pep
		e.profileQueue[key] = req
	} else if len(e.profileQueue) < maxQueuedProfileFetches {
		e.profileQueue[key] = profileFetchRequest{jid: jid, pep: pep}
	}
	e.profileMu.Unlock()
	signalChannel(e.profileWake)
}

func (e *Engine) popProfileRequest() (profileFetchRequest, bool) {
	e.profileMu.Lock()
	defer e.profileMu.Unlock()
	for key, req := range e.profileQueue {
		delete(e.profileQueue, key)
		return req, true
	}
	return profileFetchRequest{}, false
}

func (e *Engine) contactProfileAllowed(ctx context.Context, jid identity.JID) bool {
	if e == nil || jid.IsZero() || jid.EqualBare(e.cfg.Account) {
		return false
	}
	blocked, err := e.IsBlocked(ctx, jid.Bare())
	if err != nil || blocked {
		return false
	}
	if store := e.contactStore(); store != nil {
		rec, err := store.GetContact(ctx, e.cfg.Account, jid.Bare())
		if err != nil || rec == nil || (!rec.Accepted && !rec.SubscribedTo) {
			return false
		}
	}
	return true
}

func (e *Engine) contactProfileLoop(ctx context.Context, conn Connection) {
	for {
		if ctx.Err() != nil {
			return
		}
		req, ok := e.popProfileRequest()
		if !ok {
			select {
			case <-ctx.Done():
				return
			case <-e.profileWake:
			}
			continue
		}
		if e.connection() != conn {
			return
		}
		if !e.contactProfileAllowed(ctx, req.jid) {
			continue
		}
		runCtx, cancel := context.WithTimeout(ctx, profileRequestTimeout)
		if req.pep {
			e.fetchContactPEPNick(runCtx, req.jid)
		} else {
			e.fetchContactVCardProfile(runCtx, req.jid)
		}
		cancel()
	}
}

func (e *Engine) fetchContactVCardProfile(ctx context.Context, jid identity.JID) {
	before := e.presenceSnapshot(jid)
	resp, err := e.requestVCard(ctx, jid)
	if err != nil || resp == nil {
		return
	}
	profile, err := xmppwire.DecodeVCardProfile(resp)
	if err != nil {
		return
	}
	after := e.presenceSnapshot(jid)
	if before != after {
		// Live presence changed while the vCard request was in flight. Presence
		// is newer and authoritative; never let the older snapshot overwrite
		// the just-observed nickname or status.
		return
	}
	var nickname, status *string
	if profile.HasNickname {
		if value := normalizeProfileText(profile.Nickname); value != "" && (!after.summary.Online || after.nickname == "") {
			nickname = &value
		}
	}
	if profile.HasStatus {
		if value := normalizeProfileText(profile.Status); value != "" && after.summary.Status == "" {
			status = &value
		}
	}
	if nickname != nil || status != nil {
		e.updateAdvertisedProfile(ctx, jid, nickname, status)
	}
}

type presenceProfileSnapshot struct {
	summary  presence.Summary
	nickname string
}

func (e *Engine) presenceSnapshot(jid identity.JID) presenceProfileSnapshot {
	if e == nil || jid.IsZero() {
		return presenceProfileSnapshot{}
	}
	bare := jid.Bare().String()
	e.presenceMu.Lock()
	defer e.presenceMu.Unlock()
	return presenceProfileSnapshot{
		summary: e.presence.Summary(bare), nickname: e.presence.AdvertisedNickname(bare),
	}
}

func (e *Engine) fetchContactPEPNick(ctx context.Context, jid identity.JID) {
	resp, err := e.RequestIQFrom(ctx,
		xmppwire.BuildPubSubFetch(jid.String(), xmppwire.NSNick, nil, randomID("profile-nick-fetch-")),
		jid.String())
	if err != nil {
		// A missing PEP node is common on servers without persistent nickname
		// storage. It is not evidence that a presence-provided nickname was
		// removed; explicit retractions are handled by the event path.
		return
	}
	nickname, found, err := xmppwire.DecodeUserNickItem(resp)
	if err != nil {
		return
	}
	value := ""
	if found {
		value = normalizeProfileText(nickname)
	}
	e.updateAdvertisedProfile(ctx, jid, &value, nil)
}

func (e *Engine) handleUserNickPEPEvent(ctx context.Context, evt *xmppwire.UserNickPEPEvent) {
	if e == nil || evt == nil || evt.From.IsZero() || evt.From.EqualBare(e.cfg.Account) {
		return
	}
	if !e.contactProfileAllowed(ctx, evt.From) {
		return
	}
	if evt.Retracted {
		value := ""
		e.updateAdvertisedProfile(ctx, evt.From.Bare(), &value, nil)
		return
	}
	if evt.HasNick {
		value := normalizeProfileText(evt.Nickname)
		e.updateAdvertisedProfile(ctx, evt.From.Bare(), &value, nil)
		return
	}
	e.queueContactProfileFetch(evt.From.Bare(), true)
}

func (e *Engine) observePresenceProfile(ctx context.Context, jid identity.JID, nickname, status string) {
	var nick *string
	if value := normalizeProfileText(nickname); value != "" {
		nick = &value
	}
	stat := normalizeProfileText(status)
	// Presence often omits XEP-0172 on status-only updates even though the
	// account still has a nickname in its profile. Absence is not removal;
	// explicit nick retractions or vCard/profile changes clear the hint.
	e.updateAdvertisedProfile(ctx, jid.Bare(), nick, &stat)
}

func (e *Engine) ownProfileLoop(ctx context.Context, conn Connection) {
	var seen uint64
	first := true
	var backoff time.Duration
	for {
		if ctx.Err() != nil {
			return
		}
		desired, gen := e.ownProfileSnapshot()
		apply := first || gen != seen
		if !apply {
			select {
			case <-ctx.Done():
				return
			case <-e.ownProfileWake:
				continue
			}
		}
		if !desired.NicknameKnown && !desired.StatusKnown {
			seen, first = gen, false
			continue
		}
		if err := e.applyOwnProfile(ctx, conn, desired); err != nil {
			e.log.Debug().Err(err).Msg("Failed to apply XMPP account profile")
			backoff = nextProfileRetry(backoff)
			if !waitProfileWake(ctx, e.ownProfileWake, backoff) {
				return
			}
			continue
		}
		seen, first, backoff = gen, false, 0
	}
}

func isVCardUnsupported(err error) bool {
	return isIQCondition(err, "feature-not-implemented", "service-unavailable", "forbidden", "not-allowed", "not-acceptable")
}

func (e *Engine) applyOwnProfile(ctx context.Context, _ Connection, desired ownProfileState) error {
	runCtx, cancel := context.WithTimeout(ctx, ownProfileTimeout)
	defer cancel()
	own := e.cfg.Account.Bare()

	// Serialize the complete vCard read/merge/write with the avatar worker so
	// the two independent profile updates cannot lose each other's fields.
	e.ownVCardMu.Lock()
	existing, err := e.requestVCard(runCtx, own)
	vcardUnsupported := err != nil && isVCardUnsupported(err)
	if err != nil && !vcardUnsupported {
		e.ownVCardMu.Unlock()
		return err
	}
	needVCard := false
	if !vcardUnsupported && existing == nil {
		needVCard = (desired.NicknameKnown && desired.Nickname != "") || (desired.StatusKnown && desired.Status != "")
	}
	if !vcardUnsupported && existing != nil {
		current, decodeErr := xmppwire.DecodeVCardProfile(existing)
		if decodeErr == nil {
			if desired.NicknameKnown && normalizeProfileText(current.Nickname) != desired.Nickname {
				needVCard = true
			}
			if desired.StatusKnown && normalizeProfileText(current.Status) != desired.Status {
				needVCard = true
			}
		} else {
			needVCard = true
		}
	}
	if needVCard && !vcardUnsupported {
		if _, err := e.RequestIQFrom(runCtx,
			xmppwire.BuildVCardProfileSetPreserving(own.String(), randomID("profile-own-vcard-"),
				existing, desired.Nickname, desired.Status, desired.NicknameKnown, desired.StatusKnown),
			own.String()); err != nil && !isVCardUnsupported(err) {
			e.ownVCardMu.Unlock()
			return err
		}
	}
	e.ownVCardMu.Unlock()

	if desired.NicknameKnown {
		if err := e.publishOwnPEPItem(runCtx, own, xmppwire.NSNick, "current",
			xmppwire.BuildUserNickPayload(desired.Nickname)); err != nil && !isPEPUnavailableError(err) {
			return err
		}
	}
	signalChannel(e.ownPresenceWake)
	return nil
}

// effectiveOwnPresence overlays the synchronized profile description on the
// configured presence while preserving the selected availability/show mode.
func (e *Engine) effectiveOwnPresence(desired presence.Options) (presence.Options, string) {
	profile := ownProfileState{}
	e.ownProfileMu.Lock()
	profile = e.ownProfileDesired
	e.ownProfileMu.Unlock()
	if profile.StatusKnown {
		desired.Status = normalizeProfileText(profile.Status)
	}
	nickname := ""
	if profile.NicknameKnown {
		nickname = profile.Nickname
	}
	return presence.NormalizeOptions(desired), nickname
}
