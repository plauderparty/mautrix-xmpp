package engine

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/capabilities"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/groups"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/messaging"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/reliability"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/xmpp/wire"
)

type mucRoom struct {
	room        identity.JID
	nick        string
	selfID      string
	selfNick    string
	subject     string
	name        string
	avatarHash  string
	joined      bool
	everJoined  bool
	created     bool
	joinAttempt time.Time
	occupants   map[string]groups.Occupant
	// pending holds occupant presence received before the self-presence
	// confirmation (status 110). XEP-0045 §7.2.2 requires the server to send
	// the full occupant list first, so it cannot be discarded while unjoined.
	pending map[string]groups.Occupant
}

func (e *Engine) roomSupportsOccupantID(room identity.JID) bool {
	supported, _ := e.RoomCapability(room, capabilities.OccupantID)
	return supported
}

// occupantWithEffectiveID applies XEP-0421 only when the room advertised the
// feature. The fallback (XEP-0045 resource or item id) is retained so a later
// capability refresh can downgrade safely.
func (e *Engine) occupantWithEffectiveID(room identity.JID, occ groups.Occupant) groups.Occupant {
	if occ.FallbackID == "" {
		occ.FallbackID = occ.ID
	}
	supported, _ := e.RoomCapability(room, capabilities.OccupantID)
	if supported && occ.OccupantID != "" {
		occ.ID = occ.OccupantID
	} else {
		occ.ID = occ.FallbackID
	}
	if occ.ID == "" {
		occ.ID = occ.Nick
	}
	return occ
}

// occupantIDConflict augments the uniqueness guarantee of XEP-0421 with
// disclosed real JIDs. If two different room participants claim one occupant
// id, the later presence falls back to its authenticated resource instead of
// overwriting the existing Matrix identity.
func occupantIDConflict(existing, incoming groups.Occupant) bool {
	if existing.RealJID != nil && incoming.RealJID != nil {
		return !existing.RealJID.Bare().EqualBare(incoming.RealJID.Bare())
	}
	return false
}

// reconcileMUCOccupantIDs re-keys the live roster after room capability
// evidence changes. This matters when the first presence arrives before the
// asynchronous disco#info result: identities start on the XEP-0045 fallback
// and move to the stable XEP-0421 identifier once the room confirms support.
func (e *Engine) reconcileMUCOccupantIDs(ctx context.Context, room identity.JID) {
	room = room.Bare()
	supported, _ := e.RoomCapability(room, capabilities.OccupantID)
	var changes []occupantIDChange
	e.mu.Lock()
	state := e.rooms[room.String()]
	if state == nil || !state.joined {
		e.mu.Unlock()
		return
	}
	changes = e.rekeyOccupantsLocked(state, supported)
	e.mu.Unlock()
	if sink, ok := e.sink.(GroupSink); ok {
		sort.Slice(changes, func(i, j int) bool { return changes[i].old.ID < changes[j].old.ID })
		for _, item := range changes {
			if err := sink.HandleGroupPresence(ctx, &groups.Presence{
				Room: room, Occupant: item.old, Action: groups.PresenceLeave,
			}); err != nil {
				e.log.Warn().Err(err).Msg("Failed to forward MUC identity migration leave")
			}
			if err := sink.HandleGroupPresence(ctx, &groups.Presence{
				Room: room, Occupant: item.now, Action: groups.PresenceUpdate,
			}); err != nil {
				e.log.Warn().Err(err).Msg("Failed to forward MUC identity migration update")
			}
		}
	}
}

type occupantIDChange struct {
	old groups.Occupant
	now groups.Occupant
}

// desiredOccupantIDs computes conflict-free effective IDs under e.mu.
// Duplicate desired stable identifiers are resolved by keeping the colliding
// occupants on their unique XEP-0045 fallback instead of overwriting a Matrix
// ghost. The input map is not mutated.
func desiredOccupantIDs(occupants map[string]groups.Occupant, supported bool) map[string]string {
	keys := make([]string, 0, len(occupants))
	for id := range occupants {
		keys = append(keys, id)
	}
	sort.Strings(keys)
	desired := make(map[string]string, len(keys))
	for _, oldID := range keys {
		occ := occupants[oldID]
		fallback := occ.FallbackID
		if fallback == "" {
			fallback = oldID
		}
		candidate := fallback
		if supported && occ.OccupantID != "" {
			candidate = occ.OccupantID
		}
		if candidate == "" {
			candidate = occ.Nick
		}
		desired[oldID] = candidate
	}
	if !supported {
		return desired
	}
	for {
		counts := make(map[string]int, len(desired))
		for _, id := range desired {
			counts[id]++
		}
		changed := false
		for oldID, id := range desired {
			if counts[id] > 1 && id != oldID {
				occ := occupants[oldID]
				fallback := occ.FallbackID
				if fallback == "" {
					fallback = oldID
				}
				desired[oldID] = fallback
				changed = true
			}
		}
		if !changed {
			return desired
		}
	}
}

// rekeyOccupantsLocked installs effective identifiers under e.mu.
func (e *Engine) rekeyOccupantsLocked(state *mucRoom, supported bool) []occupantIDChange {
	desired := desiredOccupantIDs(state.occupants, supported)
	rebuilt := make(map[string]groups.Occupant, len(state.occupants))
	var changes []occupantIDChange
	selfID := state.selfID
	for oldID, occ := range state.occupants {
		if occ.FallbackID == "" {
			occ.FallbackID = oldID
		}
		old := occ
		old.ID = oldID
		occ.ID = desired[oldID]
		if occ.ID == "" {
			occ.ID = oldID
		}
		rebuilt[occ.ID] = occ
		if selfID == oldID {
			state.selfID = occ.ID
		}
		if occ.ID != oldID && oldID != selfID {
			changes = append(changes, occupantIDChange{old: old, now: occ})
		}
	}
	state.occupants = rebuilt
	return changes
}

// JoinMUC makes the room desired and waits until the server confirms the
// bridge's own occupant with status code 110. The initial history is disabled
// so archive catch-up remains deterministic.
func (e *Engine) JoinMUC(ctx context.Context, room identity.JID, nick string) error {
	return e.joinMUC(ctx, room, nick, "")
}

// JoinMUCWithPassword performs an explicit user-requested join of a protected
// room. The password is not persisted with the desired membership.
func (e *Engine) JoinMUCWithPassword(ctx context.Context, room identity.JID, nick, password string) error {
	return e.joinMUC(ctx, room, nick, password)
}

func (e *Engine) joinMUC(ctx context.Context, room identity.JID, nick, password string) error {
	room = room.Bare()
	if room.IsZero() || room.Local == "" || nick == "" {
		return errors.New("MUC room and nick are required")
	}
	conn := e.connection()
	if conn == nil {
		return ErrNotConnected
	}
	e.mu.Lock()
	state := e.rooms[room.String()]
	if state != nil && state.joined && state.nick == nick {
		e.mu.Unlock()
		return nil
	}
	e.mu.Unlock()

	// Persist the user's intent before mutating in-memory state or joining.
	// If the process dies now, startup will rejoin; a failed or cancelled
	// first join rolls it back.
	if err := e.store.PutMUC(ctx, e.cfg.Account, reliability.MUCSubscription{Room: room, Nick: nick}); err != nil {
		return fmt.Errorf("persist MUC subscription: %w", err)
	}
	waiter := make(chan error, 1)
	e.mu.Lock()
	state = e.rooms[room.String()]
	if state == nil {
		state = &mucRoom{room: room, occupants: make(map[string]groups.Occupant)}
		e.rooms[room.String()] = state
	}
	if state.joined {
		// XEP-0045 §7.6 nick change: keep the room joined and the occupant
		// roster intact until the server confirms the new nick.
		state.nick = nick
	} else {
		state.nick = nick
		state.created = false
		state.pending = make(map[string]groups.Occupant)
	}
	e.joins[room.String()] = append(e.joins[room.String()], waiter)
	e.mu.Unlock()
	if err := conn.Send(ctx, xmppwire.BuildMUCJoinWithPassword(room.String(), nick, 0, password)); err != nil {
		e.abortJoin(context.Background(), room)
		return fmt.Errorf("send MUC join: %w", err)
	}
	select {
	case <-ctx.Done():
		e.abortJoin(context.Background(), room)
		return ctx.Err()
	case err := <-waiter:
		if err != nil {
			e.abortJoin(context.Background(), room)
		}
		return err
	}
}

func (e *Engine) takeJoinWaitersLocked(room string) []chan error {
	waiters := e.joins[room]
	delete(e.joins, room)
	return waiters
}

func notifyJoinWaiters(waiters []chan error, err error) {
	for _, waiter := range waiters {
		waiter <- err
	}
}

func (e *Engine) abortJoin(ctx context.Context, room identity.JID) {
	e.mu.Lock()
	state := e.rooms[room.String()]
	everJoined := state != nil && state.everJoined
	if state != nil && !everJoined {
		delete(e.rooms, room.String())
	}
	waiters := e.takeJoinWaitersLocked(room.String())
	e.mu.Unlock()
	if !everJoined {
		_ = e.store.DeleteMUC(ctx, e.cfg.Account, room)
	}
	notifyJoinWaiters(waiters, errors.New("room join cancelled"))
}

func (e *Engine) loadMUCSubscriptions(ctx context.Context) {
	subs, err := e.store.ListMUCs(ctx, e.cfg.Account)
	if err != nil {
		e.log.Warn().Err(err).Msg("Failed to load MUC subscriptions")
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	for _, sub := range subs {
		room := sub.Room.Bare()
		if room.IsZero() || sub.Nick == "" {
			continue
		}
		if _, exists := e.rooms[room.String()]; exists {
			continue
		}
		// Persisted subscriptions are established memberships: a failed
		// reconnect join must preserve them for retry rather than treating
		// them as a brand-new join and deleting the portal data.
		e.rooms[room.String()] = &mucRoom{
			room: room, nick: sub.Nick, everJoined: true,
			occupants: make(map[string]groups.Occupant),
		}
	}
}

func (e *Engine) rejoinRooms(ctx context.Context, conn Connection) {
	e.mu.Lock()
	states := make([]*mucRoom, 0, len(e.rooms))
	for _, state := range e.rooms {
		state.joined = false
		state.pending = nil
		old := state.occupants
		state.occupants = make(map[string]groups.Occupant)
		states = append(states, state)
		e.mu.Unlock()
		e.emitLeftOccupants(ctx, state.room, old)
		e.mu.Lock()
	}
	e.mu.Unlock()
	for _, state := range states {
		if ctx.Err() != nil {
			return
		}
		e.mu.Lock()
		state.joinAttempt = e.cfg.Now()
		e.mu.Unlock()
		if err := conn.Send(ctx, xmppwire.BuildMUCJoin(state.room.String(), state.nick, 0)); err != nil {
			e.log.Debug().Err(err).Str("room", state.room.String()).Msg("Failed to send MUC join presence")
		}
	}
}

func (e *Engine) emitLeftOccupants(ctx context.Context, room identity.JID, occupants map[string]groups.Occupant) {
	sink, ok := e.sink.(GroupSink)
	if !ok {
		return
	}
	for _, occ := range occupants {
		if occ.ID == "" || (occ.RealJID != nil && occ.RealJID.EqualBare(e.cfg.Account)) {
			continue
		}
		_ = sink.HandleGroupPresence(ctx, &groups.Presence{Room: room, Occupant: occ, Action: groups.PresenceLeave})
	}
}

func (e *Engine) handleMUCPresence(ctx context.Context, stanza *xmppwire.Element) bool {
	decoded, isMUC, err := xmppwire.DecodeMUCPresence(stanza, e.cfg.AllowRealJID)
	if !isMUC {
		return false
	}
	if err != nil {
		e.log.Debug().Err(err).Msg("Ignoring invalid MUC presence")
		return true
	}
	if hasMUCStatusCode(decoded.Codes, 104) {
		go e.discoverRoomCapabilities(ctx, decoded.Room)
	}
	key := decoded.Room.String()
	effective := e.occupantWithEffectiveID(decoded.Room, decoded.Occupant)
	e.mu.Lock()
	state := e.rooms[key]
	if state == nil {
		e.mu.Unlock()
		return true
	}
	if decoded.Type == "error" {
		waiters := e.takeJoinWaitersLocked(key)
		everJoined := state.everJoined
		var old map[string]groups.Occupant
		if !everJoined {
			delete(e.rooms, key)
		} else {
			state.joined = false
			state.selfID, state.selfNick = "", ""
			state.pending = nil
			old = state.occupants
			state.occupants = make(map[string]groups.Occupant)
		}
		e.mu.Unlock()
		if !everJoined {
			e.forgetMUC(ctx, state.room)
		} else {
			// An established room can reject a later join (for example a nick
			// conflict during reconnect). Keep the desired membership and
			// portal state so the room can be joined again.
			e.emitLeftOccupants(ctx, state.room, old)
		}
		notifyJoinWaiters(waiters, errors.New(decoded.Reason))
		return true
	}
	account := e.cfg.Account.Bare()
	if decoded.Self {
		if decoded.Type == "unavailable" {
			if hasMUCStatusCode(decoded.Codes, 303) {
				// XEP-0045 nick change: keep the room and its occupant list.
				// The available presence with the new nick follows.
				state.nick = decoded.Occupant.Nick
				state.selfNick = decoded.Occupant.Nick
				e.mu.Unlock()
				return true
			}
			state.joined = false
			state.selfID, state.selfNick = "", ""
			state.pending = nil
			old := state.occupants
			state.occupants = make(map[string]groups.Occupant)
			waiters := e.takeJoinWaitersLocked(key)
			// The room ended our membership (leave, kick or ban). Forget the
			// desired subscription so reconnect does not rejoin it silently.
			delete(e.rooms, key)
			e.mu.Unlock()
			e.emitLeftOccupants(ctx, state.room, old)
			e.forgetMUC(ctx, state.room)
			notifyJoinWaiters(waiters, errors.New("room membership ended"))
			return true
		}
		self := effective
		self.RealJID = &account
		wasJoined := state.joined
		state.created = hasMUCStatusCode(decoded.Codes, 201)
		old := state.occupants
		var pendingJoins []groups.Occupant
		if !wasJoined {
			// Install occupants buffered before the self-presence. Other
			// occupants' presence was delivered before status 110 per
			// XEP-0045 §7.1/§7.2.2.
			state.occupants = make(map[string]groups.Occupant)
			for _, occ := range state.pending {
				occ = e.occupantWithEffectiveID(decoded.Room, occ)
				if occ.ID != self.ID {
					state.occupants[occ.ID] = occ
					pendingJoins = append(pendingJoins, occ)
				}
			}
			sort.Slice(pendingJoins, func(i, j int) bool { return pendingJoins[i].ID < pendingJoins[j].ID })
			state.pending = nil
		} else {
			delete(state.occupants, state.selfID)
		}
		state.nick, state.selfID, state.selfNick = self.Nick, self.ID, self.Nick
		state.occupants[self.ID] = self
		state.joined, state.everJoined = true, true
		waiters := e.takeJoinWaitersLocked(key)
		e.mu.Unlock()
		if !wasJoined {
			// A confirmed first self-presence starts a fresh roster.
			e.emitLeftOccupants(ctx, state.room, old)
			if sink, ok := e.sink.(GroupSink); ok {
				for _, occ := range pendingJoins {
					if err := sink.HandleGroupPresence(ctx, &groups.Presence{
						Room: decoded.Room, Occupant: occ, Action: groups.PresenceJoin,
					}); err != nil {
						e.log.Warn().Err(err).Msg("Failed to forward initial MUC occupant")
					}
				}
			}
		}
		notifyJoinWaiters(waiters, nil)
		go e.discoverRoomCapabilities(ctx, state.room)
		e.startArchiveSync(ctx, messaging.GroupChat(state.room))
		return true
	}
	occ := effective
	leave := decoded.Type == "unavailable"
	var superseded *groups.Occupant
	if !leave {
		existing, exists := state.occupants[occ.ID]
		if !exists && state.pending != nil {
			existing, exists = state.pending[occ.ID]
		}
		if exists && occ.ID == occ.OccupantID && occ.OccupantID != "" && occupantIDConflict(existing, occ) {
			e.log.Warn().Str("room", key).Str("occupant_id", occ.OccupantID).
				Msg("Ignoring conflicting XEP-0421 occupant identifier")
			occ.ID = occ.FallbackID
			if occ.ID == "" {
				occ.ID = occ.Nick
			}
		} else if occ.OccupantID != "" && occ.ID == occ.OccupantID {
			// A late capability refresh can race the next presence. If the
			// participant is still keyed by its fallback id, remove that entry
			// so the stable identity does not create a duplicate occupant.
			for existingID, other := range state.occupants {
				if existingID != occ.ID && other.OccupantID == occ.OccupantID {
					old := other
					old.ID = existingID
					superseded = &old
					delete(state.occupants, existingID)
					break
				}
			}
		}
	}
	if !state.joined {
		// XEP-0045 sends the other occupants' presence before the self
		// presence with status 110. Buffer it until the join is confirmed.
		if !leave {
			if state.pending == nil {
				state.pending = make(map[string]groups.Occupant)
			}
			state.pending[occ.ID] = occ
		} else if state.pending != nil {
			delete(state.pending, occ.ID)
		}
		e.mu.Unlock()
		return true
	}
	if leave && hasMUCStatusCode(decoded.Codes, 303) && occ.OccupantID != "" && occ.ID == occ.OccupantID {
		// XEP-0045 nick changes are announced with an unavailable presence
		// carrying status 303 followed by an available presence for the new
		// nick. With a stable XEP-0421 identity the participant never left, so
		// keep the Matrix membership and let the follow-up update the name.
		if _, existed := state.occupants[occ.ID]; existed {
			e.mu.Unlock()
			return true
		}
	}
	action := groups.PresenceJoin
	if _, existed := state.occupants[occ.ID]; existed {
		action = groups.PresenceUpdate
	}
	if leave {
		action = groups.PresenceLeave
		delete(state.occupants, occ.ID)
	} else {
		state.occupants[occ.ID] = occ
	}
	e.mu.Unlock()
	if sink, ok := e.sink.(GroupSink); ok {
		if superseded != nil {
			if err := sink.HandleGroupPresence(ctx, &groups.Presence{
				Room: decoded.Room, Occupant: *superseded, Action: groups.PresenceLeave,
			}); err != nil {
				e.log.Warn().Err(err).Msg("Failed to forward superseded MUC occupant leave")
			}
		}
		if err := sink.HandleGroupPresence(ctx, &groups.Presence{
			Room: decoded.Room, Occupant: occ, Action: action,
		}); err != nil {
			e.log.Warn().Err(err).Msg("Failed to forward MUC occupant update")
		}
	}
	return true
}

func (e *Engine) roomWasCreated(room identity.JID) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	state := e.rooms[room.Bare().String()]
	return state != nil && state.created
}

func (e *Engine) occupantByNick(room identity.JID, nick string) (groups.Occupant, bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	state := e.rooms[room.Bare().String()]
	if state == nil {
		return groups.Occupant{}, false
	}
	for _, occ := range state.occupants {
		if occ.Nick == nick {
			return occ, true
		}
	}
	return groups.Occupant{}, false
}

func (e *Engine) occupantByID(room identity.JID, id string) (groups.Occupant, bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	state := e.rooms[room.Bare().String()]
	if state == nil {
		return groups.Occupant{}, false
	}
	occ, ok := state.occupants[id]
	return occ, ok
}

func (e *Engine) privateTarget(room identity.JID, occupantID string) (identity.JID, bool) {
	occ, ok := e.occupantByID(room, occupantID)
	if !ok || occ.Nick == "" {
		return identity.JID{}, false
	}
	target, err := identity.ParseJID(room.Bare().String() + "/" + occ.Nick)
	return target, err == nil
}

// Occupants returns a copy of the current occupant list for a joined room.
func (e *Engine) Occupants(room identity.JID) []groups.Occupant {
	e.mu.Lock()
	defer e.mu.Unlock()
	state := e.rooms[room.Bare().String()]
	if state == nil {
		return nil
	}
	out := make([]groups.Occupant, 0, len(state.occupants))
	for _, occ := range state.occupants {
		out = append(out, occ)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

// Joined reports whether the bridge has a confirmed occupant in this room.
func (e *Engine) Joined(room identity.JID) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	state := e.rooms[room.Bare().String()]
	return state != nil && state.joined
}

// DeclineMUC sends an explicit invitation decline without changing desired
// room memberships. It is valid only for a pending invitation.
func (e *Engine) DeclineMUC(ctx context.Context, room, inviter identity.JID, reason string) error {
	conn := e.connection()
	if conn == nil {
		return ErrNotConnected
	}
	return conn.Send(ctx, xmppwire.BuildMUCDecline(room.Bare().String(), inviter.Bare().String(), reason))
}

// LeaveMUC removes a room from the desired set and sends unavailable presence.
func (e *Engine) LeaveMUC(ctx context.Context, room identity.JID) error {
	room = room.Bare()
	e.mu.Lock()
	nick := ""
	if state := e.rooms[room.String()]; state != nil {
		nick = state.nick
	}
	waiters := e.takeJoinWaitersLocked(room.String())
	delete(e.rooms, room.String())
	e.mu.Unlock()
	notifyJoinWaiters(waiters, errors.New("room left before join completed"))
	e.forgetMUC(ctx, room)
	if nick == "" {
		return nil
	}
	if conn := e.connection(); conn != nil {
		return conn.Send(ctx, xmppwire.BuildMUCLeave(room.String(), nick))
	}
	return nil
}

func (e *Engine) forgetMUC(ctx context.Context, room identity.JID) {
	if err := e.store.DeleteMUC(ctx, e.cfg.Account, room.Bare()); err != nil {
		e.log.Warn().Err(err).Str("room", room.String()).Msg("Failed to delete MUC subscription")
	}
	e.deletePortalData(ctx, messaging.GroupChat(room).PortalID())
}

func (e *Engine) deletePortalData(ctx context.Context, portal string) {
	cleanup, ok := e.store.(reliability.PortalCleanup)
	if !ok {
		return
	}
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	if err := cleanup.DeletePortalData(cleanupCtx, e.cfg.Account, portal); err != nil {
		e.log.Warn().Err(err).Str("portal", portal).Msg("Failed to delete conversation data")
	}
}

// DeletePortalData removes connector-owned state for a deleted conversation.
func (e *Engine) DeletePortalData(ctx context.Context, chat messaging.Chat) error {
	cleanup, ok := e.store.(reliability.PortalCleanup)
	if !ok {
		return nil
	}
	if err := cleanup.DeletePortalData(ctx, e.cfg.Account, chat.PortalID()); err != nil {
		return fmt.Errorf("delete conversation data: %w", err)
	}
	return nil
}

// PurgeAccount removes connector-owned state after the account has stopped.
func (e *Engine) PurgeAccount(ctx context.Context) error {
	cleanup, ok := e.store.(reliability.AccountCleanup)
	if !ok {
		return nil
	}
	if err := cleanup.DeleteAccountData(ctx, e.cfg.Account); err != nil {
		return fmt.Errorf("delete account data: %w", err)
	}
	return nil
}

func (e *Engine) handleMUCSubject(ctx context.Context, room identity.JID, subject string) {
	e.mu.Lock()
	state := e.rooms[room.String()]
	if state == nil || !state.joined {
		e.mu.Unlock()
		return
	}
	changed := state.subject != subject
	state.subject = subject
	e.mu.Unlock()
	if !changed {
		return
	}
	if sink, ok := e.sink.(SubjectSink); ok {
		if err := sink.HandleMUCSubject(ctx, room, subject); err != nil {
			e.log.Warn().Err(err).Msg("Failed to forward MUC subject")
		}
	}
}

// RoomName returns the configured room name advertised by the service. It
// is independent of the subject and never participates in portal identity.
func (e *Engine) RoomName(room identity.JID) string {
	e.mu.Lock()
	defer e.mu.Unlock()
	if state := e.rooms[room.Bare().String()]; state != nil {
		return state.name
	}
	return ""
}

// Subject returns the last known room subject.
func (e *Engine) Subject(room identity.JID) string {
	e.mu.Lock()
	defer e.mu.Unlock()
	if state := e.rooms[room.Bare().String()]; state != nil {
		return state.subject
	}
	return ""
}

func hasMUCStatusCode(codes []int, want int) bool {
	for _, code := range codes {
		if code == want {
			return true
		}
	}
	return false
}

// isSelfOccupant reports whether a group message came from the account's own
// confirmed room occupant ID, for example from the user's other XMPP client.
func (e *Engine) isSelfOccupant(room identity.JID, occupantID string) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	state := e.rooms[room.Bare().String()]
	if state == nil {
		return false
	}
	return state.selfID != "" && occupantID == state.selfID
}
