package engine

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"time"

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
	if state == nil {
		state = &mucRoom{room: room, occupants: make(map[string]groups.Occupant)}
		e.rooms[room.String()] = state
	}
	if state.joined && state.nick == nick {
		e.mu.Unlock()
		return nil
	}
	state.nick, state.joined, state.created = nick, false, false
	waiter := make(chan error, 1)
	e.joins[room.String()] = append(e.joins[room.String()], waiter)
	e.mu.Unlock()

	// Persist the user's intent before the network join. If the process dies
	// now, startup will rejoin; a failed or cancelled first join rolls it back.
	if err := e.store.PutMUC(ctx, e.cfg.Account, reliability.MUCSubscription{Room: room, Nick: nick}); err != nil {
		e.removeJoinWaiter(room, waiter)
		return fmt.Errorf("persist MUC subscription: %w", err)
	}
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
		e.rooms[room.String()] = &mucRoom{room: room, nick: sub.Nick, occupants: make(map[string]groups.Occupant)}
	}
}

func (e *Engine) removeJoinWaiter(room identity.JID, target chan error) {
	key := room.String()
	e.mu.Lock()
	defer e.mu.Unlock()
	waiters := e.joins[key]
	for i, waiter := range waiters {
		if waiter == target {
			waiters = append(waiters[:i], waiters[i+1:]...)
			break
		}
	}
	if len(waiters) == 0 {
		delete(e.joins, key)
	} else {
		e.joins[key] = waiters
	}
}

func (e *Engine) rejoinRooms(ctx context.Context, conn Connection) {
	e.mu.Lock()
	states := make([]*mucRoom, 0, len(e.rooms))
	for _, state := range e.rooms {
		state.joined = false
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
		state.joinAttempt = e.cfg.Now()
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
		self := decoded.Occupant
		self.RealJID = &account
		wasJoined := state.joined
		state.created = hasMUCStatusCode(decoded.Codes, 201)
		old := state.occupants
		if !wasJoined {
			state.occupants = make(map[string]groups.Occupant)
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
		}
		notifyJoinWaiters(waiters, nil)
		go e.discoverRoomCapabilities(ctx, state.room)
		e.startArchiveSync(ctx, messaging.GroupChat(state.room))
		return true
	}
	if !state.joined {
		e.mu.Unlock()
		return true
	}
	leave := decoded.Type == "unavailable"
	action := groups.PresenceJoin
	if _, existed := state.occupants[decoded.Occupant.ID]; existed {
		action = groups.PresenceUpdate
	}
	if leave {
		action = groups.PresenceLeave
		delete(state.occupants, decoded.Occupant.ID)
	} else {
		state.occupants[decoded.Occupant.ID] = decoded.Occupant
	}
	e.mu.Unlock()
	if sink, ok := e.sink.(GroupSink); ok {
		if err := sink.HandleGroupPresence(ctx, &groups.Presence{
			Room: decoded.Room, Occupant: decoded.Occupant, Action: action,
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
