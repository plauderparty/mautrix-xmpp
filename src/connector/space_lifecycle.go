package connector

import (
	"context"
	"errors"
	"fmt"
	"time"

	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/bridgev2"
	bvmatrix "maunium.net/go/mautrix/bridgev2/matrix"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/messaging"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/store"
)

const (
	lifecycleCleanupInterval    = 2 * time.Second
	lifecycleMembershipInterval = 10 * time.Second
	lifecycleChannelInterval    = 60 * time.Second
)

// registerMatrixLifecycleObservers hooks the bridge's Matrix event processor
// for personal-space rooms that are not bridge portals. bridgev2 has no public
// connector extension point for observing arbitrary rooms, so this assertion
// is isolated here and recorded in docs/mautrix-framework-improvements.md.
func (c *Connector) registerMatrixLifecycleObservers() {
	if c == nil || c.br == nil {
		return
	}
	mc, ok := c.br.Matrix.(*bvmatrix.Connector)
	if !ok || mc.EventProcessor == nil {
		return
	}
	mc.EventProcessor.On(event.StateMember, c.handleMatrixMember)
	mc.EventProcessor.On(event.StateSpaceChild, c.handleMatrixSpaceChild)
}

func (c *Connector) loginBySpaceRoom(ctx context.Context, roomID id.RoomID) *bridgev2.UserLogin {
	if c.br == nil || c.Store == nil || roomID == "" {
		return nil
	}
	space, err := c.Store.GetSpaceByRoom(ctx, string(roomID))
	if err == nil && space != nil {
		return c.loginByID(space.LoginID)
	}
	// bridgev2 can create the personal space and immediately emit a child or
	// membership event before the connector's lazy ensure runs. Fall back to
	// the cached login in that narrow window and record the state now.
	for _, login := range c.br.GetAllCachedUserLogins() {
		if login.SpaceRoom == roomID {
			_ = c.Store.EnsureSpace(ctx, string(login.ID), string(roomID))
			return login
		}
	}
	return nil
}

func (c *Connector) loginByID(loginID string) *bridgev2.UserLogin {
	if c.br == nil {
		return nil
	}
	for _, login := range c.br.GetAllCachedUserLogins() {
		if string(login.ID) == loginID {
			return login
		}
	}
	return nil
}

func loginIsPurging(login *bridgev2.UserLogin) bool {
	if login == nil {
		return false
	}
	client, _ := login.Client.(*XMPPClient)
	return client != nil && client.purging.Load()
}

func (c *Connector) handleMatrixMember(ctx context.Context, evt *event.Event) {
	if evt == nil || evt.StateKey == nil {
		return
	}
	login := c.loginBySpaceRoom(ctx, evt.RoomID)
	if login == nil || *evt.StateKey != string(login.UserMXID) {
		return
	}
	if loginIsPurging(login) {
		return
	}
	if purging, err := c.Store.HasCleanupJob(ctx, string(login.ID)); err != nil || purging {
		return
	}
	member := evt.Content.AsMember()
	if member == nil {
		return
	}
	_, err := c.Store.MutateSpace(ctx, string(login.ID), string(evt.RoomID), func(st *store.SpaceState) {
		switch member.Membership {
		case event.MembershipJoin:
			st.EverJoined = true
			st.InviteSent = false
			st.Rejoin = false
			st.InviteRejected = false
			st.Attempts = 0
			st.LastError = ""
			st.Generation++
		case event.MembershipLeave:
			// Only the owner can leave on their own. A kick or bridge removal
			// has another sender and must not trigger an invite loop.
			if evt.Sender != login.UserMXID {
				return
			}
			if st.InviteSent {
				// The user rejected the invitation. Reconciliation must not
				// interpret the same left membership as a fresh leave either;
				// only an accepted join clears this suppression.
				st.InviteSent = false
				st.Rejoin = false
				st.InviteRejected = true
				st.LastError = "personal space invitation rejected"
				st.Generation++
			} else if st.EverJoined && !st.InviteRejected {
				st.Rejoin = true
				st.NextAttempt = time.Now().UTC()
				st.Attempts = 0
				st.Generation++
			}
		case event.MembershipBan:
			st.Rejoin = false
			st.InviteSent = false
			st.InviteRejected = true
			st.Generation++
		}
	})
	if err != nil {
		c.br.Log.Warn().Err(err).Str("login_id", string(login.ID)).Msg("Failed to save personal space membership state")
	}
	c.wakeLifecycle()
}

func spaceChildPresent(evt *event.Event) bool {
	if evt == nil {
		return false
	}
	if parsed, ok := evt.Content.Parsed.(*event.SpaceChildEventContent); ok {
		return len(parsed.Via) > 0
	}
	if evt.Content.Raw != nil {
		if via, ok := evt.Content.Raw["via"].([]any); ok && len(via) > 0 {
			return true
		}
	}
	return false
}

func (c *Connector) handleMatrixSpaceChild(ctx context.Context, evt *event.Event) {
	if evt == nil || evt.StateKey == nil || *evt.StateKey == "" {
		return
	}
	login := c.loginBySpaceRoom(ctx, evt.RoomID)
	if login == nil || loginIsPurging(login) {
		return
	}
	childMXID := id.RoomID(*evt.StateKey)
	portal, err := c.portalByMXID(ctx, childMXID)
	if err != nil || portal == nil || portal.Receiver != login.ID {
		return
	}
	channel := channelFromPortal(login, portal)
	if err := c.Store.SaveChannel(ctx, channel); err != nil {
		c.br.Log.Warn().Err(err).Msg("Failed to save channel before space update")
		return
	}
	present := spaceChildPresent(evt)
	if evt.Sender != login.UserMXID {
		// The bridge adds children when portals become accepted. Only additions
		// are recorded here; bridge removals are part of portal deletion or
		// logout and must not revoke an XMPP contact.
		if present {
			_ = c.Store.SetChannelInSpace(ctx, string(login.ID), string(portal.ID), true)
		}
		return
	}
	if !present {
		if err := c.handleChannelRemoved(ctx, login, portal, true); err != nil {
			c.br.Log.Warn().Err(err).Str("portal_id", string(portal.ID)).Msg("Failed to process channel removal from personal space")
		}
		return
	}
	_ = c.Store.SetChannelInSpace(ctx, string(login.ID), string(portal.ID), true)
}

func (c *Connector) portalByMXID(ctx context.Context, roomID id.RoomID) (*bridgev2.Portal, error) {
	if c.br == nil || roomID == "" {
		return nil, nil
	}
	dbPortal, err := c.br.DB.Portal.GetByMXID(ctx, roomID)
	if err != nil || dbPortal == nil {
		return nil, err
	}
	return c.br.GetPortalByKey(ctx, dbPortal.PortalKey)
}

func channelFromPortal(login *bridgev2.UserLogin, portal *bridgev2.Portal) store.Channel {
	return store.Channel{LoginID: string(login.ID), PortalID: string(portal.ID)}
}

func (c *Connector) handleChannelRemoved(ctx context.Context, login *bridgev2.UserLogin, portal *bridgev2.Portal, fromSpace bool) error {
	if login == nil || portal == nil || c.Store == nil {
		return nil
	}
	if loginIsPurging(login) {
		return nil
	}
	if purging, err := c.Store.HasCleanupJob(ctx, string(login.ID)); err != nil || purging {
		return err
	}
	chat, err := parsePortalID(portal.ID)
	if err != nil || chat.Kind != messaging.ChatDirect {
		if fromSpace && err == nil {
			_ = c.Store.SetChannelInSpace(ctx, string(login.ID), string(portal.ID), false)
		}
		return nil
	}
	// Re-open the message request before withdrawing the XMPP contact. Incoming
	// messages can then be delivered only as a new request, never as an already
	// accepted conversation using the old portal.
	portal.MessageRequest = true
	if err := portal.Save(ctx); err != nil {
		return fmt.Errorf("reopen direct message request: %w", err)
	}
	client, _ := login.Client.(*XMPPClient)
	if client != nil {
		eng := client.getEngine()
		if eng != nil {
			if err := eng.RemoveContact(ctx, chat.Peer); err != nil {
				return fmt.Errorf("withdraw XMPP contact: %w", err)
			}
		}
	}
	if fromSpace {
		_ = c.Store.SetChannelInSpace(ctx, string(login.ID), string(portal.ID), false)
	}
	if client != nil {
		accepted := true
		client.queueChatInfoChange(portal.PortalKey, &bridgev2.ChatInfo{MessageRequest: &accepted}, "contact_removed")
	}
	return nil
}

// HandleContactRemoved resets the Matrix portal when an external XMPP client
// removed a contact from the roster. The server has already revoked it, so no
// outgoing revocation is queued here.
func (c *XMPPClient) HandleContactRemoved(ctx context.Context, jid identity.JID) error {
	if c == nil || c.Main == nil || c.Main.br == nil || c.UserLogin == nil || jid.IsZero() {
		return nil
	}
	key := portalKey(c.UserLogin.ID, messaging.DirectChat(jid.Bare()))
	portal, err := c.Main.br.GetExistingPortalByKey(ctx, key)
	if err != nil || portal == nil {
		return err
	}
	portal.MessageRequest = true
	if err := portal.Save(ctx); err != nil {
		return err
	}
	accepted := true
	c.queueChatInfoChange(key, &bridgev2.ChatInfo{MessageRequest: &accepted}, "contact_removed_remotely")
	return nil
}

// applySpaceMembership maps a Matrix membership to the local personal-space
// lifecycle state. It reports whether any field changed.
func applySpaceMembership(st *store.SpaceState, member *event.MemberEventContent, memberErr error, now time.Time) bool {
	if memberErr != nil || member == nil {
		return false
	}
	switch member.Membership {
	case event.MembershipJoin:
		if !st.EverJoined || st.Rejoin || st.InviteSent || st.InviteRejected {
			st.EverJoined, st.Rejoin, st.InviteSent, st.InviteRejected = true, false, false, false
			st.Attempts, st.LastError, st.NextAttempt = 0, "", time.Time{}
			st.Generation++
			return true
		}
	case event.MembershipLeave:
		// Invite rejection is recorded by the membership event handler.
		// Reconciliation only arms the guard after a known join followed by a
		// leave; an outstanding invite must not be reinterpreted here before
		// queued events are processed.
		if st.EverJoined && !st.InviteSent && !st.Rejoin && !st.InviteRejected {
			st.Rejoin = true
			st.NextAttempt = now
			st.Attempts = 0
			st.Generation++
			return true
		}
	case event.MembershipBan:
		if st.Rejoin || st.InviteSent || !st.InviteRejected {
			st.Rejoin, st.InviteSent, st.InviteRejected = false, false, true
			st.Generation++
			return true
		}
	}
	return false
}

func (c *Connector) reconcileSpaces(ctx context.Context) {
	if c.Store == nil || c.br == nil || !c.br.Config.PersonalFilteringSpaces {
		return
	}
	now := time.Now().UTC()
	spaces, err := c.Store.ListSpaces(ctx)
	if err != nil {
		c.br.Log.Warn().Err(err).Msg("Failed to list personal spaces for reconciliation")
		return
	}
	for _, listed := range spaces {
		login := c.loginByID(listed.LoginID)
		if login == nil || listed.RoomID == "" {
			// The login was deleted. A pending logout job owns its Matrix rooms.
			_ = c.Store.DeleteSpace(ctx, listed.LoginID)
			continue
		}
		if loginIsPurging(login) {
			continue
		}
		if purging, _ := c.Store.HasCleanupJob(ctx, listed.LoginID); purging {
			continue
		}
		member, memberErr := c.br.Matrix.GetMemberInfo(ctx, id.RoomID(listed.RoomID), login.UserMXID)
		probe := listed
		if !applySpaceMembership(&probe, member, memberErr, now) {
			// The common idle case must not open a write transaction every
			// tick. A concurrent event is handled by the next pass.
			if listed.Rejoin && !listed.NextAttempt.After(now) {
				c.tryReinvite(ctx, login, listed.RoomID, listed.Generation)
			}
			continue
		}
		var due bool
		var generation int64
		_, err := c.Store.MutateSpace(ctx, string(login.ID), listed.RoomID, func(st *store.SpaceState) {
			applySpaceMembership(st, member, memberErr, now)
			due = st.Rejoin && !st.NextAttempt.After(now)
			generation = st.Generation
		})
		if err != nil {
			c.br.Log.Warn().Err(err).Str("login_id", listed.LoginID).Msg("Failed to reconcile personal space state")
			continue
		}
		if due {
			c.tryReinvite(ctx, login, listed.RoomID, generation)
		}
	}
}

// processDueSpaces handles re-invites queued by a Matrix event without asking
// for current membership first. That query can still return the membership
// from before the event, which would incorrectly cancel a fresh leave.
func (c *Connector) processDueSpaces(ctx context.Context) {
	if c.Store == nil || c.br == nil || !c.br.Config.PersonalFilteringSpaces {
		return
	}
	now := time.Now().UTC()
	spaces, err := c.Store.ListSpaces(ctx)
	if err != nil {
		c.br.Log.Warn().Err(err).Msg("Failed to list due personal spaces")
		return
	}
	for _, st := range spaces {
		if !st.Rejoin || st.NextAttempt.After(now) {
			continue
		}
		login := c.loginByID(st.LoginID)
		if login == nil || st.RoomID == "" || loginIsPurging(login) {
			continue
		}
		if purging, _ := c.Store.HasCleanupJob(ctx, st.LoginID); purging {
			continue
		}
		c.tryReinvite(ctx, login, st.RoomID, st.Generation)
	}
}

func (c *Connector) tryReinvite(ctx context.Context, login *bridgev2.UserLogin, spaceRoom string, generation int64) {
	if err := c.br.Bot.EnsureInvited(ctx, id.RoomID(spaceRoom), login.UserMXID); err != nil {
		_, _ = c.Store.MutateSpace(ctx, string(login.ID), spaceRoom, func(st *store.SpaceState) {
			if !st.Rejoin || st.Generation != generation {
				return
			}
			st.Attempts++
			st.LastError = err.Error()
			delay := time.Second << min(st.Attempts-1, 10)
			if delay > time.Hour {
				delay = time.Hour
			}
			st.NextAttempt = time.Now().UTC().Add(delay)
		})
		c.br.Log.Warn().Err(err).Str("login_id", string(login.ID)).Msg("Failed to re-invite user to their personal space; will retry")
		return
	}
	_, _ = c.Store.MutateSpace(ctx, string(login.ID), spaceRoom, func(st *store.SpaceState) {
		if !st.Rejoin || st.Generation != generation {
			return
		}
		st.InviteSent = true
		st.Rejoin = false
		st.InviteRejected = false
		st.Attempts = 0
		st.LastError = ""
		st.NextAttempt = time.Time{}
	})
}

func (c *Connector) reconcileChannels(ctx context.Context) {
	if c.Store == nil || c.br == nil || !c.br.Config.PersonalFilteringSpaces {
		return
	}
	stateAPI, ok := c.br.Matrix.(bridgev2.MatrixConnectorWithArbitraryRoomState)
	if !ok {
		return
	}
	portals, err := c.br.GetAllPortals(ctx)
	if err != nil {
		c.br.Log.Warn().Err(err).Msg("Failed to list portals for space reconciliation")
		return
	}
	type loginChannels struct {
		space    *store.SpaceState
		channels map[string]store.Channel
		purging  bool
	}
	cache := make(map[string]*loginChannels)
	for _, portal := range portals {
		if portal.MXID == "" {
			continue
		}
		login := c.loginByID(string(portal.Receiver))
		if login == nil {
			continue
		}
		loginID := string(login.ID)
		state := cache[loginID]
		if state == nil {
			space, err := c.Store.GetSpace(ctx, loginID)
			if err != nil || space == nil || space.RoomID == "" {
				// Cache the miss so every portal of this login does not repeat
				// the same lookup.
				cache[loginID] = &loginChannels{}
				continue
			}
			purging, _ := c.Store.HasCleanupJob(ctx, loginID)
			if purging {
				cache[loginID] = &loginChannels{purging: true}
				continue
			}
			channels, err := c.Store.ListChannels(ctx, loginID)
			if err != nil {
				cache[loginID] = &loginChannels{}
				continue
			}
			state = &loginChannels{space: space, channels: make(map[string]store.Channel, len(channels))}
			for _, ch := range channels {
				state.channels[ch.PortalID] = ch
			}
			cache[loginID] = state
		}
		space := state.space
		if space == nil || state.purging || loginIsPurging(login) {
			continue
		}
		existing, known := state.channels[string(portal.ID)]
		evt, err := stateAPI.GetStateEvent(ctx, id.RoomID(space.RoomID), event.StateSpaceChild, string(portal.MXID))
		if err != nil {
			if errors.Is(err, mautrix.MNotFound) {
				evt = nil
			} else {
				continue
			}
		}
		present := evt != nil && spaceChildPresent(evt)
		ch := channelFromPortal(login, portal)
		if !known {
			if err := c.Store.SaveChannel(ctx, ch); err != nil {
				continue
			}
			state.channels[ch.PortalID] = ch
		}
		if known && existing.InSpace && !present {
			if err := c.handleChannelRemoved(ctx, login, portal, true); err != nil {
				c.br.Log.Warn().Err(err).Str("portal_id", string(portal.ID)).Msg("Failed to reconcile removed channel")
			}
			continue
		}
		if (!known && present) || (known && existing.InSpace != present) {
			if err := c.Store.SetChannelInSpace(ctx, string(login.ID), string(portal.ID), present); err != nil {
				c.br.Log.Warn().Err(err).Msg("Failed to reconcile channel membership")
				continue
			}
			ch.InSpace = present
			state.channels[ch.PortalID] = ch
		}
	}
}

// lifecycleLoop applies space and logout work outside Matrix event handlers.
func (c *Connector) lifecycleLoop(ctx context.Context) {
	c.reconcileAll(ctx)
	cleanupTicker := time.NewTicker(lifecycleCleanupInterval)
	defer cleanupTicker.Stop()
	membershipTicker := time.NewTicker(lifecycleMembershipInterval)
	defer membershipTicker.Stop()
	channelTicker := time.NewTicker(lifecycleChannelInterval)
	defer channelTicker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-c.lifecycleWake:
			c.processDueSpaces(ctx)
			c.processCleanupJobs(ctx)
		case <-cleanupTicker.C:
			c.processCleanupJobs(ctx)
		case <-membershipTicker.C:
			c.reconcileSpaces(ctx)
		case <-channelTicker.C:
			c.reconcileChannels(ctx)
		}
	}
}

func (c *Connector) reconcileAll(ctx context.Context) {
	c.reconcileSpaces(ctx)
	c.reconcileChannels(ctx)
}

func (c *Connector) wakeLifecycle() {
	if c.lifecycleWake != nil {
		select {
		case c.lifecycleWake <- struct{}{}:
		default:
		}
	}
}
