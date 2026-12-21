package connector

import (
	"context"
	"errors"
	"time"

	"github.com/rs/zerolog"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/messaging"
)

func (c *Connector) queueDirectPortalRepair() {
	if c == nil {
		return
	}
	signalWake(c.directRepairWake)
}

func (c *Connector) directRepairLoop(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-c.directRepairWake:
		}
		c.repairExistingDirectPortals(ctx)
	}
}

// repairExistingDirectPortals queues one idempotent metadata/member sync for
// every existing direct portal. It runs on startup/login load so rooms created
// before the direct-chat member and avatar fixes are reconciled without
// changing message request state, blocks, encryption, or timeline content.
func (c *Connector) repairExistingDirectPortals(ctx context.Context) {
	if c == nil || c.br == nil || c.br.DB == nil || c.br.DB.Portal == nil {
		return
	}
	portals, err := c.br.DB.Portal.GetAllWithMXID(ctx)
	if err != nil {
		if ctx.Err() == nil {
			c.br.Log.Warn().Err(err).Msg("Failed to list direct portals for repair")
		}
		return
	}
	for _, row := range portals {
		if ctx.Err() != nil {
			return
		}
		if row == nil || row.MXID == "" || row.Receiver == "" {
			continue
		}
		portal, err := c.br.GetExistingPortalByKey(ctx, row.PortalKey)
		if err != nil {
			if ctx.Err() == nil {
				c.br.Log.Warn().Err(err).
					Str("portal_id", string(row.ID)).
					Msg("Failed to load direct portal for repair")
			}
			continue
		}
		c.repairExistingDirectPortal(ctx, portal)
	}
}

func (c *Connector) repairExistingDirectPortal(ctx context.Context, portal *bridgev2.Portal) {
	if c == nil || c.br == nil || portal == nil || portal.MXID == "" || portal.Receiver == "" {
		return
	}
	login := c.br.GetCachedUserLoginByID(portal.Receiver)
	if login == nil || login.User == nil {
		return
	}
	client, ok := login.Client.(*XMPPClient)
	if !ok || client == nil || client.purging.Load() || client.Main != c {
		return
	}
	chat, err := parsePortalID(portal.ID)
	if err != nil || (chat.Kind != messaging.ChatDirect && chat.Kind != messaging.ChatPM) {
		return
	}
	if portal.RoomType != database.RoomTypeDM && portal.RoomType != "" {
		return
	}
	info := client.directPortalRepairInfo(ctx, portal, chat)
	if info == nil {
		return
	}
	client.queueChatInfoChange(portal.PortalKey, info, "direct_portal_repair")
}

func (c *XMPPClient) directPortalRepairInfo(ctx context.Context, portal *bridgev2.Portal, chat messaging.Chat) *bridgev2.ChatInfo {
	if c == nil || portal == nil || c.Main == nil || c.Main.br == nil || !chat.Valid() {
		return nil
	}
	members := c.directChatMembers(chat)
	members.ExcludeChangesFromTimeline = true
	dm := databaseRoomTypeDM()
	info := &bridgev2.ChatInfo{
		Members: members,
		Type:    &dm,
	}
	customName := false
	if meta, ok := portal.Metadata.(*PortalMetadata); ok && meta != nil {
		customName = meta.CustomName
	}
	if chat.Kind == messaging.ChatDirect {
		name, topic, err := c.directChatDisplay(ctx, chat.Peer)
		if err != nil {
			c.Main.br.Log.Warn().Err(err).
				Str("portal_id", string(portal.ID)).
				Msg("Failed to load direct chat display name during repair")
		} else {
			info.Topic = &topic
			if !customName {
				info.Name = &name
			}
		}
		info.Avatar = c.directChatAvatar(ctx, chat.Peer)
	} else if !customName {
		name := chat.Peer.String()
		info.Name = &name
	}
	includeAvatar := info.Avatar != nil || portal.AvatarMXC != "" || portal.AvatarID != ""
	info.ExtraUpdates = c.Main.directPortalExtraUpdates(includeAvatar)
	return info
}

// directPortalExtraUpdates serializes Matrix-state reconciliation with normal
// portal updates. It repairs cached avatar state drift and guarantees the
// bridge bot is listed as a functional member.
func (c *Connector) directPortalExtraUpdates(reconcileAvatar bool) bridgev2.ExtraUpdater[*bridgev2.Portal] {
	updaters := make([]bridgev2.ExtraUpdater[*bridgev2.Portal], 0, 2)
	if reconcileAvatar {
		updaters = append(updaters, c.reconcileDirectRoomAvatar)
	}
	updaters = append(updaters, c.ensureDirectFunctionalMember)
	return bridgev2.MergeExtraUpdaters(updaters...)
}

var errMatrixRoomStateUnsupported = errors.New("matrix connector cannot read arbitrary room state")

func (c *Connector) matrixRoomState(ctx context.Context, roomID id.RoomID, eventType event.Type, stateKey string) (*event.Event, error) {
	if c == nil || c.br == nil || c.br.Matrix == nil || roomID == "" {
		return nil, errors.New("matrix connector is unavailable")
	}
	getter, ok := c.br.Matrix.(bridgev2.MatrixConnectorWithArbitraryRoomState)
	if !ok {
		return nil, errMatrixRoomStateUnsupported
	}
	return getter.GetStateEvent(ctx, roomID, eventType, stateKey)
}

func roomAvatarURL(evt *event.Event) (id.ContentURIString, bool) {
	if evt == nil {
		return "", true
	}
	content, ok := evt.Content.Parsed.(*event.RoomAvatarEventContent)
	if !ok {
		if err := evt.Content.ParseRaw(event.StateRoomAvatar); err != nil {
			return "", false
		}
		content, ok = evt.Content.Parsed.(*event.RoomAvatarEventContent)
	}
	if !ok || content == nil {
		return "", false
	}
	return content.URL, true
}

// reconcileDirectRoomAvatar checks the actual Matrix room state rather than
// trusting only the cached portal AvatarSet flag. This repairs rooms whose
// state was missing or changed outside the bridge without rewriting it when it
// already matches.
func (c *Connector) reconcileDirectRoomAvatar(ctx context.Context, portal *bridgev2.Portal) bool {
	if c == nil || c.br == nil || portal == nil || portal.MXID == "" {
		return false
	}
	evt, err := c.matrixRoomState(ctx, portal.MXID, event.StateRoomAvatar, "")
	if err != nil {
		if errors.Is(err, errMatrixRoomStateUnsupported) {
			return false
		}
		if !errors.Is(err, mautrix.MNotFound) {
			c.br.Log.Warn().Err(err).
				Stringer("portal_room_id", portal.MXID).
				Msg("Failed to read direct room avatar state")
			return false
		}
		evt = nil
	}
	current, ok := roomAvatarURL(evt)
	if !ok {
		c.br.Log.Warn().
			Stringer("portal_room_id", portal.MXID).
			Msg("Ignoring malformed direct room avatar state")
		return false
	}
	desired := portal.AvatarMXC
	if current == desired {
		if !portal.AvatarSet {
			portal.AvatarSet = true
			return true
		}
		return false
	}
	if c.br.Bot == nil {
		return false
	}
	_, err = c.br.Bot.SendState(ctx, portal.MXID, event.StateRoomAvatar, "", &event.Content{
		Parsed: &event.RoomAvatarEventContent{URL: desired},
	}, time.Now().UTC())
	if err != nil {
		if ctx.Err() == nil {
			c.br.Log.Warn().Err(err).
				Stringer("portal_room_id", portal.MXID).
				Msg("Failed to reconcile direct room avatar state")
		}
		return false
	}
	portal.AvatarSet = true
	return true
}

// ensureDirectFunctionalMember keeps the bridge bot in the room's functional
// member list so clients hide it from DM membership and avatars. Existing
// entries are preserved; a malformed or unreadable state event is never
// overwritten.
func (c *Connector) ensureDirectFunctionalMember(ctx context.Context, portal *bridgev2.Portal) bool {
	if c == nil || c.br == nil || c.br.Bot == nil || portal == nil || portal.MXID == "" {
		return false
	}
	evt, err := c.matrixRoomState(ctx, portal.MXID, event.StateElementFunctionalMembers, "")
	if err != nil {
		if !errors.Is(err, mautrix.MNotFound) {
			if !errors.Is(err, errMatrixRoomStateUnsupported) {
				zerolog.Ctx(ctx).Debug().Err(err).
					Stringer("portal_room_id", portal.MXID).
					Msg("Failed to read direct room functional members")
			}
			return false
		}
		evt = nil
	}
	content := &event.ElementFunctionalMembersContent{}
	if evt != nil {
		parsed, ok := evt.Content.Parsed.(*event.ElementFunctionalMembersContent)
		if !ok {
			if err := evt.Content.ParseRaw(event.StateElementFunctionalMembers); err != nil {
				c.br.Log.Warn().Err(err).
					Stringer("portal_room_id", portal.MXID).
					Msg("Ignoring malformed direct room functional members state")
				return false
			}
			parsed, ok = evt.Content.Parsed.(*event.ElementFunctionalMembersContent)
		}
		if !ok || parsed == nil {
			c.br.Log.Warn().
				Stringer("portal_room_id", portal.MXID).
				Msg("Ignoring malformed direct room functional members state")
			return false
		}
		content.ServiceMembers = append([]id.UserID(nil), parsed.ServiceMembers...)
	}
	if !content.Add(c.br.Bot.GetMXID()) {
		return false
	}
	_, err = c.br.Bot.SendState(ctx, portal.MXID, event.StateElementFunctionalMembers, "", &event.Content{
		Parsed: content,
	}, time.Now().UTC())
	if err != nil {
		if ctx.Err() == nil {
			c.br.Log.Warn().Err(err).
				Stringer("portal_room_id", portal.MXID).
				Msg("Failed to update direct room functional members")
		}
		return false
	}
	return true
}
