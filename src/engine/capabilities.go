package engine

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/capabilities"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/groups"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/xmpp/wire"
)

const capabilityLifetime = 24 * time.Hour

func (e *Engine) loadCapabilities(ctx context.Context) {
	store, ok := e.store.(CapabilityStore)
	if !ok {
		return
	}
	sets, err := store.LoadCapabilities(ctx, e.cfg.Account)
	if err != nil {
		e.log.Warn().Err(err).Msg("Failed to load cached XMPP capabilities")
		return
	}
	for _, set := range sets {
		e.caps.Put(set)
	}
}

// RoomCapability reports whether evidence exists for feature on this room. An
// unknown feature is never treated as supported.
func (e *Engine) RoomCapability(room identity.JID, feature capabilities.Feature) (supported, known bool) {
	return e.caps.Has(room.Bare().String(), feature)
}

func (e *Engine) discoverRoomCapabilities(ctx context.Context, room identity.JID) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	room = room.Bare()
	id := randomID("disco-room")
	resp, err := e.RequestIQ(ctx, xmppwire.BuildDiscoInfo(room.String(), id))
	if err != nil {
		return
	}
	features := xmppwire.DecodeDiscoFeatures(resp)
	hash, hasAvatar := xmppwire.DecodeRoomAvatarHash(resp)
	roomName, hasName := xmppwire.DecodeRoomInfoName(resp)
	if hasName {
		e.updateRoomName(ctx, room, roomName)
	}
	now := e.cfg.Now().UTC()
	set := capabilities.Set{
		Entity: room.String(), Features: features, Source: "disco#info", Observed: now,
		ExpiresAt: now.Add(capabilityLifetime),
	}
	e.caps.Put(set)
	if store, ok := e.store.(CapabilityStore); ok {
		if err := store.SaveCapabilities(ctx, e.cfg.Account, set); err != nil {
			e.log.Warn().Err(err).Str("entity", set.Entity).Msg("Failed to persist XMPP capabilities")
		}
	}
	e.reconcileMUCOccupantIDs(ctx, room)
	if set.Has(capabilities.MUCAvatar) {
		e.updateMUCAvatar(ctx, room, hash, hasAvatar)
	}
}

func (e *Engine) updateRoomName(ctx context.Context, room identity.JID, name string) {
	e.mu.Lock()
	state := e.rooms[room.String()]
	changed := state != nil && state.name != name
	if changed {
		state.name = name
	}
	e.mu.Unlock()
	if changed {
		if sink, ok := e.sink.(NameSink); ok {
			if err := sink.HandleMUCRoomName(ctx, room, name); err != nil {
				e.log.Warn().Err(err).Str("room", room.String()).Msg("Failed to forward room name")
			}
		}
	}
}

func (e *Engine) updateMUCAvatar(ctx context.Context, room identity.JID, hash string, present bool) {
	e.mu.Lock()
	state := e.rooms[room.String()]
	if state == nil {
		e.mu.Unlock()
		return
	}
	changed := state.avatarHash != hash
	if changed {
		state.avatarHash = hash
	}
	e.mu.Unlock()
	if !changed {
		return
	}
	sink, ok := e.sink.(AvatarSink)
	if !ok {
		return
	}
	if !present || hash == "" {
		if err := sink.HandleMUCAvatar(ctx, room, nil, "", true); err != nil {
			e.log.Warn().Err(err).Str("room", room.String()).Msg("Failed to clear room avatar")
		}
		return
	}
	resp, err := e.RequestIQ(ctx, xmppwire.BuildVCardGet(room.String(), randomID("vcard")))
	if err != nil {
		e.resetAvatarAttempt(room, hash)
		return
	}
	data, mime, err := xmppwire.DecodeVCardPhoto(resp)
	if err != nil || !xmppwire.ValidRoomAvatarHash(data, hash) {
		e.resetAvatarAttempt(room, hash)
		return
	}
	if err := sink.HandleMUCAvatar(ctx, room, data, mime, false); err != nil {
		e.log.Warn().Err(err).Str("room", room.String()).Msg("Failed to forward room avatar")
	}
}

func (e *Engine) resetAvatarAttempt(room identity.JID, failedHash string) {
	e.mu.Lock()
	if state := e.rooms[room.String()]; state != nil && state.avatarHash == failedHash {
		state.avatarHash = ""
	}
	e.mu.Unlock()
}

// SetMUCAvatar publishes the bridge account's room avatar. Only the MUC owner
// may publish, and only when the room advertised the avatar feature.
func (e *Engine) SetMUCAvatar(ctx context.Context, room identity.JID, data []byte, mimeType string) error {
	room = room.Bare()
	supported, known := e.RoomCapability(room, capabilities.MUCAvatar)
	if !known && e.isRoomJoined(room) {
		e.discoverRoomCapabilities(ctx, room)
		supported, known = e.RoomCapability(room, capabilities.MUCAvatar)
	}
	if !known || !supported {
		return errors.New("this room does not support avatars")
	}
	if err := xmppwire.ValidateAvatarImage(data, mimeType); err != nil {
		return err
	}
	e.mu.Lock()
	state := e.rooms[room.String()]
	owner := false
	if state != nil && state.joined {
		if self, ok := state.occupants[state.selfID]; ok {
			owner = self.Affiliation == groups.AffiliationOwner
		}
	}
	e.mu.Unlock()
	if !owner {
		return errors.New("only an XMPP room owner can change its avatar")
	}
	existing, _ := e.RequestIQ(ctx, xmppwire.BuildVCardGet(room.String(), randomID("vcard-get")))
	_, err := e.RequestIQ(ctx, xmppwire.BuildVCardPhotoSetPreserving(room.String(), randomID("vcard"), existing, data, mimeType))
	if err != nil {
		return fmt.Errorf("publish room avatar: %w", err)
	}
	return nil
}

// ClearMUCAvatar removes the room avatar with the same owner and capability
// checks as publishing one.
func (e *Engine) ClearMUCAvatar(ctx context.Context, room identity.JID) error {
	room = room.Bare()
	supported, known := e.RoomCapability(room, capabilities.MUCAvatar)
	if !known && e.isRoomJoined(room) {
		e.discoverRoomCapabilities(ctx, room)
		supported, known = e.RoomCapability(room, capabilities.MUCAvatar)
	}
	if !known || !supported {
		return errors.New("this room does not support avatars")
	}
	e.mu.Lock()
	state := e.rooms[room.String()]
	owner := false
	if state != nil && state.joined {
		if self, ok := state.occupants[state.selfID]; ok {
			owner = self.Affiliation == groups.AffiliationOwner
		}
	}
	e.mu.Unlock()
	if !owner {
		return errors.New("only an XMPP room owner can change its avatar")
	}
	existing, _ := e.RequestIQ(ctx, xmppwire.BuildVCardGet(room.String(), randomID("vcard-get")))
	_, err := e.RequestIQ(ctx, xmppwire.BuildVCardPhotoClearPreserving(room.String(), randomID("vcard"), existing))
	if err != nil {
		return fmt.Errorf("remove room avatar: %w", err)
	}
	return nil
}
