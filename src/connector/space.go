package connector

import (
	"context"
	"time"

	"maunium.net/go/mautrix/bridgev2"
)

const personalSpaceCreateTimeout = 10 * time.Second

// ensurePersonalSpace creates the login's private filtering space when the
// feature is enabled. bridgev2 creates spaces lazily when the first portal is
// added, so the connector explicitly triggers creation on login and connect to
// make a fresh account visible in the user's room list immediately.
func (c *Connector) ensurePersonalSpace(ctx context.Context, login *bridgev2.UserLogin) {
	if login == nil || c.br == nil || !c.br.Config.PersonalFilteringSpaces {
		return
	}
	spaceCtx, cancel := context.WithTimeout(login.Log.WithContext(ctx), personalSpaceCreateTimeout)
	defer cancel()
	roomID, err := login.GetSpaceRoom(spaceCtx)
	if err != nil {
		login.Log.Warn().Err(err).Msg("Failed to create personal filtering space")
		return
	}
	if err := c.applyNetworkIconToSpace(spaceCtx, roomID); err != nil {
		login.Log.Warn().Err(err).Stringer("space_room_id", roomID).Msg("Failed to update network icon on personal space")
	}
	if c.Store != nil {
		if err := c.Store.EnsureSpace(spaceCtx, string(login.ID), string(roomID)); err != nil {
			login.Log.Warn().Err(err).Msg("Failed to record personal space lifecycle state")
		}
	}
}
