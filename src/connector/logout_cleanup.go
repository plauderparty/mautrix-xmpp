package connector

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/id"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/store"
)

type cleanupChannel struct {
	PortalID      string `json:"portal_id"`
	Receiver      string `json:"receiver"`
	RoomID        string `json:"room_id,omitempty"`
	PortalDeleted bool   `json:"portal_deleted,omitempty"`
	RoomDeleted   bool   `json:"room_deleted,omitempty"`
	Shared        bool   `json:"shared,omitempty"`
}

type cleanupPayload struct {
	LifecycleID  string           `json:"lifecycle_id,omitempty"`
	Channels     []cleanupChannel `json:"channels,omitempty"`
	SpaceRoom    string           `json:"space_room,omitempty"`
	SpaceDeleted bool             `json:"space_deleted,omitempty"`
}

func randomConnectorToken(prefix string) string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return fmt.Sprintf("%s-%d", prefix, time.Now().UnixNano())
	}
	return prefix + "-" + hex.EncodeToString(b[:])
}

// enqueueLogoutCleanup snapshots the Matrix rooms to delete after bridgev2
// removes the login. It performs no XMPP operations and stores no credentials.
func (c *XMPPClient) enqueueLogoutCleanup(ctx context.Context) error {
	if c == nil || c.Main == nil || c.Main.Store == nil || c.Main.br == nil || c.UserLogin == nil {
		return nil
	}
	payload := cleanupPayload{}
	if meta, ok := c.UserLogin.Metadata.(*UserLoginMetadata); ok && meta != nil {
		payload.LifecycleID = meta.LifecycleID
	}
	if portals, err := c.Main.br.GetAllPortals(ctx); err == nil {
		for _, portal := range portals {
			if portal.Receiver != c.UserLogin.ID {
				continue
			}
			payload.Channels = append(payload.Channels, cleanupChannel{
				PortalID: string(portal.ID), Receiver: string(portal.Receiver), RoomID: string(portal.MXID),
			})
		}
	} else {
		return fmt.Errorf("list portals for logout cleanup: %w", err)
	}
	if c.UserLogin.SpaceRoom != "" {
		payload.SpaceRoom = string(c.UserLogin.SpaceRoom)
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("encode logout cleanup: %w", err)
	}
	job := store.CleanupJob{
		ID: randomConnectorToken("logout"), LoginID: string(c.UserLogin.ID),
		Payload: raw, NextAttempt: time.Now().UTC(),
	}
	if err := c.Main.Store.EnqueueCleanupJob(ctx, job); err != nil {
		return err
	}
	if err := c.Main.decisions.clearAccount(ctx, c.UserLogin.User, c.Account.Bare().String()); err != nil {
		return fmt.Errorf("delete pending account decisions: %w", err)
	}
	c.Main.wakeLifecycle()
	return nil
}

func (c *Connector) processCleanupJobs(ctx context.Context) {
	if c.Store == nil || c.br == nil {
		return
	}
	jobs, err := c.Store.ClaimCleanupJobs(ctx, time.Now().UTC(), 4)
	if err != nil {
		c.br.Log.Warn().Err(err).Msg("Failed to claim logout cleanup jobs")
		return
	}
	for i := range jobs {
		// bridgev2 deletes the login immediately after LogoutRemote returns.
		// Waiting for that deletion prevents a queued Matrix event from
		// recreating a portal between database deletion and room deletion.
		if login := c.loginByID(jobs[i].LoginID); login != nil && loginIsPurging(login) && time.Since(jobs[i].CreatedAt) < 30*time.Second {
			jobs[i].NextAttempt = time.Now().UTC().Add(time.Second)
			jobs[i].LeaseUntil = time.Time{}
			if err := c.Store.UpdateCleanupJob(ctx, jobs[i]); err != nil {
				c.br.Log.Warn().Err(err).Str("job_id", jobs[i].ID).Msg("Failed to defer logout cleanup until login deletion")
			}
			continue
		}
		c.processCleanupJob(ctx, jobs[i])
	}
}

func (c *Connector) processCleanupJob(ctx context.Context, job store.CleanupJob) {
	var payload cleanupPayload
	if err := json.Unmarshal(job.Payload, &payload); err != nil {
		c.br.Log.Error().Err(err).Str("job_id", job.ID).Msg("Dropping undecodable logout cleanup job")
		_ = c.Store.DeleteCleanupJob(ctx, job.ID)
		return
	}
	jobCtx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	replaced := c.cleanupLoginReplaced(job.LoginID, payload.LifecycleID)
	var retryErr error
	noteErr := func(err error) {
		if err != nil && retryErr == nil {
			retryErr = err
		}
	}

	for i := range payload.Channels {
		ch := &payload.Channels[i]
		if ch.Shared || ch.RoomDeleted {
			continue
		}
		key := networkid.PortalKey{ID: networkid.PortalID(ch.PortalID), Receiver: networkid.UserLoginID(ch.Receiver)}
		if replaced {
			portal, err := c.br.GetExistingPortalByKey(jobCtx, key)
			if err != nil {
				noteErr(fmt.Errorf("find replacement portal %s: %w", ch.PortalID, err))
				continue
			}
			if portal != nil && string(portal.MXID) == ch.RoomID {
				// A new login for the same account reused the portal key and
				// room. Preserve it rather than applying stale logout deletion.
				ch.Shared, ch.PortalDeleted, ch.RoomDeleted = true, true, true
				continue
			}
			if ch.RoomID != "" {
				if err := c.deleteMatrixRoom(jobCtx, ch.RoomID); err != nil {
					noteErr(fmt.Errorf("delete old Matrix room %s: %w", ch.RoomID, err))
					continue
				}
			}
			// Do not delete a portal row that may now belong to the new login.
			ch.PortalDeleted, ch.RoomDeleted = true, true
			c.saveCleanupProgress(jobCtx, job, &payload)
			continue
		}
		if !ch.PortalDeleted {
			portal, err := c.br.GetExistingPortalByKey(jobCtx, key)
			if err != nil {
				noteErr(fmt.Errorf("find portal %s: %w", ch.PortalID, err))
				continue
			}
			if portal == nil {
				ch.PortalDeleted = true
			} else {
				logins, err := c.br.GetUserLoginsInPortal(jobCtx, key)
				if err != nil {
					noteErr(fmt.Errorf("check shared portal %s: %w", ch.PortalID, err))
					continue
				}
				shared := false
				for _, login := range logins {
					if string(login.ID) != job.LoginID {
						shared = true
						break
					}
				}
				if shared {
					ch.Shared = true
					c.br.Log.Info().Str("portal_id", ch.PortalID).Msg("Leaving a channel shared with another login intact during logout")
					continue
				}
				if err := portal.Delete(jobCtx); err != nil {
					noteErr(fmt.Errorf("delete portal %s from database: %w", ch.PortalID, err))
					continue
				}
				ch.PortalDeleted = true
				if ch.RoomID == "" {
					ch.RoomID = string(portal.MXID)
				}
			}
		}
		if ch.RoomID != "" {
			if err := c.deleteMatrixRoom(jobCtx, ch.RoomID); err != nil {
				noteErr(fmt.Errorf("delete Matrix room %s: %w", ch.RoomID, err))
				continue
			}
		}
		ch.RoomDeleted = true
		c.saveCleanupProgress(jobCtx, job, &payload)
	}

	if payload.SpaceRoom != "" && !payload.SpaceDeleted {
		if replaced && c.cleanupSpaceReused(job.LoginID, payload.SpaceRoom) {
			payload.SpaceDeleted = true
		} else if err := c.deleteMatrixRoom(jobCtx, payload.SpaceRoom); err != nil {
			noteErr(fmt.Errorf("delete personal space %s: %w", payload.SpaceRoom, err))
		} else {
			payload.SpaceDeleted = true
		}
		c.saveCleanupProgress(jobCtx, job, &payload)
	}

	if retryErr != nil {
		job.Attempts++
		delay := time.Second << min(job.Attempts-1, 8)
		if delay > 5*time.Minute {
			delay = 5 * time.Minute
		}
		job.NextAttempt = time.Now().UTC().Add(delay)
		job.LeaseUntil = time.Time{}
		job.LastError = retryErr.Error()
		if raw, err := json.Marshal(payload); err == nil {
			job.Payload = raw
		}
		if err := c.Store.UpdateCleanupJob(jobCtx, job); err != nil {
			c.br.Log.Warn().Err(err).Str("job_id", job.ID).Msg("Failed to persist logout cleanup retry")
		} else {
			c.br.Log.Warn().Err(retryErr).Str("job_id", job.ID).Int("attempt", job.Attempts).Msg("Logout cleanup incomplete; will retry")
		}
		return
	}
	if err := c.Store.DeleteCleanupJob(jobCtx, job.ID); err != nil {
		c.br.Log.Warn().Err(err).Str("job_id", job.ID).Msg("Failed to remove completed logout cleanup job")
	}
}

func (c *Connector) cleanupLoginReplaced(loginID, lifecycleID string) bool {
	if lifecycleID == "" {
		return false
	}
	login := c.loginByID(loginID)
	if login == nil || loginIsPurging(login) {
		return false
	}
	meta, _ := login.Metadata.(*UserLoginMetadata)
	return meta != nil && meta.LifecycleID != "" && meta.LifecycleID != lifecycleID
}

func (c *Connector) cleanupSpaceReused(loginID, spaceRoom string) bool {
	login := c.loginByID(loginID)
	return login != nil && string(login.SpaceRoom) == spaceRoom
}

func (c *Connector) saveCleanupProgress(ctx context.Context, job store.CleanupJob, payload *cleanupPayload) {
	raw, err := json.Marshal(payload)
	if err != nil {
		return
	}
	job.Payload = raw
	if err := c.Store.UpdateCleanupJob(ctx, job); err != nil {
		c.br.Log.Warn().Err(err).Str("job_id", job.ID).Msg("Failed to save logout cleanup progress")
	}
}

func (c *Connector) deleteMatrixRoom(ctx context.Context, roomID string) error {
	err := c.br.Bot.DeleteRoom(ctx, id.RoomID(roomID), false)
	if err == nil || errors.Is(err, mautrix.MNotFound) {
		return nil
	}
	if errors.Is(err, mautrix.MForbidden) {
		c.br.Log.Warn().Str("room_id", roomID).Msg("Bot lacks permission to delete Matrix room; dropping cleanup instead of retrying forever")
		return nil
	}
	return err
}
