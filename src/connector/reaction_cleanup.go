package connector

import (
	"context"
	"time"

	"maunium.net/go/mautrix/id"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/messaging"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/reliability"
)

const (
	reactionCleanupMarkerTTL   = 10 * time.Minute
	reactionCleanupMarkerLimit = 1024
)

// failedReactionNeedsRedaction reports whether a terminal job outcome proves
// the Matrix reaction event was not delivered to XMPP and should be removed
// locally. Uncertain/abandoned sends may have reached XMPP, and reaction
// removals already redact their Matrix reaction.
func failedReactionNeedsRedaction(ev *messaging.Event, state reliability.JobState) bool {
	if ev == nil || ev.Kind != messaging.EventReactions || ev.ReactionRemove ||
		ev.MatrixEventID == "" || !ev.Chat.Valid() {
		return false
	}
	return state == reliability.JobDead || state == reliability.JobBlocked
}

func reactionCleanupTransactionID(account identity.JID, chat messaging.Chat, matrixEventID string) string {
	return identity.StableID("reaction-cleanup-redaction", account.Bare().String(), chat.PortalID(), matrixEventID)
}

func (c *XMPPClient) markReactionCleanup(eventID id.EventID) {
	if c == nil || eventID == "" {
		return
	}
	now := time.Now()
	c.reactionCleanupMu.Lock()
	defer c.reactionCleanupMu.Unlock()
	if c.reactionCleanup == nil {
		c.reactionCleanup = make(map[string]time.Time)
	}
	for key, markedAt := range c.reactionCleanup {
		if now.Sub(markedAt) > reactionCleanupMarkerTTL {
			delete(c.reactionCleanup, key)
		}
	}
	key := string(eventID)
	if _, exists := c.reactionCleanup[key]; !exists && len(c.reactionCleanup) >= reactionCleanupMarkerLimit {
		var oldestKey string
		var oldest time.Time
		for candidate, markedAt := range c.reactionCleanup {
			if oldestKey == "" || markedAt.Before(oldest) {
				oldestKey, oldest = candidate, markedAt
			}
		}
		if oldestKey != "" {
			delete(c.reactionCleanup, oldestKey)
		}
	}
	c.reactionCleanup[key] = now
}

func (c *XMPPClient) consumeReactionCleanup(eventID id.EventID) bool {
	if c == nil || eventID == "" {
		return false
	}
	now := time.Now()
	c.reactionCleanupMu.Lock()
	defer c.reactionCleanupMu.Unlock()
	for key, markedAt := range c.reactionCleanup {
		if now.Sub(markedAt) > reactionCleanupMarkerTTL {
			delete(c.reactionCleanup, key)
		}
	}
	key := string(eventID)
	_, ok := c.reactionCleanup[key]
	delete(c.reactionCleanup, key)
	return ok
}

// queueFailedReactionRedaction removes a failed reaction from Matrix without
// blocking the engine result loop. The cleanup is safe to call multiple times.
func (c *XMPPClient) queueFailedReactionRedaction(ev *messaging.Event) {
	if c == nil || ev == nil || ev.Kind != messaging.EventReactions || ev.ReactionRemove ||
		ev.MatrixEventID == "" || !ev.Chat.Valid() {
		return
	}
	c.markReactionCleanup(id.EventID(ev.MatrixEventID))
	copied := *ev
	c.enqueueSendTask(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		c.redactFailedReaction(ctx, &copied)
	})
}

func (c *XMPPClient) queueReactionRedactionForEvent(chat messaging.Chat, eventID string) {
	if c == nil || eventID == "" || !chat.Valid() {
		return
	}
	c.queueFailedReactionRedaction(&messaging.Event{
		Kind: messaging.EventReactions, Chat: chat, MatrixEventID: eventID,
	})
}

// redactFailedReaction removes only the failed Matrix reaction event. The
// matching reaction row is deleted first so bridgev2 does not interpret the
// echoed redaction as a user request to send a reaction removal to XMPP.
func (c *XMPPClient) redactFailedReaction(ctx context.Context, ev *messaging.Event) {
	if c == nil || ev == nil || c.UserLogin == nil || c.Main == nil || c.Main.br == nil ||
		c.Main.br.DB == nil || ev.Kind != messaging.EventReactions || ev.ReactionRemove ||
		ev.MatrixEventID == "" || !ev.Chat.Valid() {
		return
	}
	eventID := id.EventID(ev.MatrixEventID)
	c.markReactionCleanup(eventID)
	portal, err := c.Main.br.GetExistingPortalByKey(ctx, portalKey(c.UserLogin.ID, ev.Chat))
	if err != nil || portal == nil || portal.MXID == "" {
		if err != nil {
			c.UserLogin.Log.Debug().Err(err).Str("portal", ev.Chat.PortalID()).Msg("Cannot redact failed Matrix reaction: portal unavailable")
		}
		return
	}
	deleteReactionRow := func() error {
		if c.Main.br.DB.Reaction == nil {
			return nil
		}
		reaction, err := c.Main.br.DB.Reaction.GetByMXID(ctx, eventID)
		if err != nil {
			return err
		}
		if reaction == nil {
			return nil
		}
		return c.Main.br.DB.Reaction.Delete(ctx, reaction)
	}
	if err := deleteReactionRow(); err != nil {
		c.UserLogin.Log.Warn().Err(err).Str("matrix_event_id", ev.MatrixEventID).Msg("Failed to remove failed reaction row before redaction")
		return
	}
	txnID := reactionCleanupTransactionID(c.Account, ev.Chat, ev.MatrixEventID)
	if err := c.sendMatrixRedaction(ctx, portal.MXID, eventID, txnID); err != nil {
		c.UserLogin.Log.Warn().Err(err).Str("matrix_event_id", ev.MatrixEventID).Msg("Failed to redact failed Matrix reaction")
		return
	}
	// The reaction handler may still be upserting its row concurrently with a
	// very fast send failure. Delete any row that appeared after the first pass.
	if err := deleteReactionRow(); err != nil {
		c.UserLogin.Log.Debug().Err(err).Str("matrix_event_id", ev.MatrixEventID).Msg("Failed to recheck failed reaction row after redaction")
	}
	c.UserLogin.Log.Debug().Str("matrix_event_id", ev.MatrixEventID).Str("portal", ev.Chat.PortalID()).Msg("Redacted failed Matrix reaction")
}
