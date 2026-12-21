package engine

import (
	"context"
	"time"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/messaging"
)

const (
	// accountArchiveCursor stores the forward position for the account-wide
	// archive scan. Per-conversation cursors remain separate so manual
	// backfill and automatic catch-up cannot overwrite each other.
	accountArchiveCursor = "sync:mam-account"
	maxDiscoveryPages    = 1000
)

// DirectChatPresence is optionally implemented by a Sink to tell the engine
// whether a direct conversation is already known to the bridge. A known
// conversation may receive every missed archive message; an unknown one is
// treated as new and only gets the configured initial-message window.
type DirectChatPresence interface {
	HasDirectChat(ctx context.Context, chat messaging.Chat) (bool, error)
}

type recentChat struct {
	chat        messaging.Chat
	hasOutbound bool
}

// accountArchiveCatchUpReady reports whether account-wide catch-up owns
// direct-chat recovery for this connection. Until its initial position exists,
// the older per-chat cursor sync still handles conversations that already have
// cursors, which also keeps upgrades and servers without a global archive
// working.
func (e *Engine) accountArchiveCatchUpReady(ctx context.Context) bool {
	if !e.cfg.HistorySync {
		return false
	}
	_, ok, err := e.store.GetCursor(ctx, e.cfg.Account, accountArchiveCursor)
	return err == nil && ok
}

func (e *Engine) syncHistorySession(ctx context.Context) {
	if !e.cfg.HistorySync || ctx.Err() != nil {
		return
	}
	bootstrapped := false
	if _, ok, err := e.store.GetCursor(ctx, e.cfg.Account, accountArchiveCursor); err != nil {
		return
	} else {
		bootstrapped = ok
	}
	if bootstrapped {
		if err := e.catchUpAccountArchive(ctx); err != nil && ctx.Err() == nil {
			e.log.Debug().Err(err).Msg("Account archive catch-up failed")
		}
	} else {
		bootstrapped = e.seedRecentChats(ctx)
	}

	ticker := time.NewTicker(e.cfg.HistoryScanInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if !bootstrapped {
				bootstrapped = e.seedRecentChats(ctx)
				continue
			}
			if err := e.catchUpAccountArchive(ctx); err != nil && ctx.Err() == nil {
				e.log.Debug().Err(err).Msg("Periodic account archive catch-up failed")
			}
		}
	}
}

// seedRecentChats discovers the most recently contacted direct-chat users and
// imports a bounded tail for any of them that has no archive cursor yet. It
// reports whether the account archive position was established.
func (e *Engine) seedRecentChats(ctx context.Context) bool {
	recent, newestID, err := e.discoverRecentChats(ctx)
	if err != nil {
		e.log.Debug().Err(err).Msg("Failed to discover recent conversations in archive")
		return false
	}
	for _, candidate := range recent {
		if ctx.Err() != nil {
			return false
		}
		hasCursor, err := e.hasChatCursor(ctx, candidate.chat)
		if err != nil {
			e.log.Debug().Err(err).Str("portal", candidate.chat.PortalID()).Msg("Could not check conversation archive position")
			return false
		}
		if hasCursor {
			continue
		}
		if err := e.seedChatTail(ctx, candidate.chat); err != nil {
			e.log.Debug().Err(err).Str("portal", candidate.chat.PortalID()).Msg("Failed to seed recent conversation history")
			return false
		}
	}

	if newestID == "" {
		return true
	}
	if err := e.store.SetCursor(ctx, e.cfg.Account, accountArchiveCursor, newestID); err != nil {
		e.log.Warn().Err(err).Msg("Failed to save initial account archive position")
		return false
	}
	return true
}

func (e *Engine) hasChatCursor(ctx context.Context, chat messaging.Chat) (bool, error) {
	cursor, ok, err := e.store.GetCursor(ctx, e.cfg.Account, MAMCursorScope(chat))
	return ok && cursor != "", err
}

// discoverRecentChats scans the account archive newest-first for direct peers
// with at least one message sent by the account. Roster entries alone are not
// enough: "contacted" means an actual conversation in the archive. It also
// returns the newest archive ID observed, which is the initial catch-up tail.
func (e *Engine) discoverRecentChats(ctx context.Context) ([]recentChat, string, error) {
	if e.cfg.HistoryRecentUsers <= 0 || e.cfg.HistoryInitialMessages <= 0 {
		return nil, "", nil
	}
	before := ""
	newestID := ""
	seen := make(map[string]int)
	var candidates []recentChat
	found := 0
	for page := 0; page < maxDiscoveryPages && ctx.Err() == nil; page++ {
		events, result, err := e.fetchMAMQuery(ctx, nil, &before, "", e.cfg.MAMPageSize, true)
		if err != nil {
			if ctx.Err() == nil {
				e.log.Debug().Err(err).Msg("Global archive discovery failed")
			}
			return nil, "", err
		}
		if newestID == "" {
			newestID = result.Last
		}
		// A MAM page is chronological. Walk it backwards so candidates are
		// ordered by their most recent contact rather than the oldest event in
		// the newest page.
		for i := len(events) - 1; i >= 0; i-- {
			event := events[i]
			if event == nil || event.Chat.Kind != messaging.ChatDirect || event.Chat.Peer.EqualBare(e.cfg.Account) {
				continue
			}
			if event.Kind != messaging.EventMessage {
				continue
			}
			// The archive can contain messages from blocked users if the local
			// block list changed after they were stored. They must never become
			// automatic portal candidates.
			blocked, blockErr := e.IsBlocked(ctx, event.Chat.Peer)
			if blockErr != nil {
				return nil, "", blockErr
			}
			if blocked {
				continue
			}
			peer := event.Chat.Peer.Bare().String()
			idx, ok := seen[peer]
			if !ok {
				idx = len(candidates)
				seen[peer] = idx
				candidates = append(candidates, recentChat{chat: messaging.DirectChat(event.Chat.Peer)})
			}
			if candidates[idx].hasOutbound {
				continue
			}
			if !event.Sender.IsZero() && event.Sender.EqualBare(e.cfg.Account) {
				candidates[idx].hasOutbound = true
				found++
			}
		}
		if found >= e.cfg.HistoryRecentUsers {
			break
		}
		if result.Complete || result.First == "" || result.First == before {
			break
		}
		before = result.First
	}

	eligible := make([]recentChat, 0, min(found, e.cfg.HistoryRecentUsers))
	for _, candidate := range candidates {
		if candidate.hasOutbound {
			eligible = append(eligible, candidate)
			if len(eligible) >= e.cfg.HistoryRecentUsers {
				break
			}
		}
	}
	return eligible, newestID, nil
}

func (e *Engine) archiveChatKnown(ctx context.Context, chat messaging.Chat) (bool, error) {
	if hasCursor, err := e.hasChatCursor(ctx, chat); err != nil || hasCursor {
		return hasCursor, err
	}
	if presence, ok := e.sink.(DirectChatPresence); ok {
		return presence.HasDirectChat(ctx, chat)
	}
	return false, nil
}

// seedChatTail fetches at most the configured number of latest ordinary
// messages and delivers them in chronological order. The per-chat cursor is
// only advanced after every event has been persisted (or accepted by the
// durable inbox), so a crash or sink failure retries the whole bounded window.
func (e *Engine) seedChatTail(ctx context.Context, chat messaging.Chat) error {
	limit := e.cfg.HistoryInitialMessages
	pageSize := max(e.cfg.MAMPageSize, limit)
	before := ""
	newestID := ""
	var pages [][]*messaging.Event
	total := 0
	for ctx.Err() == nil {
		events, result, err := e.fetchMAMQuery(ctx, &chat, &before, "", pageSize, true)
		if err != nil {
			return err
		}
		if newestID == "" {
			newestID = result.Last
		}
		ordinary := make([]*messaging.Event, 0, len(events))
		for _, event := range events {
			if event != nil && event.Kind == messaging.EventMessage && event.RemoteID != "" {
				ordinary = append(ordinary, event)
			}
		}
		if len(ordinary) > 0 {
			pages = append(pages, ordinary)
			total += len(ordinary)
		}
		if total >= limit || result.Complete || result.First == "" || result.First == before {
			break
		}
		before = result.First
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	// pages is newest-page-first; each page is chronological. Reverse the pages
	// and trim only the oldest excess so delivery preserves archive order.
	events := make([]*messaging.Event, 0, total)
	for i := len(pages) - 1; i >= 0; i-- {
		events = append(events, pages[i]...)
	}
	if len(events) > limit {
		events = events[len(events)-limit:]
	}
	for _, event := range events {
		if err := e.acceptArchiveEvent(ctx, event); err != nil {
			return err
		}
	}
	if newestID != "" {
		if err := e.store.SetCursor(ctx, e.cfg.Account, MAMCursorScope(chat), newestID); err != nil {
			return err
		}
	}
	return nil
}

// acceptArchiveEvent persists and delivers an event obtained from a captured
// MAM query. It mirrors the post-capture path used by live stanzas.
func (e *Engine) acceptArchiveEvent(ctx context.Context, event *messaging.Event) error {
	if event == nil {
		return nil
	}
	if event.OriginID != "" {
		suppressed, err := e.store.IsBridgeOrigin(ctx, e.cfg.Account, event.Chat.PortalID(), event.OriginID)
		if err != nil {
			return err
		}
		if suppressed {
			e.recordSuppressedEchoAliases(ctx, event)
			return nil
		}
	}
	if event.RemoteID == "" {
		event.RemoteID = assignRemoteID(event)
	}
	_, inserted, err := e.persistInbound(ctx, event)
	if err != nil {
		return err
	}
	if !inserted {
		return nil
	}
	if err := e.deliverEvent(ctx, event); err != nil {
		e.log.Warn().Err(err).Str("portal", event.Chat.PortalID()).Msg("Archived event delivery deferred")
		e.scheduleInboxRetry(inboxID(event), 1, err)
		// Do not advance the archive cursor past an event that has not reached
		// Matrix. The retry worker delivers this row; the next sync pass then
		// sees the durable row and can continue in order.
		return err
	}
	return nil
}

// catchUpAccountArchive reads forward from the account's archive cursor. An
// established conversation receives every missed message; an unknown one is
// reduced to the configured initial window and skipped for the rest of this
// pass.
func (e *Engine) catchUpAccountArchive(ctx context.Context) error {
	cursor, ok, err := e.store.GetCursor(ctx, e.cfg.Account, accountArchiveCursor)
	if err != nil || !ok || cursor == "" {
		return err
	}
	newChats := make(map[string]struct{})
	for ctx.Err() == nil {
		events, result, err := e.fetchMAMQuery(ctx, nil, nil, cursor, e.cfg.MAMPageSize, true)
		if err != nil {
			return err
		}
		pageCursors := make(map[string]string)
		for _, event := range events {
			if event == nil || event.Chat.Kind != messaging.ChatDirect || event.Chat.Peer.EqualBare(e.cfg.Account) {
				continue
			}
			chat := event.Chat
			portal := chat.PortalID()
			if _, skipped := newChats[portal]; skipped {
				continue
			}
			known, err := e.archiveChatKnown(ctx, chat)
			if err != nil {
				return err
			}
			if !known {
				if err := e.seedChatTail(ctx, chat); err != nil {
					return err
				}
				newChats[portal] = struct{}{}
				continue
			}
			if event.ArchiveID != "" {
				pageCursors[portal] = event.ArchiveID
			}
			if err := e.acceptArchiveEvent(ctx, event); err != nil {
				return err
			}
		}
		for portal, value := range pageCursors {
			if err := e.store.SetCursor(ctx, e.cfg.Account, "mam:"+portal, value); err != nil {
				return err
			}
		}
		if result.Last == "" || result.Last == cursor {
			return nil
		}
		cursor = result.Last
		if err := e.store.SetCursor(ctx, e.cfg.Account, accountArchiveCursor, cursor); err != nil {
			return err
		}
		if result.Complete {
			return nil
		}
	}
	return ctx.Err()
}
