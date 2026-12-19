package engine

import (
	"context"
	"errors"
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

func (e *Engine) historySyncEnabled() bool {
	return e.cfg.HistorySync
}

func (e *Engine) syncHistorySession(ctx context.Context) {
	if !e.historySyncEnabled() || ctx.Err() != nil {
		return
	}
	bootstrapped := false
	if _, ok, err := e.store.GetCursor(ctx, e.cfg.Account, accountArchiveCursor); err == nil && ok {
		bootstrapped = true
	} else if err != nil {
		return
	}
	if bootstrapped {
		if err := e.catchUpAccountArchive(ctx, make(map[string]struct{})); err != nil && ctx.Err() == nil {
			e.log.Debug().Err(err).Msg("Account archive catch-up failed")
		}
	} else if _, ok := e.seedRecentChats(ctx); ok {
		bootstrapped = true
	}

	ticker := time.NewTicker(e.cfg.HistoryScanInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if !bootstrapped {
				if _, ok := e.seedRecentChats(ctx); ok {
					bootstrapped = true
				}
				continue
			}
			if err := e.catchUpAccountArchive(ctx, make(map[string]struct{})); err != nil && ctx.Err() == nil {
				e.log.Debug().Err(err).Msg("Periodic account archive catch-up failed")
			}
		}
	}
}

// seedRecentChats discovers the most recently contacted direct-chat users and
// imports a bounded tail for any of them that has no archive cursor yet. It
// reports whether an account archive position could be established, allowing
// subsequent periodic scans to run.
func (e *Engine) seedRecentChats(ctx context.Context) (map[string]struct{}, bool) {
	seeded := make(map[string]struct{})
	recent, newestID := e.discoverRecentChats(ctx)
	for _, candidate := range recent {
		if ctx.Err() != nil {
			return seeded, false
		}
		if _, err := e.ensureChatCursor(ctx, candidate.chat); err != nil {
			if !errors.Is(err, errNoArchiveCursor) {
				e.log.Debug().Err(err).Str("portal", candidate.chat.PortalID()).Msg("Could not check conversation archive position")
				return seeded, false
			}
		} else {
			continue
		}
		if err := e.seedChatTail(ctx, candidate.chat); err != nil {
			e.log.Debug().Err(err).Str("portal", candidate.chat.PortalID()).Msg("Failed to seed recent conversation history")
			return seeded, false
		}
		seeded[candidate.chat.PortalID()] = struct{}{}
	}

	if newestID == "" {
		return seeded, true
	}
	if err := e.store.SetCursor(ctx, e.cfg.Account, accountArchiveCursor, newestID); err != nil {
		e.log.Warn().Err(err).Msg("Failed to save initial account archive position")
		return seeded, false
	}
	return seeded, true
}

var errNoArchiveCursor = errors.New("no archive cursor")

func (e *Engine) ensureChatCursor(ctx context.Context, chat messaging.Chat) (string, error) {
	cursor, ok, err := e.store.GetCursor(ctx, e.cfg.Account, MAMCursorScope(chat))
	if err != nil {
		return "", err
	}
	if !ok || cursor == "" {
		return "", errNoArchiveCursor
	}
	return cursor, nil
}

// discoverRecentChats scans the account archive newest-first for direct peers
// with at least one message sent by the account. Roster entries alone are not
// enough: "contacted" means an actual conversation in the archive. It also
// returns the newest archive ID observed, which is the initial catch-up tail.
func (e *Engine) discoverRecentChats(ctx context.Context) ([]recentChat, string) {
	if e.cfg.HistoryRecentUsers <= 0 || e.cfg.HistoryInitialMessages <= 0 {
		return nil, ""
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
			return nil, newestID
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
				return nil, newestID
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
	return eligible, newestID
}

func (e *Engine) archiveChatKnown(ctx context.Context, chat messaging.Chat) (bool, error) {
	if _, err := e.ensureChatCursor(ctx, chat); err == nil {
		return true, nil
	} else if !errors.Is(err, errNoArchiveCursor) {
		return false, err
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
	pageSize := e.cfg.MAMPageSize
	if pageSize < limit {
		pageSize = limit
	}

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

	// pages is newest-page-first, while each page itself is chronological.
	// Select the newest limit records, then append the selected chunks oldest
	// page first so delivery preserves archive order.
	chunks := make([][]*messaging.Event, 0, len(pages))
	remaining := limit
	for _, page := range pages {
		if remaining <= 0 {
			break
		}
		take := min(remaining, len(page))
		chunks = append(chunks, page[len(page)-take:])
		remaining -= take
	}
	events := make([]*messaging.Event, 0, min(total, limit))
	for i := len(chunks) - 1; i >= 0; i-- {
		events = append(events, chunks[i]...)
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
	}
	return nil
}

// catchUpAccountArchive reads forward from the account's archive cursor. An
// established conversation receives every missed message; an unknown one is
// reduced to the configured initial window and then skipped for this pass.
func (e *Engine) catchUpAccountArchive(ctx context.Context, skip map[string]struct{}) error {
	cursor, ok, err := e.store.GetCursor(ctx, e.cfg.Account, accountArchiveCursor)
	if err != nil || !ok || cursor == "" {
		return err
	}
	for ctx.Err() == nil {
		events, result, err := e.fetchMAMQuery(ctx, nil, nil, cursor, e.cfg.MAMPageSize, true)
		if err != nil {
			return err
		}
		pageSeeds := make(map[string]messaging.Chat)
		pageCursors := make(map[string]string)
		for _, event := range events {
			if event == nil || event.Chat.Kind != messaging.ChatDirect || event.Chat.Peer.EqualBare(e.cfg.Account) {
				continue
			}
			chat := event.Chat
			portal := chat.PortalID()
			if _, skipped := skip[portal]; skipped {
				continue
			}
			known, err := e.archiveChatKnown(ctx, chat)
			if err != nil {
				return err
			}
			if !known {
				if _, pending := pageSeeds[portal]; !pending {
					pageSeeds[portal] = chat
				}
				continue
			}
			if event.ArchiveID != "" {
				pageCursors[portal] = event.ArchiveID
			}
			if err := e.acceptArchiveEvent(ctx, event); err != nil {
				return err
			}
		}
		for portal, chat := range pageSeeds {
			if err := e.seedChatTail(ctx, chat); err != nil {
				return err
			}
			skip[portal] = struct{}{}
		}
		for portal, value := range pageCursors {
			if value == "" {
				continue
			}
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
