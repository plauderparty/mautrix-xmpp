package engine

import (
	"context"
	"strings"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/messaging"
)

const maxArchiveSyncPages = 20

func chatFromCursorScope(scope string) (messaging.Chat, bool) {
	portalID, ok := strings.CutPrefix(scope, "mam:")
	if !ok {
		return messaging.Chat{}, false
	}
	kind, peer, ok := strings.Cut(portalID, ":")
	if !ok {
		return messaging.Chat{}, false
	}
	jid, err := identity.ParseJID(peer)
	if err != nil || jid.Local == "" || !jid.IsBare() {
		return messaging.Chat{}, false
	}
	switch kind {
	case "dm":
		return messaging.DirectChat(jid), true
	case "muc":
		return messaging.GroupChat(jid), true
	default:
		return messaging.Chat{}, false
	}
}

// startAllArchiveSyncs catches up direct chats whose archive cursor exists.
// MUC chats are started when their self-presence confirms the join.
func (e *Engine) startAllArchiveSyncs(ctx context.Context) {
	cursors, err := e.store.ListCursors(ctx, e.cfg.Account)
	if err != nil {
		e.log.Warn().Err(err).Msg("Failed to list archive cursors for catch-up")
		return
	}
	for _, cursor := range cursors {
		chat, ok := chatFromCursorScope(cursor.Scope)
		if !ok || chat.Kind != messaging.ChatDirect {
			continue
		}
		e.startArchiveSync(ctx, chat)
	}
}

func (e *Engine) startArchiveSync(ctx context.Context, chat messaging.Chat) {
	scope := MAMCursorScope(chat)
	if _, ok, err := e.store.GetCursor(ctx, e.cfg.Account, scope); err != nil || !ok {
		return
	}
	e.syncMu.Lock()
	if _, running := e.syncing[scope]; running {
		e.syncMu.Unlock()
		return
	}
	e.syncing[scope] = struct{}{}
	e.syncMu.Unlock()
	go func() {
		defer func() {
			e.syncMu.Lock()
			delete(e.syncing, scope)
			e.syncMu.Unlock()
		}()
		e.syncChat(ctx, chat)
	}()
}

func (e *Engine) syncChat(ctx context.Context, chat messaging.Chat) {
	scope := MAMCursorScope(chat)
	for page := 0; page < maxArchiveSyncPages && ctx.Err() == nil; page++ {
		cursor, ok, err := e.store.GetCursor(ctx, e.cfg.Account, scope)
		if err != nil || !ok || cursor == "" {
			return
		}
		res, err := e.FetchMAM(ctx, chat, cursor)
		if err != nil {
			if ctx.Err() == nil {
				e.log.Debug().Err(err).Str("scope", scope).Msg("Archive catch-up page failed")
			}
			return
		}
		if res.Last == "" || res.Last == cursor || res.Complete {
			return
		}
	}
}
