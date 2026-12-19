package connector

import (
	"context"
	"sort"

	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/networkid"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/engine"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/messaging"
)

var (
	_ bridgev2.BackfillingNetworkAPI = (*XMPPClient)(nil)
	_ engine.DirectChatPresence      = (*XMPPClient)(nil)
)

// FetchMessages implements bounded MAM history pagination. Only ordinary
// messages are returned as backfill entries; archived edits/reactions are not
// attached to their targets here. Live messages keep their full conversion.
func (c *XMPPClient) FetchMessages(ctx context.Context, params bridgev2.FetchMessagesParams) (*bridgev2.FetchMessagesResponse, error) {
	empty := &bridgev2.FetchMessagesResponse{}
	if c.Engine == nil || !c.loggedIn.Load() || c.Main.Config.BackfillCount == 0 {
		return empty, nil
	}
	chat, err := parsePortalID(params.Portal.ID)
	if err != nil {
		return nil, err
	}
	scope := engine.MAMCursorScope(chat)
	_, hasCursor, err := c.Main.Store.GetCursor(ctx, c.Account, scope)
	if err != nil {
		return nil, err
	}

	var before *string
	after := ""
	if params.Forward {
		after = string(params.Cursor)
		if after == "" && hasCursor {
			cursor, _, _ := c.Main.Store.GetCursor(ctx, c.Account, scope)
			after = cursor
		}
		if after == "" {
			return empty, nil
		}
	} else {
		if params.Cursor != "" {
			cursor := string(params.Cursor)
			before = &cursor
		} else if params.AnchorMessage != nil && hasCursor {
			// The bridge's cursor is authoritative across pages. For the first
			// call, the newest page is always safe; deduplication removes overlap.
			emptyBefore := ""
			before = &emptyBefore
		} else {
			emptyBefore := ""
			before = &emptyBefore
		}
	}

	events, page, err := c.Engine.FetchMAMPage(ctx, chat, before, after)
	if err != nil {
		return nil, err
	}
	sort.SliceStable(events, func(i, j int) bool {
		return events[i].Timestamp.Before(events[j].Timestamp)
	})
	out := &bridgev2.FetchMessagesResponse{Messages: make([]*bridgev2.BackfillMessage, 0, len(events)), AggressiveDeduplication: true}
	for _, ev := range events {
		if ev.Kind != messaging.EventMessage || ev.RemoteID == "" {
			continue
		}
		converted, err := c.convertMessage(ctx, params.Portal, params.Portal.Bridge.Bot, ev)
		if err != nil {
			return nil, err
		}
		if ev.RawID != "" {
			if err := c.Main.Store.PutRef(ctx, string(c.UserLogin.ID), chat.PortalID(), ev.RawID, ev.SenderKey(), ev.RemoteID); err != nil {
				return nil, err
			}
		}
		sender, _ := c.senderFor(ev)
		out.Messages = append(out.Messages, &bridgev2.BackfillMessage{
			ConvertedMessage: converted,
			Sender:           sender,
			ID:               networkid.MessageID(ev.RemoteID),
			Timestamp:        ev.Timestamp,
			StreamOrder:      ev.Timestamp.UnixMicro(),
		})
	}
	if params.Forward {
		out.Cursor = networkid.PaginationCursor(page.Last)
		out.HasMore = !page.Complete && page.Last != ""
	} else {
		out.Cursor = networkid.PaginationCursor(page.First)
		out.HasMore = !page.Complete && page.First != ""
	}
	if page.Last != "" && (params.Forward || !hasCursor) {
		if err := c.Main.Store.SetCursor(ctx, c.Account, scope, page.Last); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// HasDirectChat implements engine.DirectChatPresence. A live-created portal
// counts as established even before its archive cursor exists, so reconnect
// catch-up imports every missed message instead of applying the new-chat cap.
func (c *XMPPClient) HasDirectChat(ctx context.Context, chat messaging.Chat) (bool, error) {
	if chat.Kind != messaging.ChatDirect || c.Main == nil || c.Main.br == nil {
		return false, nil
	}
	portal, err := c.Main.br.GetExistingPortalByKey(ctx, portalKey(c.UserLogin.ID, chat))
	if err != nil {
		return false, err
	}
	return portal != nil, nil
}
