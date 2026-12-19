package connector

import (
	"context"
	"fmt"
	"time"

	"github.com/rs/zerolog"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/bridgev2/simplevent"
	"maunium.net/go/mautrix/event"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/engine"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/messaging"
)

var (
	_ bridgev2.UserBlockingNetworkAPI            = (*XMPPClient)(nil)
	_ bridgev2.MessageRequestAcceptingNetworkAPI = (*XMPPClient)(nil)
	_ engine.BlocklistSink                       = (*XMPPClient)(nil)
)

// HandleMatrixBlockUser persists a per-account XMPP block and synchronizes it
// with XEP-0191 when the server supports blocking. Local enforcement still
// succeeds when the account is offline or the server lacks XEP-0191.
func (c *XMPPClient) HandleMatrixBlockUser(ctx context.Context, msg *bridgev2.MatrixBlockUser) error {
	if msg == nil || msg.Portal == nil || msg.Content == nil {
		return bridgev2.RespError(mautrix.MBadJSON.WithMessage("Missing block request"))
	}
	chat, err := parsePortalID(msg.Portal.ID)
	if err != nil {
		return bridgev2.RespError(mautrix.MInvalidParam.WithMessage("Invalid XMPP portal"))
	}
	if chat.Kind != messaging.ChatDirect {
		return bridgev2.RespError(mautrix.MUnrecognized.WithMessage("Blocking XMPP users is only supported in direct chats"))
	}
	if c.Engine == nil || !c.loggedIn.Load() {
		return bridgev2.ErrNotLoggedIn
	}
	if msg.Content.ReportSpam {
		c.UserLogin.Log.Debug().Str("jid", chat.Peer.String()).Msg("Ignoring unsupported XMPP spam reporting flag; blocking user locally")
	}
	peer := chat.Peer.Bare()
	wasBlocked, err := c.Engine.IsBlocked(ctx, peer)
	if err != nil {
		return bridgev2.WrapErrorInStatus(err).WithMessage("Could not read the XMPP block list")
	}
	if err := c.Engine.SetBlocked(ctx, peer, msg.Content.Block); err != nil {
		return bridgev2.WrapErrorInStatus(err).WithMessage("Could not update the XMPP block list")
	}
	if wasBlocked != msg.Content.Block {
		if err := c.sendBlocklistNotice(ctx, peer, msg.Content.Block); err != nil {
			c.UserLogin.Log.Warn().Err(err).Str("jid", peer.String()).Bool("blocked", msg.Content.Block).Msg("Failed to send XMPP block-list notice")
		}
	}
	return nil
}

// HandleMatrixAcceptMessageRequest validates an accepted message request. XMPP
// has no network-side request handshake, so accepting is bridge bookkeeping;
// bridgev2 clears and persists portal.MessageRequest after this returns nil.
func (c *XMPPClient) HandleMatrixAcceptMessageRequest(ctx context.Context, msg *bridgev2.MatrixAcceptMessageRequest) error {
	if msg == nil || msg.Portal == nil {
		return nil
	}
	chat, err := parsePortalID(msg.Portal.ID)
	if err != nil {
		return bridgev2.RespError(mautrix.MInvalidParam.WithMessage("Invalid XMPP portal"))
	}
	if chat.Kind != messaging.ChatDirect {
		return bridgev2.RespError(mautrix.MUnrecognized.WithMessage("Message requests are only supported in direct chats"))
	}
	if c.Engine != nil {
		if err := c.Engine.AcceptContact(ctx, chat.Peer); err != nil {
			return bridgev2.WrapErrorInStatus(err).WithMessage("Could not accept this XMPP contact")
		}
	}
	return nil
}

// HandleBlocklistChange updates an existing Matrix portal when a block or
// unblock originated on the XMPP server (a push or reconnect reconciliation).
// It only queues bridge work and never performs Matrix network I/O from the
// engine goroutine.
func (c *XMPPClient) HandleBlocklistChange(ctx context.Context, jid identity.JID, blocked bool) error {
	if jid.IsZero() || c.Main == nil || c.Main.br == nil || c.UserLogin == nil {
		return nil
	}
	if jid.Local != "" {
		peer := jid.Bare()
		key := portalKey(c.UserLogin.ID, messaging.DirectChat(peer))
		portal, err := c.Main.br.GetExistingPortalByKey(ctx, key)
		if err != nil {
			return fmt.Errorf("find direct portal for block state update: %w", err)
		}
		if portal != nil && portal.UserBlocked != blocked {
			state := blocked
			c.queueChatInfoChange(key, &bridgev2.ChatInfo{UserBlocked: &state}, "block_state_update")
		}
	}
	// Bot notices use Matrix network I/O, so send them off the engine loop.
	go func() {
		noticeCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		if err := c.sendBlocklistNotice(noticeCtx, jid, blocked); err != nil {
			c.UserLogin.Log.Warn().Err(err).Str("jid", jid.String()).Bool("blocked", blocked).Msg("Failed to send XMPP block-list notice")
		}
	}()
	return nil
}

func blocklistNoticeBody(account, jid identity.JID, blocked bool) string {
	if blocked {
		return fmt.Sprintf("XMPP block entry added for account %s: %s. Messages from this address are now blocked.",
			account.Bare(), jid)
	}
	return fmt.Sprintf("XMPP block entry removed for account %s: %s. Messages from this address are no longer blocked.",
		account.Bare(), jid)
}

func (c *XMPPClient) sendBlocklistNotice(ctx context.Context, jid identity.JID, blocked bool) error {
	if c.UserLogin == nil || c.UserLogin.User == nil || c.Main == nil || c.Main.br == nil {
		return fmt.Errorf("cannot deliver XMPP block-list notice without a Matrix user")
	}
	roomID, err := c.UserLogin.User.GetManagementRoom(ctx)
	if err != nil {
		return fmt.Errorf("get management room: %w", err)
	}
	content := &event.MessageEventContent{
		MsgType: event.MsgNotice,
		Body:    blocklistNoticeBody(c.Account, jid, blocked),
	}
	if _, err := c.Main.br.Bot.SendMessage(ctx, roomID, event.EventMessage, &event.Content{Parsed: content}, nil); err != nil {
		return fmt.Errorf("send XMPP block-list notice: %w", err)
	}
	return nil
}

func (c *XMPPClient) queueChatInfoChange(key networkid.PortalKey, info *bridgev2.ChatInfo, action string) {
	c.Main.br.QueueRemoteEvent(c.UserLogin, &simplevent.ChatInfoChange{
		EventMeta: simplevent.EventMeta{
			Type: bridgev2.RemoteEventChatInfoChange, PortalKey: key, OnlyExisting: true,
			Timestamp: time.Now().UTC(),
			Sender:    bridgev2.EventSender{Sender: c.GetUserID(), SenderLogin: c.UserLogin.ID},
			LogContext: func(lc zerolog.Context) zerolog.Context {
				return lc.Str("xmpp_action", action)
			},
		},
		ChatInfoChange: &bridgev2.ChatInfoChange{ChatInfo: info},
	})
}

func (c *XMPPClient) acceptDirectContact(ctx context.Context, chat messaging.Chat) error {
	if chat.Kind != messaging.ChatDirect || c.Engine == nil {
		return nil
	}
	if err := c.Engine.AcceptContact(ctx, chat.Peer); err != nil {
		return bridgev2.WrapErrorInStatus(err).WithMessage("Could not accept this XMPP contact")
	}
	return nil
}

func (c *XMPPClient) checkDirectNotBlocked(ctx context.Context, chat messaging.Chat) error {
	if chat.Kind != messaging.ChatDirect || c.Engine == nil {
		return nil
	}
	blocked, err := c.Engine.IsBlocked(ctx, chat.Peer.Bare())
	if err != nil {
		return bridgev2.WrapErrorInStatus(err).WithMessage("Could not check the XMPP block list")
	}
	if blocked {
		return bridgev2.WrapErrorInStatus(engine.ErrRecipientBlocked).WithMessage("You have blocked this XMPP user. Unblock them before sending messages.")
	}
	return nil
}

func (c *XMPPClient) eventDirectBlocked(ctx context.Context, ev *messaging.Event) (bool, error) {
	if c.Engine == nil || ev == nil || ev.Chat.Kind != messaging.ChatDirect {
		return false, nil
	}
	blocked, err := c.Engine.IsBlocked(ctx, ev.Chat.Peer.Bare())
	if err != nil || blocked {
		return blocked, err
	}
	if !ev.Sender.IsZero() && !ev.Sender.Bare().EqualBare(c.Account) {
		sender := ev.Sender.Bare()
		sender.Resource = ev.SenderResource
		blocked, err = c.Engine.IsBlocked(ctx, sender)
	}
	return blocked, err
}
