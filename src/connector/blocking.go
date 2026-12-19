package connector

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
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

const (
	blocklistNoticeMaxJIDs = 10
	blocklistNoticeRetries = 3
)

var (
	_ bridgev2.UserBlockingNetworkAPI            = (*XMPPClient)(nil)
	_ bridgev2.MessageRequestAcceptingNetworkAPI = (*XMPPClient)(nil)
	_ engine.BlocklistSink                       = (*XMPPClient)(nil)
	_ engine.BlocklistEventSink                  = (*XMPPClient)(nil)
	_ engine.BlocklistBatchSink                  = (*XMPPClient)(nil)
)

// HandleMatrixBlockUser persists a per-account XMPP block immediately. The
// engine queues best-effort XEP-0191 synchronization and notifies the user
// through the BlocklistSink, so a slow or unsupported server never delays
// local enforcement or its confirmation.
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
	if err := c.Engine.SetBlocked(ctx, chat.Peer.Bare(), msg.Content.Block); err != nil {
		return bridgev2.WrapErrorInStatus(err).WithMessage("Could not update the XMPP block list")
	}
	// bridgev2 records the raw requested value after this handler returns. If
	// another entry (for example a server domain block) still makes the peer
	// effectively blocked, a no-op bare entry change must still restore the
	// effective portal state after the framework's update.
	peer := chat.Peer.Bare()
	requested := msg.Content.Block
	c.enqueueBlockUpdate(func() { c.refreshBlockedPortal(peer, requested) })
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

// HandleBlocklistEvent handles one engine block-list change. Portal updates
// use the effective state of each affected bare peer, while the notice
// describes the exact entry that changed.
func (c *XMPPClient) HandleBlocklistEvent(ctx context.Context, change engine.BlockChange) error {
	c.handleBlocklistChanges(ctx, []engine.BlockChange{change})
	return nil
}

// HandleBlocklistEvents handles a batch as one ordered portal update and one
// bounded bot notice. This prevents a large server block list from creating
// thousands of goroutines and Matrix messages.
func (c *XMPPClient) HandleBlocklistEvents(ctx context.Context, changes []engine.BlockChange) error {
	c.handleBlocklistChanges(ctx, changes)
	return nil
}

// HandleBlocklistChange is the legacy single-entry entry point. It preserves
// the historical raw-state portal update for callers that invoke it directly;
// engine events use HandleBlocklistEvent(s), which derive effective state.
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
	c.queueBlocklistNotice(blocklistNoticeBody(c.Account, jid, blocked, "legacy"))
	return nil
}

func (c *XMPPClient) handleBlocklistChanges(_ context.Context, changes []engine.BlockChange) error {
	if len(changes) == 0 || c.Main == nil || c.Main.br == nil || c.UserLogin == nil {
		return nil
	}
	copied := append([]engine.BlockChange(nil), changes...)
	c.enqueueBlockUpdate(func() { c.applyBlocklistChanges(copied) })
	return nil
}

// enqueueBlockUpdate serializes block-related Matrix work off the engine
// loop. Each update waits for the previous one, preserving state-change order.
func (c *XMPPClient) enqueueBlockUpdate(run func()) {
	done := make(chan struct{})
	c.blockUpdateMu.Lock()
	previous := c.blockUpdateTail
	c.blockUpdateTail = done
	c.blockUpdateMu.Unlock()
	go func() {
		defer close(done)
		if previous != nil {
			<-previous
		}
		run()
	}()
}

// refreshBlockedPortal recomputes one direct portal's effective block state
// after a Matrix block action. It never reads the cached portal field while
// bridgev2 may still be writing the raw requested value; the computed state is
// queued whenever it differs, which also repairs the post-handler overwrite.
func (c *XMPPClient) refreshBlockedPortal(peer identity.JID, requested bool) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	effective, err := c.Engine.IsBlocked(ctx, peer.Bare())
	if err != nil {
		if c.UserLogin != nil {
			c.UserLogin.Log.Warn().Err(err).Str("jid", peer.String()).Msg("Failed to compute effective XMPP block state")
		}
		return
	}
	if effective != requested {
		key := portalKey(c.UserLogin.ID, messaging.DirectChat(peer))
		state := effective
		c.queueChatInfoChange(key, &bridgev2.ChatInfo{UserBlocked: &state}, "block_state_update")
		c.UserLogin.Log.Debug().Str("jid", peer.String()).Bool("blocked", effective).Msg("Queued XMPP portal block-state update")
	}
	if !requested && effective {
		c.queueBlocklistNotice(fmt.Sprintf(
			"XMPP account %s still blocks %s because another block entry applies, such as a server-side domain or full-address block.",
			c.Account.Bare(), peer.Bare()))
	}
}

// applyBlocklistChanges runs off the engine loop. It queues portal state
// changes before scheduling the user notice, and serializes all updates so a
// sync and push that arrive close together cannot invert their Matrix state.
func (c *XMPPClient) applyBlocklistChanges(changes []engine.BlockChange) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	peers := make(map[string]identity.JID)
	domains := make(map[string]struct{})
	for _, change := range changes {
		jid := change.JID
		if jid.IsZero() {
			continue
		}
		if jid.Local != "" {
			peer := jid.Bare()
			peers[peer.String()] = peer
		} else {
			domains[jid.Domain] = struct{}{}
		}
	}
	// A domain entry changes the effective state of every direct portal under
	// that domain, not just one bare peer. This is rare and only queueing work,
	// so enumerating existing portals is acceptable.
	if len(domains) > 0 {
		portals, err := c.Main.br.GetAllPortals(ctx)
		if err != nil {
			c.UserLogin.Log.Warn().Err(err).Msg("Failed to list direct portals for domain block update")
			return
		}
		for _, portal := range portals {
			if portal == nil || portal.Receiver != c.UserLogin.ID {
				continue
			}
			chat, err := parsePortalID(portal.ID)
			if err != nil || chat.Kind != messaging.ChatDirect {
				continue
			}
			if _, affected := domains[chat.Peer.Domain]; affected {
				peers[chat.Peer.String()] = chat.Peer
			}
		}
	}
	peerList := make([]identity.JID, 0, len(peers))
	for _, peer := range peers {
		peerList = append(peerList, peer)
	}
	sort.Slice(peerList, func(i, j int) bool { return peerList[i].String() < peerList[j].String() })
	for _, peer := range peerList {
		key := portalKey(c.UserLogin.ID, messaging.DirectChat(peer))
		portal, err := c.Main.br.GetExistingPortalByKey(ctx, key)
		if err != nil {
			c.UserLogin.Log.Warn().Err(err).Str("jid", peer.String()).Msg("Failed to find direct portal for block state update")
			continue
		}
		if portal == nil {
			continue
		}
		effective := false
		if c.Engine != nil {
			effective, err = c.Engine.IsBlocked(ctx, peer)
			if err != nil {
				c.UserLogin.Log.Warn().Err(err).Str("jid", peer.String()).Msg("Failed to compute effective XMPP block state")
				continue
			}
		}
		// Never read portal.UserBlocked here: bridgev2 may be writing the raw
		// Matrix request value concurrently. Queueing the computed state is
		// idempotent and ordered after the portal's current Matrix event.
		state := effective
		c.queueChatInfoChange(key, &bridgev2.ChatInfo{UserBlocked: &state}, "block_state_update")
		c.UserLogin.Log.Debug().Str("jid", peer.String()).Bool("blocked", effective).Msg("Queued XMPP portal block-state update")
	}
	body := blocklistChangesNoticeBody(c.Account, changes)
	c.queueBlocklistNotice(body)
}

func blocklistChangesNoticeBody(account identity.JID, changes []engine.BlockChange) string {
	if len(changes) == 1 {
		return blocklistNoticeBody(account, changes[0].JID, changes[0].Blocked, changes[0].Source)
	}
	added := make([]string, 0, len(changes))
	removed := make([]string, 0, len(changes))
	for _, change := range changes {
		if change.JID.IsZero() {
			continue
		}
		if change.Blocked {
			added = append(added, change.JID.String())
		} else {
			removed = append(removed, change.JID.String())
		}
	}
	sort.Strings(added)
	sort.Strings(removed)
	var b strings.Builder
	fmt.Fprintf(&b, "XMPP block list updated for account %s: %d ", account.Bare(), len(added))
	if len(added) == 1 {
		b.WriteString("entry added")
	} else {
		b.WriteString("entries added")
	}
	fmt.Fprintf(&b, ", %d ", len(removed))
	if len(removed) == 1 {
		b.WriteString("entry removed")
	} else {
		b.WriteString("entries removed")
	}
	b.WriteByte('.')
	appendBlocklistNoticeList := func(label string, jids []string) {
		if len(jids) == 0 {
			return
		}
		fmt.Fprintf(&b, "\n%s: ", label)
		limit := len(jids)
		if limit > blocklistNoticeMaxJIDs {
			limit = blocklistNoticeMaxJIDs
		}
		b.WriteString(strings.Join(jids[:limit], ", "))
		if extra := len(jids) - limit; extra > 0 {
			fmt.Fprintf(&b, ", ... and %d more", extra)
		}
	}
	appendBlocklistNoticeList("Added", added)
	appendBlocklistNoticeList("Removed", removed)
	return b.String()
}

func blocklistNoticeBody(account, jid identity.JID, blocked bool, sources ...string) string {
	source := ""
	if len(sources) > 0 {
		source = sources[0]
	}
	if source == "legacy" {
		if blocked {
			return fmt.Sprintf("XMPP block entry added for account %s: %s. Messages from this address are now blocked.", account.Bare(), jid)
		}
		return fmt.Sprintf("XMPP block entry removed for account %s: %s. Messages from this address are no longer blocked.", account.Bare(), jid)
	}
	if blocked {
		suffix := "Messages matching this address are now blocked."
		if source == engine.BlockSourceMatrix {
			suffix = "Messages matching this address are now blocked by the bridge. Synchronization with the XMPP server runs in the background when supported."
		}
		return fmt.Sprintf("XMPP block entry added for account %s: %s. %s", account.Bare(), jid, suffix)
	}
	suffix := "Messages are no longer blocked by this entry."
	if source == engine.BlockSourceMatrix {
		suffix = "Messages are no longer blocked by this entry. The bridge will synchronize the change with the XMPP server when supported."
	}
	return fmt.Sprintf("XMPP block entry removed for account %s: %s. %s", account.Bare(), jid, suffix)
}

// queueBlocklistNotice chains notice delivery behind the previous notice so
// callbacks return immediately and messages remain in state-change order. Each
// delivery is idempotent through its Matrix transaction ID.
func (c *XMPPClient) queueBlocklistNotice(body string) {
	done := make(chan struct{})
	c.blockNoticeMu.Lock()
	previous := c.blockNoticeTail
	c.blockNoticeTail = done
	c.blockNoticeMu.Unlock()
	go func() {
		defer close(done)
		if previous != nil {
			<-previous
		}
		c.deliverBlocklistNotice(body)
	}()
}

func (c *XMPPClient) deliverBlocklistNotice(body string) {
	txnID := fmt.Sprintf("xmpp-block-%s", identity.StableID("block-list-notice", c.Account.String(), body,
		fmt.Sprint(time.Now().UnixNano()), fmt.Sprint(c.blockNoticeSeq.Add(1))))
	var lastErr error
	for attempt := 1; attempt <= blocklistNoticeRetries; attempt++ {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		err := c.sendBlocklistNotice(ctx, body, txnID)
		cancel()
		if err == nil {
			c.UserLogin.Log.Debug().Int("attempt", attempt).Msg("Sent XMPP block-list notice")
			return
		}
		lastErr = err
		if attempt < blocklistNoticeRetries {
			c.UserLogin.Log.Debug().Err(err).Int("attempt", attempt).Dur("retry_in", time.Duration(attempt)*500*time.Millisecond).Msg("XMPP block-list notice delivery failed; retrying with the same transaction ID")
			time.Sleep(time.Duration(attempt) * 500 * time.Millisecond)
		}
	}
	c.UserLogin.Log.Warn().Err(lastErr).Int("attempts", blocklistNoticeRetries).Msg("Failed to deliver XMPP block-list notice")
}

func (c *XMPPClient) sendBlocklistNotice(ctx context.Context, body, txnID string) error {
	if c.UserLogin == nil || c.UserLogin.User == nil || c.Main == nil || c.Main.br == nil {
		return errors.New("cannot deliver XMPP block-list notice without a Matrix user")
	}
	roomID, err := c.UserLogin.User.GetManagementRoom(ctx)
	if err != nil {
		return fmt.Errorf("get management room: %w", err)
	}
	content := &event.MessageEventContent{MsgType: event.MsgNotice, Body: body}
	extra := &bridgev2.MatrixSendExtra{TransactionID: txnID}
	if _, err := c.Main.br.Bot.SendMessage(ctx, roomID, event.EventMessage, &event.Content{Parsed: content}, extra); err != nil {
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

func (c *XMPPClient) checkChatNotBlocked(ctx context.Context, chat messaging.Chat) error {
	if c.Engine == nil || (chat.Kind != messaging.ChatDirect && chat.Kind != messaging.ChatPM) {
		return nil
	}
	var blocked bool
	var err error
	if chat.Kind == messaging.ChatDirect {
		blocked, err = c.Engine.IsBlocked(ctx, chat.Peer.Bare())
	} else {
		blocked, err = c.Engine.PrivateChatBlocked(ctx, chat)
	}
	if err != nil {
		return bridgev2.WrapErrorInStatus(err).WithMessage("Could not check the XMPP block list")
	}
	if blocked {
		return bridgev2.WrapErrorInStatus(engine.ErrRecipientBlocked).WithMessage("You have blocked this XMPP user. Unblock them before sending messages.")
	}
	return nil
}

func (c *XMPPClient) eventDirectBlocked(ctx context.Context, ev *messaging.Event) (bool, error) {
	if c.Engine == nil || ev == nil {
		return false, nil
	}
	if ev.Chat.Kind == messaging.ChatPM {
		if ev.DisclosedRealJID != nil && !ev.DisclosedRealJID.IsZero() {
			return c.Engine.IsBlocked(ctx, *ev.DisclosedRealJID)
		}
		return c.Engine.PrivateChatBlocked(ctx, ev.Chat)
	}
	if ev.Chat.Kind != messaging.ChatDirect {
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
