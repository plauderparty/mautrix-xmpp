package connector

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/bridgev2/status"
	"maunium.net/go/mautrix/event"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/connector/i18n"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/engine"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/media"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/messaging"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/reliability"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/internal/logsafe"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/xmpp/client"
)

type XMPPClient struct {
	Main      *Connector
	UserLogin *bridgev2.UserLogin
	Account   identity.JID
	MUCNick   string
	enginePtr atomic.Pointer[engine.Engine]

	runMu     sync.Mutex
	cancel    context.CancelFunc
	done      chan struct{}
	loggedIn  atomic.Bool
	connected atomic.Bool
	purging   atomic.Bool

	pendingMu sync.Mutex
	pending   map[string]*pendingSend
	results   chan sendResult

	reactionCleanupMu sync.Mutex
	reactionCleanup   map[string]struct{}

	blockUpdateMu   sync.Mutex
	blockUpdateTail <-chan struct{}
	blockNoticeMu   sync.Mutex
	blockNoticeTail <-chan struct{}
	blockNoticeSeq  atomic.Uint64
	sendNoticeMu    sync.Mutex
	sendNoticeTail  <-chan struct{}
}

var (
	_ bridgev2.NetworkAPI                    = (*XMPPClient)(nil)
	_ bridgev2.NetworkAPIWithUserID          = (*XMPPClient)(nil)
	_ bridgev2.IdentifierResolvingNetworkAPI = (*XMPPClient)(nil)
	_ bridgev2.DeleteChatHandlingNetworkAPI  = (*XMPPClient)(nil)
	_ engine.StateSink                       = (*XMPPClient)(nil)
	_ engine.EchoSink                        = (*XMPPClient)(nil)
	_ engine.OMEMOSink                       = (*XMPPClient)(nil)
	_ engine.OMEMOChatSink                   = (*XMPPClient)(nil)
)

func (c *Connector) LoadUserLogin(ctx context.Context, login *bridgev2.UserLogin) error {
	account, err := parseChatJID(string(login.ID))
	if err != nil {
		return fmt.Errorf("invalid XMPP login ID: %w", err)
	}
	client := &XMPPClient{
		Main: c, UserLogin: login, Account: account, MUCNick: account.Local,
		pending: make(map[string]*pendingSend),
	}
	login.Client = client

	meta, _ := login.Metadata.(*UserLoginMetadata)
	if meta == nil || meta.Password == "" || c.box == nil {
		login.Log.Warn().Msg("XMPP login has no decryptable credentials; user must log in again")
		return nil
	}
	plain, err := c.box.Open(meta.Password, loginAAD(account))
	if err != nil {
		login.Log.Warn().Msg("Stored XMPP credentials cannot be decrypted with the configured key")
		return nil
	}
	if meta.LifecycleID == "" && c.Store != nil {
		meta.LifecycleID = randomConnectorToken("login")
		if err := login.Save(ctx); err != nil {
			login.Log.Warn().Err(err).Msg("Failed to persist XMPP login lifecycle identifier")
		}
	}
	if meta.MUCNick != "" {
		if nick, err := normalizeMUCNick(meta.MUCNick, account); err == nil {
			client.MUCNick = nick
		}
	}
	presenceOpts := c.presenceBaseOptions()
	dialer := &xmppclient.Dialer{
		Creds: xmppclient.Credentials{
			Account: account, Password: string(plain), Presence: presenceOpts,
		},
		Log:   login.Log,
		Store: &encryptedSessionStore{main: c},
	}
	for i := range plain {
		plain[i] = 0
	}
	cfg := engine.Config{
		Account:                account,
		Presence:               presenceOpts,
		InviteBox:              c.box,
		OMEMOBox:               c.omemoBox,
		AllowRealJID:           c.Config.AllowRealJID,
		AllowHTTP:              c.Config.AllowHTTPAttachments,
		AutoReceipts:           c.Config.AutoReceipts,
		UploadService:          c.Config.UploadService,
		MAMPageSize:            c.Config.BackfillCount,
		OutboundTimeout:        c.Config.pendingTimeout(),
		HistorySync:            c.Config.historySyncEnabled() && c.Config.BackfillCount > 0,
		HistoryRecentUsers:     c.Config.syncRecentUsers(),
		HistoryInitialMessages: c.Config.syncInitialMessages(),
		Reconnect: reliability.BackoffConfig{
			Base:   reliability.DefaultBackoffBase,
			Max:    reliability.DefaultBackoffMax,
			Jitter: reliability.DefaultBackoffJitter,
		},
	}
	client.setEngine(engine.New(cfg, dialer, c.Store, client, login.Log))
	c.applyPresenceToClient(ctx, client)
	if c.Store != nil && login.SpaceRoom != "" {
		if err := c.Store.EnsureSpace(ctx, string(login.ID), string(login.SpaceRoom)); err != nil {
			login.Log.Warn().Err(err).Msg("Failed to record existing personal space lifecycle state")
		}
	}
	client.loggedIn.Store(true)
	return nil
}

func (c *XMPPClient) getEngine() *engine.Engine {
	if c == nil {
		return nil
	}
	return c.enginePtr.Load()
}

func (c *XMPPClient) setEngine(eng *engine.Engine) {
	if c == nil {
		return
	}
	c.enginePtr.Store(eng)
}

// Connect starts the account runtime. It returns immediately; bridge state
// reports the actual connection result.
func (c *XMPPClient) Connect(ctx context.Context) {
	// Connect is called after bridgev2 has registered the login, unlike
	// LoadUserLogin. Repair is Matrix-side only, so queue it even if the XMPP
	// credentials are missing or the account cannot connect.
	if c.Main != nil {
		c.Main.queueDirectPortalRepair()
	}
	eng := c.getEngine()
	if !c.loggedIn.Load() || eng == nil {
		c.UserLogin.BridgeState.Send(status.BridgeState{
			StateEvent: status.StateBadCredentials,
			Message:    c.text(ctx, i18n.KeyStateCredentialsMissing, nil),
		})
		return
	}
	c.runMu.Lock()
	if c.cancel != nil {
		c.runMu.Unlock()
		return
	}
	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	c.cancel, c.done = cancel, done
	c.runMu.Unlock()

	results := make(chan sendResult, 256)
	c.results = results
	go func() {
		defer close(done)
		flushCtx, stopFlush := context.WithCancel(runCtx)
		defer stopFlush()
		go func() {
			ticker := time.NewTicker(30 * time.Second)
			defer ticker.Stop()
			for {
				select {
				case <-flushCtx.Done():
					return
				case <-ticker.C:
					eng.FlushOMEMONotice(flushCtx)
				}
			}
		}()
		resultDone := make(chan struct{})
		go func() {
			c.resultLoop(results)
			close(resultDone)
		}()
		go c.reconcileBlockedSends(runCtx)
		eng.Run(runCtx)
		// Engine.Run does not return until its send workers have finished, so no
		// sender can enqueue another result once the channel is closed.
		close(results)
		<-resultDone
		c.runMu.Lock()
		if c.done == done {
			c.cancel, c.done = nil, nil
		}
		c.runMu.Unlock()
		c.connected.Store(false)
	}()
	if c.Main.br.Config.PersonalFilteringSpaces {
		go c.Main.ensurePersonalSpace(runCtx, c.UserLogin)
	}
}

func (c *XMPPClient) Disconnect() {
	c.runMu.Lock()
	cancel, done := c.cancel, c.done
	c.runMu.Unlock()
	if cancel != nil {
		cancel()
		<-done
	}
	c.connected.Store(false)
	c.clearPendingAll()
}

func (c *XMPPClient) IsLoggedIn() bool { return c.loggedIn.Load() }

func (c *XMPPClient) LogoutRemote(ctx context.Context) {
	c.purging.Store(true)
	eng := c.getEngine()
	if eng != nil && c.loggedIn.Load() {
		unpubCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		eng.UnpublishOMEMO(unpubCtx)
		cancel()
	}
	c.Disconnect()
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	if err := c.enqueueLogoutCleanup(cleanupCtx); err != nil {
		c.UserLogin.Log.Error().Err(err).Msg("Failed to record logout cleanup; Matrix rooms may remain")
	}
	if c.Main != nil && c.Main.decisions != nil && c.UserLogin != nil && c.UserLogin.User != nil {
		if err := c.Main.decisions.clearAccount(cleanupCtx, c.UserLogin.User, c.Account.Bare().String()); err != nil {
			c.UserLogin.Log.Warn().Err(err).Msg("Failed to delete pending account decisions during logout")
		}
	}
	if eng != nil {
		if err := eng.PurgeAccount(cleanupCtx); err != nil {
			c.UserLogin.Log.Warn().Err(err).Msg("Failed to delete XMPP account data during logout")
		}
	} else if c.Main != nil && c.Main.Store != nil {
		if err := c.Main.Store.DeleteAccountData(cleanupCtx, c.Account.Bare()); err != nil {
			c.UserLogin.Log.Warn().Err(err).Msg("Failed to delete XMPP account data during logout")
		}
	}
	if c.Main != nil {
		source := c.Account.Bare().String()
		if c.UserLogin != nil && c.UserLogin.ID != "" {
			source = string(c.UserLogin.ID)
		}
		c.Main.clearRosterPresenceForLogin(source)
		if c.Main.Store != nil {
			_ = c.Main.Store.DeleteStreamSession(cleanupCtx, c.Account.Bare().String())
		}
	}
	c.loggedIn.Store(false)
}

func (c *XMPPClient) HandleMatrixDeleteChat(ctx context.Context, msg *bridgev2.MatrixDeleteChat) error {
	if msg == nil || msg.Portal == nil {
		return nil
	}
	chat, err := parsePortalID(msg.Portal.ID)
	if err != nil {
		return fmt.Errorf("invalid XMPP portal for deletion: %w", err)
	}
	eng := c.getEngine()
	if eng == nil {
		return nil
	}
	if chat.Kind == messaging.ChatGroup && c.loggedIn.Load() {
		if err := eng.LeaveMUC(ctx, chat.Peer); err != nil {
			return fmt.Errorf("leave XMPP room: %w", err)
		}
		c.clearPendingChat(chat)
		return nil
	}
	if chat.Kind == messaging.ChatDirect {
		if err := eng.RemoveContact(ctx, chat.Peer); err != nil {
			return fmt.Errorf("remove XMPP contact: %w", err)
		}
	}
	// Retire prompts before deleting rows so the edit can reference the
	// existing prompt event; store cleanup removes any remaining requests too.
	if c.Main != nil && c.Main.decisions != nil && c.UserLogin != nil && c.UserLogin.User != nil {
		scopes := c.Main.decisions.scopesForChat(c.Account.Bare().String(), chat)
		if len(scopes) > 0 {
			c.Main.decisions.clearScopes(ctx, c.UserLogin.User, scopes, i18n.KeyDecisionRetiredChatDeleted)
		}
	}
	if err := eng.DeletePortalData(ctx, chat); err != nil {
		return err
	}
	c.clearPendingChat(chat)
	return nil
}

func (c *XMPPClient) IsThisUser(_ context.Context, userID networkid.UserID) bool {
	return userID == networkid.UserID(identity.UserID(c.Account))
}

func (c *XMPPClient) GetUserID() networkid.UserID {
	return networkid.UserID(identity.UserID(c.Account))
}

func (c *XMPPClient) HandleConnectionState(ctx context.Context, state engine.State, err error) {
	bs := status.BridgeState{}
	switch state {
	case engine.StateConnected:
		c.connected.Store(true)
		if c.Main != nil {
			c.Main.wakeMatrixPresence()
			if c.UserLogin != nil && c.UserLogin.User != nil {
				c.Main.queueMatrixProfileSync(c.UserLogin.User.MXID)
			}
		}
		bs.StateEvent = status.StateConnected
	case engine.StateConnecting:
		bs.StateEvent = status.StateConnecting
	case engine.StateDisconnected:
		c.connected.Store(false)
		bs.StateEvent = status.StateTransientDisconnect
		if err != nil {
			bs.Message = logsafe.Redact(err.Error())
		}
	case engine.StateBadCredentials:
		c.connected.Store(false)
		bs.StateEvent = status.StateBadCredentials
		bs.Message = c.text(ctx, i18n.KeyStateBadCredentials, nil)
	default:
		return
	}
	c.UserLogin.BridgeState.Send(bs)
}

func (c *XMPPClient) GetCapabilities(_ context.Context, portal *bridgev2.Portal) *event.RoomFeatures {
	isGroup := false
	isDirect := false
	if portal != nil {
		chat, err := parsePortalID(portal.ID)
		isGroup = err == nil && chat.Kind == messaging.ChatGroup
		isDirect = err == nil && chat.Kind == messaging.ChatDirect
	}
	files := &event.FileFeatures{
		MimeTypes: map[string]event.CapabilitySupportLevel{"*/*": event.CapLevelFullySupported},
		Caption:   event.CapLevelFullySupported, MaxCaptionLength: messaging.MaxBodyBytes,
		MaxSize: media.DefaultMaxFileSize,
	}
	features := &event.RoomFeatures{
		MaxTextLength:       messaging.MaxBodyBytes,
		Reply:               event.CapLevelFullySupported,
		Edit:                event.CapLevelFullySupported,
		Delete:              event.CapLevelFullySupported,
		Reaction:            event.CapLevelFullySupported,
		ReactionCount:       50,
		ReadReceipts:        true,
		TypingNotifications: true,
		File: event.FileFeatureMap{
			event.MsgImage: files, event.MsgVideo: files, event.MsgAudio: files, event.MsgFile: files,
		},
		DeleteChat:      isGroup,
		LocationMessage: event.CapLevelRejected,
		Poll:            event.CapLevelRejected,
		Thread:          event.CapLevelRejected,
		Formatting: event.FormattingFeatureMap{
			event.FmtBold: event.CapLevelFullySupported, event.FmtItalic: event.CapLevelFullySupported,
			event.FmtUnderline: event.CapLevelFullySupported, event.FmtStrikethrough: event.CapLevelFullySupported,
			event.FmtInlineCode: event.CapLevelFullySupported, event.FmtCodeBlock: event.CapLevelFullySupported,
			event.FmtBlockquote: event.CapLevelFullySupported, event.FmtInlineLink: event.CapLevelFullySupported,
		},
	}
	if isDirect {
		features.BlockUser = true
		features.MessageRequest = &event.MessageRequestFeatures{
			AcceptWithMessage: event.CapLevelPartialSupport,
			AcceptWithButton:  event.CapLevelFullySupported,
		}
	}
	return features
}

func databaseRoomTypeDM() database.RoomType { return database.RoomTypeDM }

func (c *XMPPClient) GetChatInfo(ctx context.Context, portal *bridgev2.Portal) (*bridgev2.ChatInfo, error) {
	chat, err := parsePortalID(portal.ID)
	if err != nil {
		return nil, err
	}
	name := chat.Peer.String()
	info := &bridgev2.ChatInfo{
		Name:    &name,
		Members: c.directChatMembers(chat),
	}
	if chat.Kind == messaging.ChatPM {
		dm := databaseRoomTypeDM()
		info.Type = &dm
		return info, nil
	}
	if chat.Kind == messaging.ChatDirect {
		name, topic, err := c.directChatDisplay(ctx, chat.Peer)
		if err != nil {
			return nil, err
		}
		info.Name = &name
		info.Topic = &topic
		info.Avatar = c.directChatAvatar(ctx, chat.Peer)
		dm := databaseRoomTypeDM()
		info.Type = &dm
		messageRequest := portal.MessageRequest
		info.MessageRequest = &messageRequest
		blocked := false
		if eng := c.getEngine(); eng != nil {
			blocked, err = eng.IsBlocked(ctx, chat.Peer.Bare())
			if err != nil {
				return nil, fmt.Errorf("load XMPP block state: %w", err)
			}
		}
		info.UserBlocked = &blocked
		return info, nil
	}
	return c.groupChatInfo(chat.Peer), nil
}

func (c *XMPPClient) GetUserInfo(ctx context.Context, ghost *bridgev2.Ghost) (*bridgev2.UserInfo, error) {
	raw := string(ghost.ID)
	var name string
	var avatarJID identity.JID
	switch {
	case strings.HasPrefix(raw, "xmpp:"):
		jid, err := identity.ParseJID(strings.TrimPrefix(raw, "xmpp:"))
		if err != nil {
			return nil, errors.New("invalid XMPP ghost ID")
		}
		avatarJID = jid.Bare()
		name = jid.Local
		if name == "" {
			name = jid.Domain
		}
	case strings.HasPrefix(raw, "muc:"):
		rest := strings.TrimPrefix(raw, "muc:")
		_, occ, ok := strings.Cut(rest, "/")
		if !ok {
			return nil, errors.New("invalid MUC occupant ghost ID")
		}
		name, _ = url.PathUnescape(occ)
	case strings.HasPrefix(raw, "mucpm:"):
		rest := strings.TrimPrefix(raw, "mucpm:")
		_, occ, ok := strings.Cut(rest, "/")
		if !ok {
			return nil, errors.New("invalid MUC private-message ghost ID")
		}
		name, _ = url.PathUnescape(occ)
	default:
		return nil, errors.New("unknown XMPP ghost namespace")
	}
	if name == "" {
		name = raw
	}
	info := &bridgev2.UserInfo{Name: &name}
	if !avatarJID.IsZero() {
		if avatarJID.EqualBare(c.Account) && c.Main != nil && c.UserLogin != nil && c.UserLogin.User != nil {
			if avatar, ok := c.Main.cachedMatrixProfileAvatar(c.UserLogin.User.MXID); ok {
				info.Avatar = avatar
				return info, nil
			}
		}
		if eng := c.getEngine(); eng != nil {
			if avatar, known := eng.UserAvatar(avatarJID); known {
				info.Avatar = bridgeUserAvatar(avatar.ContentID, avatar.Data)
			} else {
				// Refresh asynchronously; the updated ghost profile will be pushed
				// by the normal user-avatar sink callback.
				eng.RefreshUserAvatar(avatarJID)
			}
		}
	}
	return info, nil
}

// ResolveIdentifier starts a direct chat with a JID entered by the user. MUC
// identifiers use the "muc:" prefix and are handled by the group subsystem.
// ResolveIdentifier resolves a direct JID or MUC identifier. When creating a
// chat it also repairs existing portal rooms whose Matrix owner was not part of
// the original member list.
func (c *XMPPClient) ResolveIdentifier(ctx context.Context, identifier string, createChat bool) (*bridgev2.ResolveIdentifierResponse, error) {
	resp, err := c.resolveIdentifier(ctx, identifier, createChat)
	if err != nil || !createChat || resp == nil || resp.Chat == nil {
		return resp, err
	}
	portal := resp.Chat.Portal
	if portal == nil {
		portal, err = c.Main.br.GetPortalByKey(ctx, resp.Chat.PortalKey)
		if err != nil {
			return nil, err
		}
		resp.Chat.Portal = portal
	}
	if err := c.ensurePortalOwnerInvited(ctx, portal); err != nil {
		return nil, err
	}
	if portal.MXID != "" && portal.MessageRequest {
		portal.MessageRequest = false
		if err := portal.Save(ctx); err != nil {
			return nil, err
		}
		portal.UpdateBridgeInfo(ctx)
	}
	if portal.MXID != "" {
		if row, err := c.Main.br.DB.Portal.GetByKey(ctx, portal.PortalKey); err != nil {
			c.Main.br.Log.Warn().Err(err).Str("portal_id", string(portal.ID)).Msg("Failed to load direct portal for repair")
		} else if row != nil {
			c.Main.repairExistingDirectPortal(ctx, row)
		}
	}
	return resp, nil
}

func (c *XMPPClient) resolveIdentifier(ctx context.Context, identifier string, createChat bool) (*bridgev2.ResolveIdentifierResponse, error) {
	if strings.HasPrefix(strings.ToLower(identifier), "muc-new:") {
		return c.resolveNewMUC(ctx, identifier, createChat)
	}
	if strings.HasPrefix(strings.ToLower(identifier), "muc:") {
		return c.resolveMUC(ctx, identifier, createChat)
	}
	peer, err := parseChatJID(identifier)
	if err != nil {
		return nil, bridgev2.RespError(mautrix.MInvalidParam.WithMessage("%s", c.text(ctx, i18n.KeyEnterBareXMPP, nil)))
	}
	userID := networkid.UserID(identity.UserID(peer))
	ghost, err := c.Main.br.GetGhostByID(ctx, userID)
	if err != nil {
		return nil, err
	}
	c.Main.syncGhostPresence(ctx, string(userID))
	resp := &bridgev2.ResolveIdentifierResponse{Ghost: ghost, UserID: userID}
	if createChat {
		chat := messaging.DirectChat(peer)
		key := portalKey(c.UserLogin.ID, chat)
		name, topic, err := c.directChatDisplay(ctx, peer)
		if err != nil {
			return nil, err
		}
		dm := databaseRoomTypeDM()
		messageRequest := false
		blocked := false
		if eng := c.getEngine(); eng != nil {
			blocked, err = eng.IsBlocked(ctx, peer.Bare())
			if err != nil {
				return nil, fmt.Errorf("load XMPP block state: %w", err)
			}
			if err := eng.AcceptContact(ctx, peer); err != nil {
				return nil, fmt.Errorf("accept XMPP contact: %w", err)
			}
		}
		info := &bridgev2.ChatInfo{
			Name: &name, Topic: &topic, Avatar: c.directChatAvatar(ctx, peer),
			Type: &dm, MessageRequest: &messageRequest, UserBlocked: &blocked,
			Members: c.directChatMembers(chat),
		}
		portal, err := c.Main.br.GetPortalByKey(ctx, key)
		if err != nil {
			return nil, err
		}
		if portal.OtherUserID == "" {
			portal.OtherUserID = userID
			if err := portal.Save(ctx); err != nil {
				return nil, err
			}
		}
		resp.Chat = &bridgev2.CreateChatResponse{PortalKey: key, Portal: portal, PortalInfo: info}
	}
	return resp, nil
}

func (c *Connector) probeXMPP(ctx context.Context, account, password string) error {
	jid, err := identity.ParseJID(account)
	if err != nil {
		return err
	}
	dialer := &xmppclient.Dialer{Creds: xmppclient.Credentials{Account: jid, Password: password}}
	conn, err := dialer.Dial(ctx, jid)
	if err != nil {
		return err
	}
	return conn.Close()
}
