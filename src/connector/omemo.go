package connector

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/commands"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/connector/i18n"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/engine"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/messaging"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/omemo"
)

func localizedOMEMOReason(lang, reason string) string {
	key := i18n.KeyOMEMOReasonUnavailable
	switch reason {
	case omemo.ReasonUnsupported:
		key = i18n.KeyOMEMOReasonUnsupported
	case omemo.ReasonSetupFailed:
		key = i18n.KeyOMEMOReasonSetupFailed
	case omemo.ReasonIntegrity:
		key = i18n.KeyOMEMOReasonIntegrity
	case omemo.ReasonUserDisabled:
		key = i18n.KeyOMEMOReasonUserDisabled
	}
	return i18n.Default().Render(lang, key, nil)
}

func omemoReasonText(reason string) string {
	return localizedOMEMOReason(string(i18n.English), reason)
}

func omemoNoticeCommand(command string) string {
	prefix := "!xmpp"
	if command != "" {
		prefix = command
	}
	return fmt.Sprintf("%s omemo", prefix)
}

func omemoNoticeBodyForLanguage(lang, account string, rec *omemo.StoredAccount, commandPrefix string) string {
	command := omemoNoticeCommand(commandPrefix)
	reason := localizedOMEMOReason(lang, "")
	if rec != nil {
		reason = localizedOMEMOReason(lang, rec.Reason)
	}
	return i18n.Default().Render(lang, i18n.KeyOMEMONoticeDisabled, i18n.Params{
		"account":        account,
		"reason":         reason,
		"status_command": command,
	})
}

func omemoNoticeBody(account string, rec *omemo.StoredAccount, commandPrefix string) string {
	return omemoNoticeBodyForLanguage(string(i18n.English), account, rec, commandPrefix)
}

func omemoNoticeTransactionID(account string, generation uint64) string {
	return identity.StableID("omemo-disabled-notice", account, strconv.FormatUint(generation, 10))
}

func omemoChatEnabledNoticeTransactionID(account identity.JID, chat messaging.Chat) string {
	return identity.StableID("omemo-chat-enabled-notice", account.Bare().String(), chat.PortalID())
}

// HandleOMEMOChatEnabled queues one local Matrix notice in the direct chat's
// portal. It never sends the notice over XMPP, includes no account JIDs or
// device details, and returns before doing Matrix network I/O.
func (c *XMPPClient) HandleOMEMOChatEnabled(_ context.Context, account identity.JID, chat messaging.Chat) error {
	if chat.Kind != messaging.ChatDirect {
		return nil
	}
	if account.IsZero() || !account.Bare().EqualBare(c.Account) {
		return errors.New("cannot deliver OMEMO chat notice for another account")
	}
	if c.UserLogin == nil || c.UserLogin.User == nil || c.Main == nil || c.Main.br == nil {
		return errors.New("cannot deliver OMEMO chat notice without a Matrix user")
	}
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		if err := c.sendOMEMOChatEnabledNotice(ctx, chat); err != nil {
			c.UserLogin.Log.Warn().Err(err).Str("portal", chat.PortalID()).Msg("Failed to deliver OMEMO chat-enabled notice")
		}
	}()
	return nil
}

func (c *XMPPClient) sendOMEMOChatEnabledNotice(ctx context.Context, chat messaging.Chat) error {
	key := portalKey(c.UserLogin.ID, chat)
	var portalMXID id.RoomID
	for attempt := 0; attempt < 50; attempt++ {
		portal, err := c.Main.br.GetExistingPortalByKey(ctx, key)
		if err != nil {
			return fmt.Errorf("find direct portal: %w", err)
		}
		if portal != nil && portal.MXID != "" {
			portalMXID = portal.MXID
			break
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
	if portalMXID == "" {
		return errors.New("direct portal was not created in time")
	}
	content := &event.MessageEventContent{MsgType: event.MsgNotice, Body: c.text(ctx, i18n.KeyOMEMONoticeChatEnabled, nil)}
	extra := &bridgev2.MatrixSendExtra{TransactionID: omemoChatEnabledNoticeTransactionID(c.Account, chat)}
	var lastErr error
	for attempt := 0; attempt < 3; attempt++ {
		if _, err := c.Main.br.Bot.SendMessage(ctx, portalMXID, event.EventMessage, &event.Content{Parsed: content}, extra); err == nil {
			return nil
		} else {
			lastErr = err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(500 * time.Millisecond):
		}
	}
	return fmt.Errorf("send OMEMO chat-enabled notice: %w", lastErr)
}

func (c *XMPPClient) HandleOMEMODisabled(ctx context.Context, account identity.JID, rec *omemo.StoredAccount) error {
	if c.UserLogin == nil || c.UserLogin.User == nil {
		return errors.New("cannot deliver OMEMO notice without a Matrix user")
	}
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	roomID, ok := c.Main.decisions.privateBotRoom(ctx, c.UserLogin.User)
	if !ok {
		return errors.New("no private bridge bot chat is available for the OMEMO notice")
	}
	prefix := ""
	if c.Main != nil && c.Main.br != nil && c.Main.br.Config != nil {
		prefix = c.Main.br.Config.CommandPrefix
	}
	lang := c.effectiveLanguage(ctx)
	reason := localizedOMEMOReason(lang, "")
	if rec != nil {
		reason = localizedOMEMOReason(lang, rec.Reason)
	}
	body := c.text(ctx, i18n.KeyOMEMONoticeDisabled, i18n.Params{"account": account.Bare().String(), "reason": reason, "status_command": omemoNoticeCommand(prefix)})
	var generation uint64
	if rec != nil {
		generation = rec.Generation
	}
	txn := omemoNoticeTransactionID(account.Bare().String(), generation)
	content := &event.MessageEventContent{MsgType: event.MsgNotice, Body: body}
	_, err := c.Main.br.Bot.SendMessage(ctx, roomID, event.EventMessage, &event.Content{Parsed: content},
		&bridgev2.MatrixSendExtra{TransactionID: txn})
	if err != nil {
		return fmt.Errorf("send OMEMO notice: %w", err)
	}
	return nil
}

func (c *Connector) omemoReply(ce *commands.Event, text string) {
	// Account identifiers, fingerprints and trust state belong only in a
	// private chat containing the owner and bridge bot. Commands invoked from
	// portals, groups or a shared management room are redirected to that chat;
	// if none is available, only a generic pointer is sent back.
	if roomID, ok := c.decisions.privateBotRoom(ce.Ctx, ce.User); ok {
		if ce.Portal == nil && ce.RoomID == roomID {
			ce.ReplyAdvanced(text, true, false)
			return
		}
		content := &event.MessageEventContent{MsgType: event.MsgNotice, Body: text}
		if _, err := ce.Bot.SendMessage(ce.Ctx, roomID, event.EventMessage, &event.Content{Parsed: content}, nil); err == nil {
			return
		}
	}
	ce.Reply(c.text(ce.Ctx, ce.User, i18n.KeyOMEMOPrivateOnly, nil))
}

func omemoClients(user *bridgev2.User) []*XMPPClient {
	var out []*XMPPClient
	for _, login := range user.GetUserLogins() {
		if client, ok := login.Client.(*XMPPClient); ok && client.Engine != nil {
			out = append(out, client)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Account.Bare().String() < out[j].Account.Bare().String() })
	return out
}

func findOMEMOClient(user *bridgev2.User, raw string) (*XMPPClient, error) {
	parsed, err := identity.ParseJID(raw)
	if err != nil || parsed.Resource != "" {
		return nil, newLocalizableError(i18n.KeyEnterBareXMPP, "enter a bare XMPP JID")
	}
	for _, client := range omemoClients(user) {
		if client.Account.Bare().String() == parsed.Bare().String() {
			return client, nil
		}
	}
	return nil, newLocalizableError(i18n.KeyNoSuchAccount, "no such XMPP account is logged in for this user")
}

func localizedOMEMOTrustState(lang, state string) string {
	key := i18n.KeyOMEMOTrustStateUnknown
	switch state {
	case omemo.TrustTrusted:
		key = i18n.KeyOMEMOTrustStateTrusted
	case omemo.TrustVerified:
		key = i18n.KeyOMEMOTrustStateVerified
	case omemo.TrustRejected:
		key = i18n.KeyOMEMOTrustStateRejected
	}
	return i18n.Default().Render(lang, key, nil)
}

func formatOMEMOStatusLineForLanguage(lang string, st engine.OMEMOStatus) string {
	l := i18n.Default()
	var b strings.Builder
	fmt.Fprintf(&b, "**%s**: ", st.Account)
	switch st.Status {
	case omemo.StatusActive:
		switch {
		case st.DeviceID != 0 && st.Protocols != "":
			b.WriteString(l.Render(lang, i18n.KeyOMEMOStatusActiveProtocols, i18n.Params{
				"device": st.DeviceID, "protocols": st.Protocols,
			}))
		case st.DeviceID != 0:
			b.WriteString(l.Render(lang, i18n.KeyOMEMOStatusActiveDevice, i18n.Params{"device": st.DeviceID}))
		default:
			b.WriteString(l.Render(lang, i18n.KeyOMEMOStatusActive, nil))
		}
		if st.Fingerprint != "" {
			b.WriteString(l.Render(lang, i18n.KeyOMEMOStatusFingerprint, i18n.Params{"fingerprint": st.Fingerprint}))
		}
	case omemo.StatusPending:
		b.WriteString(l.Render(lang, i18n.KeyOMEMOStatusPending, nil))
	case omemo.StatusDisabled:
		if st.Reason != "" {
			b.WriteString(l.Render(lang, i18n.KeyOMEMOStatusDisabledReason, i18n.Params{
				"reason": localizedOMEMOReason(lang, st.Reason),
			}))
		} else {
			b.WriteString(l.Render(lang, i18n.KeyOMEMOStatusDisabled, nil))
		}
		if !st.UpdatedAt.IsZero() {
			b.WriteString(l.Render(lang, i18n.KeyOMEMOStatusSince, i18n.Params{
				"time": st.UpdatedAt.UTC().Format(time.RFC3339),
			}))
		}
		if st.Detail != "" {
			b.WriteString(l.Render(lang, i18n.KeyOMEMOStatusDetail, i18n.Params{"detail": st.Detail}))
		}
		if st.Reason != omemo.ReasonUserDisabled {
			b.WriteString(l.Render(lang, i18n.KeyOMEMOStatusRetry, nil))
		}
	default:
		b.WriteString(l.Render(lang, i18n.KeyOMEMOStatusUnknown, nil))
	}
	return b.String()
}

func formatOMEMOStatusLine(st engine.OMEMOStatus) string {
	return formatOMEMOStatusLineForLanguage(string(i18n.English), st)
}

func (c *Connector) commandOMEMO(ce *commands.Event) {
	if len(ce.Args) == 0 {
		c.commandOMEMOStatus(ce, nil)
		return
	}
	sub := strings.ToLower(ce.Args[0])
	args := ce.Args[1:]
	switch sub {
	case "status", "state":
		c.commandOMEMOStatus(ce, args)
	case "enable":
		c.commandOMEMOEnable(ce, args, true)
	case "disable":
		c.commandOMEMOEnable(ce, args, false)
	case "devices":
		c.commandOMEMODevices(ce, args)
	case "trust", "verify", "reject":
		c.commandOMEMOTrust(ce, sub, args)
	case "reset":
		c.commandOMEMOReset(ce, args)
	case "chat", "mode":
		c.commandOMEMOChat(ce, args)
	default:
		c.omemoReply(ce, c.text(ce.Ctx, ce.User, i18n.KeyOMEMOUsage, nil))
	}
}

func (c *Connector) commandOMEMOStatus(ce *commands.Event, args []string) {
	var clients []*XMPPClient
	if len(args) > 0 {
		client, err := findOMEMOClient(ce.User, args[0])
		if err != nil {
			c.omemoReply(ce, c.errorText(ce.Ctx, ce.User, err))
			return
		}
		clients = []*XMPPClient{client}
	} else {
		clients = omemoClients(ce.User)
	}
	if len(clients) == 0 {
		c.omemoReply(ce, c.text(ce.Ctx, ce.User, i18n.KeyNoAccounts, nil))
		return
	}
	ctx, cancel := context.WithTimeout(ce.Ctx, 15*time.Second)
	defer cancel()
	var lines []string
	for _, client := range clients {
		st, err := client.Engine.OMEMOStatus(ctx)
		if err != nil {
			lines = append(lines, c.text(ce.Ctx, ce.User, i18n.KeyOMEMOStatusUnavailable, i18n.Params{"account": client.Account.Bare().String(), "error": err}))
			continue
		}
		lines = append(lines, formatOMEMOStatusLineForLanguage(c.effectiveLanguageForUser(ce.Ctx, ce.User), st))
	}
	c.omemoReply(ce, strings.Join(lines, "\n\n"))
}

func (c *Connector) commandOMEMOEnable(ce *commands.Event, args []string, enable bool) {
	var client *XMPPClient
	var err error
	clients := omemoClients(ce.User)
	if len(args) > 0 {
		client, err = findOMEMOClient(ce.User, args[0])
		if err != nil {
			c.omemoReply(ce, c.errorText(ce.Ctx, ce.User, err))
			return
		}
	} else if len(clients) == 1 {
		client = clients[0]
	} else if len(clients) == 0 {
		c.omemoReply(ce, c.text(ce.Ctx, ce.User, i18n.KeyNoAccounts, nil))
		return
	} else {
		c.omemoReply(ce, c.text(ce.Ctx, ce.User, i18n.KeyMultipleAccounts, nil))
		return
	}
	ctx, cancel := context.WithTimeout(ce.Ctx, 40*time.Second)
	defer cancel()
	if enable {
		if err := client.Engine.EnableOMEMO(ctx); err != nil {
			st, _ := client.Engine.OMEMOStatus(ctx)
			if st.Status != "" {
				c.omemoReply(ce, c.text(ce.Ctx, ce.User, i18n.KeyOMEMOCouldNotEnableWithStatus, i18n.Params{"account": client.Account.Bare().String(), "error": err, "status": formatOMEMOStatusLineForLanguage(c.effectiveLanguageForUser(ce.Ctx, ce.User), st)}))
			} else {
				c.omemoReply(ce, c.text(ce.Ctx, ce.User, i18n.KeyOMEMOCouldNotEnable, i18n.Params{"account": client.Account.Bare().String(), "error": err}))
			}
			return
		}
		// If the account is offline, setup starts on the next connection.
		st, _ := client.Engine.OMEMOStatus(ctx)
		c.omemoReply(ce, formatOMEMOStatusLineForLanguage(c.effectiveLanguageForUser(ce.Ctx, ce.User), st))
		return
	}
	if err := client.Engine.DisableOMEMO(ctx); err != nil {
		c.omemoReply(ce, c.text(ce.Ctx, ce.User, i18n.KeyOMEMOCouldNotDisable, i18n.Params{"account": client.Account.Bare().String(), "error": err}))
		return
	}
	st, _ := client.Engine.OMEMOStatus(ctx)
	c.omemoReply(ce, formatOMEMOStatusLineForLanguage(c.effectiveLanguageForUser(ce.Ctx, ce.User), st))
}

func (c *Connector) commandOMEMODevices(ce *commands.Event, args []string) {
	var clients []*XMPPClient
	if len(args) > 0 {
		client, err := findOMEMOClient(ce.User, args[0])
		if err != nil {
			c.omemoReply(ce, c.errorText(ce.Ctx, ce.User, err))
			return
		}
		clients = []*XMPPClient{client}
	} else {
		clients = omemoClients(ce.User)
	}
	if len(clients) == 0 {
		c.omemoReply(ce, c.text(ce.Ctx, ce.User, i18n.KeyNoAccounts, nil))
		return
	}
	ctx, cancel := context.WithTimeout(ce.Ctx, 15*time.Second)
	defer cancel()
	var lines []string
	for _, client := range clients {
		devices, err := client.Engine.OMEMODevices(ctx)
		if err != nil {
			lines = append(lines, c.text(ce.Ctx, ce.User, i18n.KeyOMEMOJustifications, i18n.Params{"account": client.Account.Bare().String(), "error": err}))
			continue
		}
		if len(devices) == 0 {
			lines = append(lines, c.text(ce.Ctx, ce.User, i18n.KeyOMEMODevicesNone, i18n.Params{"account": client.Account.Bare().String()}))
			continue
		}
		var section strings.Builder
		section.WriteString(c.text(ce.Ctx, ce.User, i18n.KeyOMEMODevicesHeader, i18n.Params{"account": client.Account.Bare().String()}))
		if len(devices) > 100 {
			devices = devices[:100]
			section.WriteString(c.text(ce.Ctx, ce.User, i18n.KeyOMEMODevicesTruncated, nil))
		}
		for _, d := range devices {
			section.WriteString(c.text(ce.Ctx, ce.User, i18n.KeyOMEMODevicesItem, i18n.Params{"jid": d.JID, "device": d.DeviceID, "state": localizedOMEMOTrustState(c.effectiveLanguageForUser(ce.Ctx, ce.User), d.State), "protocol": d.Protocol}))
			if d.Label != "" {
				section.WriteString(c.text(ce.Ctx, ce.User, i18n.KeyOMEMODevicesLabel, i18n.Params{"label": d.Label}))
			}
			if d.Fingerprint != "" {
				section.WriteString(c.text(ce.Ctx, ce.User, i18n.KeyOMEMODevicesFingerprint, i18n.Params{"fingerprint": d.Fingerprint}))
			}
		}
		lines = append(lines, section.String())
	}
	c.omemoReply(ce, strings.Join(lines, "\n\n"))
}

func omemoDeviceArgs(args []string) (string, uint32, bool) {
	if len(args) < 2 {
		return "", 0, false
	}
	parsed, err := identity.ParseJID(args[0])
	if err != nil || parsed.Resource != "" || parsed.Local == "" {
		return "", 0, false
	}
	id, err := strconv.ParseUint(args[1], 10, 32)
	if err != nil || id == 0 || id > 0x7fffffff {
		return "", 0, false
	}
	return parsed.Bare().String(), uint32(id), true
}

func (c *Connector) commandOMEMOTrust(ce *commands.Event, action string, args []string) {
	if len(args) < 2 || len(args) > 4 {
		c.omemoReply(ce, c.text(ce.Ctx, ce.User, i18n.KeyOMEMOTrustUsage, nil))
		return
	}
	jid, device, ok := omemoDeviceArgs(args[:2])
	if !ok {
		c.omemoReply(ce, c.text(ce.Ctx, ce.User, i18n.KeyPeerDeviceArgs, nil))
		return
	}
	protocol := ""
	accountArg := ""
	for _, arg := range args[2:] {
		switch strings.ToLower(arg) {
		case "omemo2", "2":
			if protocol != "" {
				c.omemoReply(ce, c.text(ce.Ctx, ce.User, i18n.KeyOMEMOTrustDuplicateProtocol, nil))
				return
			}
			protocol = omemo.Protocol2
			continue
		case "omemo0", "legacy", "0":
			if protocol != "" {
				c.omemoReply(ce, c.text(ce.Ctx, ce.User, i18n.KeyOMEMOTrustDuplicateProtocol, nil))
				return
			}
			protocol = omemo.ProtocolLegacy
			continue
		}
		if accountArg != "" {
			c.omemoReply(ce, c.text(ce.Ctx, ce.User, i18n.KeyOMEMOTrustDuplicateAccount, nil))
			return
		}
		if parsed, err := identity.ParseJID(arg); err != nil || parsed.Resource != "" || parsed.Local == "" {
			c.omemoReply(ce, c.text(ce.Ctx, ce.User, i18n.KeyOMEMOTrustBadProtocol, nil))
			return
		} else {
			accountArg = parsed.Bare().String()
		}
	}
	clients := omemoClients(ce.User)
	if accountArg != "" {
		client, findErr := findOMEMOClient(ce.User, accountArg)
		if findErr != nil {
			c.omemoReply(ce, c.errorText(ce.Ctx, ce.User, findErr))
			return
		}
		clients = []*XMPPClient{client}
	}
	if len(clients) == 0 {
		c.omemoReply(ce, c.text(ce.Ctx, ce.User, i18n.KeyNoAccounts, nil))
		return
	}
	state := omemo.TrustTrusted
	switch action {
	case "verify":
		state = omemo.TrustVerified
	case "reject":
		state = omemo.TrustRejected
	}
	ctx, cancel := context.WithTimeout(ce.Ctx, 15*time.Second)
	defer cancel()
	var applied int
	var lastErr error
	var changed []*XMPPClient
	for _, client := range clients {
		if err := client.Engine.SetOMEMOTrustProtocol(ctx, jid, device, protocol, state); err == nil {
			applied++
			changed = append(changed, client)
		} else {
			lastErr = err
		}
	}
	if applied == 0 {
		c.omemoReply(ce, c.text(ce.Ctx, ce.User, i18n.KeyOMEMOCouldNotUpdate, i18n.Params{"jid": jid, "device": device, "error": lastErr}))
		return
	}
	c.omemoReply(ce, c.text(ce.Ctx, ce.User, i18n.KeyOMEMOUpdated, i18n.Params{"jid": jid, "device": device, "state": localizedOMEMOTrustState(c.effectiveLanguageForUser(ce.Ctx, ce.User), state), "count": applied}))
	for _, client := range changed {
		peer, parseErr := identity.ParseJID(jid)
		if parseErr != nil {
			continue
		}
		chat := messaging.DirectChat(peer.Bare())
		if state == omemo.TrustRejected {
			if client.peerHasTrustedOMEMODevice(ctx, chat.Peer.Bare().String()) {
				_, _ = client.requeueBlockedSends(ctx, chat)
			} else {
				_, _ = client.discardBlockedSends(ctx, chat, "OMEMO device rejected")
			}
		} else {
			_, _ = client.requeueBlockedSends(ctx, chat)
		}
		c.decisions.reconcileScopes(ctx, ce.User, c.decisions.scopesForChat(client.Account.Bare().String(), chat))
	}
}

func formatOMEMOChatModeForLanguage(lang, mode string) string {
	l := i18n.Default()
	switch mode {
	case omemo.ChatEncrypted:
		return l.Render(lang, i18n.KeyOMEMOChatModeEncrypted, nil)
	case omemo.ChatPlaintext:
		return l.Render(lang, i18n.KeyOMEMOChatModePlaintext, nil)
	default:
		return l.Render(lang, i18n.KeyOMEMOChatModeAuto, nil)
	}
}

func formatOMEMOChatMode(mode string) string {
	return formatOMEMOChatModeForLanguage(string(i18n.English), mode)
}

func parseOMEMOChatMode(raw string) (string, bool) {
	switch strings.ToLower(raw) {
	case "auto", "automatic":
		return omemo.ChatAuto, true
	case "encrypted", "required", "on":
		return omemo.ChatEncrypted, true
	case "plaintext", "plain", "cleartext", "off":
		return omemo.ChatPlaintext, true
	default:
		return "", false
	}
}

func (c *Connector) commandOMEMOChat(ce *commands.Event, args []string) {
	if len(args) == 0 || len(args) > 3 {
		c.omemoReply(ce, c.text(ce.Ctx, ce.User, i18n.KeyOMEMOChatUsage, nil))
		return
	}
	peer, err := identity.ParseJID(args[0])
	if err != nil || !peer.IsBare() || peer.Local == "" {
		c.omemoReply(ce, c.text(ce.Ctx, ce.User, i18n.KeyEnterPeerJID, nil))
		return
	}
	chat := messaging.DirectChat(peer)
	mode, setMode := "", false
	accountArg := ""
	if len(args) >= 2 {
		if parsed, ok := parseOMEMOChatMode(args[1]); ok {
			mode, setMode = parsed, true
			if len(args) == 3 {
				accountArg = args[2]
			}
		} else if len(args) == 2 {
			accountArg = args[1]
		} else {
			c.omemoReply(ce, c.text(ce.Ctx, ce.User, i18n.KeyOMEMOChatModeError, i18n.Params{"usage": c.text(ce.Ctx, ce.User, i18n.KeyOMEMOChatUsage, nil)}))
			return
		}
	}
	clients := omemoClients(ce.User)
	if accountArg != "" {
		client, findErr := findOMEMOClient(ce.User, accountArg)
		if findErr != nil {
			c.omemoReply(ce, c.errorText(ce.Ctx, ce.User, findErr))
			return
		}
		clients = []*XMPPClient{client}
	} else if setMode && len(clients) > 1 {
		c.omemoReply(ce, c.text(ce.Ctx, ce.User, i18n.KeyMultipleAccounts, nil))
		return
	}
	if len(clients) == 0 {
		c.omemoReply(ce, c.text(ce.Ctx, ce.User, i18n.KeyNoAccounts, nil))
		return
	}
	ctx, cancel := context.WithTimeout(ce.Ctx, 15*time.Second)
	defer cancel()
	var lines []string
	for _, client := range clients {
		if setMode {
			if err := client.Engine.SetOMEMOChatMode(ctx, chat, mode); err != nil {
				lines = append(lines, c.text(ce.Ctx, ce.User, i18n.KeyOMEMOChatPolicyUpdateFailed, i18n.Params{"account": client.Account.Bare().String(), "peer": peer.String(), "error": err}))
				continue
			}
			if mode == omemo.ChatPlaintext {
				chat := messaging.DirectChat(peer.Bare())
				c.decisions.clearScopes(ctx, ce.User, c.decisions.scopesForChat(client.Account.Bare().String(), chat),
					i18n.KeyDecisionRetiredPlaintext)
				if _, requeueErr := client.requeueBlockedSends(ctx, chat); requeueErr != nil {
					client.UserLogin.Log.Warn().Err(requeueErr).Str("portal", chat.PortalID()).Msg("Failed to requeue blocked sends for plaintext chat")
				}
			}
		}
		current, err := client.Engine.OMEMOChatMode(ctx, chat)
		if err != nil {
			lines = append(lines, c.text(ce.Ctx, ce.User, i18n.KeyOMEMOChatPolicyReadFailed, i18n.Params{"account": client.Account.Bare().String(), "peer": peer.String(), "error": err}))
			continue
		}
		lines = append(lines, c.text(ce.Ctx, ce.User, i18n.KeyOMEMOChatPolicyLine, i18n.Params{"account": client.Account.Bare().String(), "peer": peer.String(), "mode": formatOMEMOChatModeForLanguage(c.effectiveLanguageForUser(ce.Ctx, ce.User), current)}))
	}
	if setMode && mode == omemo.ChatPlaintext {
		lines = append(lines, c.text(ce.Ctx, ce.User, i18n.KeyOMEMOChatPlaintextWarning, nil))
	}
	c.omemoReply(ce, strings.Join(lines, "\n\n"))
}

func (c *Connector) commandOMEMOReset(ce *commands.Event, args []string) {
	if len(args) < 2 {
		c.omemoReply(ce, c.text(ce.Ctx, ce.User, i18n.KeyOMEMOResetUsage, nil))
		return
	}
	jid, device, ok := omemoDeviceArgs(args[:2])
	if !ok {
		c.omemoReply(ce, c.text(ce.Ctx, ce.User, i18n.KeyPeerDeviceArgs, nil))
		return
	}
	clients := omemoClients(ce.User)
	if len(clients) == 0 {
		c.omemoReply(ce, c.text(ce.Ctx, ce.User, i18n.KeyNoAccounts, nil))
		return
	}
	ctx, cancel := context.WithTimeout(ce.Ctx, 15*time.Second)
	defer cancel()
	var applied int
	var lastErr error
	for _, client := range clients {
		if err := client.Engine.ResetOMEMODevice(ctx, jid, device); err == nil {
			applied++
		} else {
			lastErr = err
		}
	}
	if applied == 0 {
		c.omemoReply(ce, c.text(ce.Ctx, ce.User, i18n.KeyOMEMOCouldNotReset, i18n.Params{"jid": jid, "device": device, "error": lastErr}))
		return
	}
	c.omemoReply(ce, c.text(ce.Ctx, ce.User, i18n.KeyOMEMOResetDone, i18n.Params{"jid": jid, "device": device, "count": applied}))
}
