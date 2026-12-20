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

	"github.com/mautrix-xmpp/mautrix-xmpp/src/engine"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/messaging"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/omemo"
)

func omemoReasonText(reason string) string {
	switch reason {
	case omemo.ReasonUnsupported:
		return "the XMPP server does not support the required OMEMO PEP features"
	case omemo.ReasonSetupFailed:
		return "setting up OMEMO keys or PEP nodes failed"
	case omemo.ReasonIntegrity:
		return "the stored OMEMO keys could not be decrypted"
	case omemo.ReasonUserDisabled:
		return "it was disabled by the account owner"
	default:
		return "OMEMO is unavailable"
	}
}

func omemoNoticeCommand(command string) string {
	prefix := "!xmpp"
	if command != "" {
		prefix = command
	}
	return fmt.Sprintf("%s omemo", prefix)
}

func omemoNoticeBody(account string, rec *omemo.StoredAccount, commandPrefix string) string {
	command := omemoNoticeCommand(commandPrefix)
	reason := "OMEMO is unavailable"
	if rec != nil {
		reason = omemoReasonText(rec.Reason)
	}
	return fmt.Sprintf("OMEMO was disabled for XMPP account %s because %s. "+
		"Encrypted XMPP messages for this account will not be decrypted and replies will not be sent in plaintext. "+
		"Use `%s status` to inspect it and `%s enable %s` to try again.",
		account, reason, command, command, account)
}

func omemoNoticeTransactionID(account string, generation uint64) string {
	return identity.StableID("omemo-disabled-notice", account, strconv.FormatUint(generation, 10))
}

const omemoChatEnabledNoticeBody = "OMEMO encryption is now enabled for this chat. Messages you send here will be encrypted on XMPP."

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
	content := &event.MessageEventContent{MsgType: event.MsgNotice, Body: omemoChatEnabledNoticeBody}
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
	roomID, ok := c.Main.decisions.privateBotRoom(ctx, c.UserLogin.User)
	if !ok {
		return errors.New("no private bridge bot chat is available for the OMEMO notice")
	}
	prefix := ""
	if c.Main != nil && c.Main.br != nil && c.Main.br.Config != nil {
		prefix = c.Main.br.Config.CommandPrefix
	}
	body := omemoNoticeBody(account.Bare().String(), rec, prefix)
	txn := omemoNoticeTransactionID(account.Bare().String(), rec.Generation)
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
	ce.Reply("OMEMO details can only be shown in a private chat with the bridge bot. Open a private bridge bot chat and try again.")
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
		return nil, errors.New("enter a bare XMPP JID")
	}
	for _, client := range omemoClients(user) {
		if client.Account.Bare().String() == parsed.Bare().String() {
			return client, nil
		}
	}
	return nil, errors.New("no such XMPP account is logged in for this user")
}

func formatOMEMOStatusLine(st engine.OMEMOStatus) string {
	var b strings.Builder
	fmt.Fprintf(&b, "**%s**: ", st.Account)
	switch st.Status {
	case omemo.StatusActive:
		b.WriteString("OMEMO active")
		if st.DeviceID != 0 {
			fmt.Fprintf(&b, " (device %d", st.DeviceID)
			if st.Protocols != "" {
				fmt.Fprintf(&b, ", %s", st.Protocols)
			}
			b.WriteString(")")
		}
		if st.Fingerprint != "" {
			fmt.Fprintf(&b, "\n  fingerprint: `%s`", st.Fingerprint)
		}
	case omemo.StatusPending:
		b.WriteString("OMEMO setup pending")
	case omemo.StatusDisabled:
		b.WriteString("OMEMO disabled")
		if st.Reason != "" {
			fmt.Fprintf(&b, " (%s)", omemoReasonText(st.Reason))
		}
		if !st.UpdatedAt.IsZero() {
			fmt.Fprintf(&b, " since %s", st.UpdatedAt.UTC().Format(time.RFC3339))
		}
		if st.Detail != "" {
			fmt.Fprintf(&b, "\n  detail: %s", st.Detail)
		}
		if st.Reason != omemo.ReasonUserDisabled {
			b.WriteString("\n  Use the `omemo enable` command with this account JID to try again.")
		}
	default:
		b.WriteString("unknown OMEMO state")
	}
	return b.String()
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
		c.omemoReply(ce, "Usage: omemo <status|enable|disable|devices|trust|verify|reject|reset|chat> [args]")
	}
}

func (c *Connector) commandOMEMOStatus(ce *commands.Event, args []string) {
	var clients []*XMPPClient
	if len(args) > 0 {
		client, err := findOMEMOClient(ce.User, args[0])
		if err != nil {
			c.omemoReply(ce, err.Error())
			return
		}
		clients = []*XMPPClient{client}
	} else {
		clients = omemoClients(ce.User)
	}
	if len(clients) == 0 {
		c.omemoReply(ce, "No XMPP accounts are logged in for this user.")
		return
	}
	ctx, cancel := context.WithTimeout(ce.Ctx, 15*time.Second)
	defer cancel()
	var lines []string
	for _, client := range clients {
		st, err := client.Engine.OMEMOStatus(ctx)
		if err != nil {
			lines = append(lines, fmt.Sprintf("**%s**: OMEMO unavailable (%v)", client.Account.Bare().String(), err))
			continue
		}
		lines = append(lines, formatOMEMOStatusLine(st))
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
			c.omemoReply(ce, err.Error())
			return
		}
	} else if len(clients) == 1 {
		client = clients[0]
	} else if len(clients) == 0 {
		c.omemoReply(ce, "No XMPP accounts are logged in for this user.")
		return
	} else {
		c.omemoReply(ce, "Multiple XMPP accounts are logged in; specify the bare JID of the account.")
		return
	}
	ctx, cancel := context.WithTimeout(ce.Ctx, 40*time.Second)
	defer cancel()
	if enable {
		if err := client.Engine.EnableOMEMO(ctx); err != nil {
			st, _ := client.Engine.OMEMOStatus(ctx)
			if st.Status != "" {
				c.omemoReply(ce, fmt.Sprintf("Could not enable OMEMO for %s: %v\n\n%s", client.Account.Bare().String(), err, formatOMEMOStatusLine(st)))
			} else {
				c.omemoReply(ce, fmt.Sprintf("Could not enable OMEMO for %s: %v", client.Account.Bare().String(), err))
			}
			return
		}
		// If the account is offline, setup starts on the next connection.
		st, _ := client.Engine.OMEMOStatus(ctx)
		c.omemoReply(ce, formatOMEMOStatusLine(st))
		return
	}
	if err := client.Engine.DisableOMEMO(ctx); err != nil {
		c.omemoReply(ce, fmt.Sprintf("Could not disable OMEMO for %s: %v", client.Account.Bare().String(), err))
		return
	}
	st, _ := client.Engine.OMEMOStatus(ctx)
	c.omemoReply(ce, formatOMEMOStatusLine(st))
}

func (c *Connector) commandOMEMODevices(ce *commands.Event, args []string) {
	var clients []*XMPPClient
	if len(args) > 0 {
		client, err := findOMEMOClient(ce.User, args[0])
		if err != nil {
			c.omemoReply(ce, err.Error())
			return
		}
		clients = []*XMPPClient{client}
	} else {
		clients = omemoClients(ce.User)
	}
	if len(clients) == 0 {
		c.omemoReply(ce, "No XMPP accounts are logged in for this user.")
		return
	}
	ctx, cancel := context.WithTimeout(ce.Ctx, 15*time.Second)
	defer cancel()
	var lines []string
	for _, client := range clients {
		devices, err := client.Engine.OMEMODevices(ctx)
		if err != nil {
			lines = append(lines, fmt.Sprintf("**%s**: %v", client.Account.Bare().String(), err))
			continue
		}
		if len(devices) == 0 {
			lines = append(lines, fmt.Sprintf("**%s**: no OMEMO devices recorded yet", client.Account.Bare().String()))
			continue
		}
		var section strings.Builder
		fmt.Fprintf(&section, "**%s** OMEMO devices:", client.Account.Bare().String())
		if len(devices) > 100 {
			devices = devices[:100]
			section.WriteString(" (showing first 100)")
		}
		for _, d := range devices {
			fmt.Fprintf(&section, "\n- `%s` device %d [%s] %s", d.JID, d.DeviceID, d.State, d.Protocol)
			if d.Label != "" {
				fmt.Fprintf(&section, " label: %s", d.Label)
			}
			if d.Fingerprint != "" {
				fmt.Fprintf(&section, "\n  fingerprint: `%s`", d.Fingerprint)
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
		c.omemoReply(ce, "Usage: omemo <trust|verify|reject> <peer bare JID> <device id> [omemo2|omemo0] [account bare JID]")
		return
	}
	jid, device, ok := omemoDeviceArgs(args[:2])
	if !ok {
		c.omemoReply(ce, "Enter a peer bare JID and a positive device id.")
		return
	}
	protocol := ""
	accountArg := ""
	for _, arg := range args[2:] {
		switch strings.ToLower(arg) {
		case "omemo2", "2":
			if protocol != "" {
				c.omemoReply(ce, "Protocol must be specified only once.")
				return
			}
			protocol = omemo.Protocol2
			continue
		case "omemo0", "legacy", "0":
			if protocol != "" {
				c.omemoReply(ce, "Protocol must be specified only once.")
				return
			}
			protocol = omemo.ProtocolLegacy
			continue
		}
		if accountArg != "" {
			c.omemoReply(ce, "Account must be specified only once.")
			return
		}
		if parsed, err := identity.ParseJID(arg); err != nil || parsed.Resource != "" || parsed.Local == "" {
			c.omemoReply(ce, "Protocol must be omemo2 or omemo0, followed by an optional account bare JID.")
			return
		} else {
			accountArg = parsed.Bare().String()
		}
	}
	clients := omemoClients(ce.User)
	if accountArg != "" {
		client, findErr := findOMEMOClient(ce.User, accountArg)
		if findErr != nil {
			c.omemoReply(ce, findErr.Error())
			return
		}
		clients = []*XMPPClient{client}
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
		c.omemoReply(ce, fmt.Sprintf("Could not update OMEMO device %s/%d: %v", jid, device, lastErr))
		return
	}
	c.omemoReply(ce, fmt.Sprintf("OMEMO device %s/%d is now %s for %d account(s).", jid, device, state, applied))
	for _, client := range changed {
		chat := messaging.DirectChat(identity.MustParseJID(jid))
		c.decisions.reconcileScopes(ctx, ce.User, c.decisions.scopesForChat(client.Account.Bare().String(), chat))
	}
}

func formatOMEMOChatMode(mode string) string {
	switch mode {
	case omemo.ChatEncrypted:
		return "encrypted (required; fails rather than sending plaintext)"
	case omemo.ChatPlaintext:
		return "plaintext (explicit cleartext on XMPP)"
	default:
		return "automatic (encrypt when the peer supports OMEMO, then stay encrypted)"
	}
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
	const usage = "Usage: omemo chat <peer bare JID> [auto|encrypted|plaintext] [account bare JID]"
	if len(args) == 0 || len(args) > 3 {
		c.omemoReply(ce, usage)
		return
	}
	peer, err := identity.ParseJID(args[0])
	if err != nil || !peer.IsBare() || peer.Local == "" {
		c.omemoReply(ce, "Enter a peer bare JID.")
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
			c.omemoReply(ce, "Mode must be auto, encrypted or plaintext.\n\n"+usage)
			return
		}
	}
	clients := omemoClients(ce.User)
	if accountArg != "" {
		client, findErr := findOMEMOClient(ce.User, accountArg)
		if findErr != nil {
			c.omemoReply(ce, findErr.Error())
			return
		}
		clients = []*XMPPClient{client}
	} else if setMode && len(clients) > 1 {
		c.omemoReply(ce, "Multiple XMPP accounts are logged in; specify the bare JID of the account.")
		return
	}
	if len(clients) == 0 {
		c.omemoReply(ce, "No XMPP accounts are logged in for this user.")
		return
	}
	ctx, cancel := context.WithTimeout(ce.Ctx, 15*time.Second)
	defer cancel()
	var lines []string
	for _, client := range clients {
		if setMode {
			if err := client.Engine.SetOMEMOChatMode(ctx, chat, mode); err != nil {
				lines = append(lines, fmt.Sprintf("**%s**: could not update policy for %s: %v", client.Account.Bare().String(), peer.String(), err))
				continue
			}
			if mode == omemo.ChatPlaintext {
				chat := messaging.DirectChat(peer.Bare())
				c.decisions.clearScopes(ctx, ce.User, c.decisions.scopesForChat(client.Account.Bare().String(), chat),
					"This OMEMO decision is no longer needed because this chat uses plaintext.")
			}
		}
		current, err := client.Engine.OMEMOChatMode(ctx, chat)
		if err != nil {
			lines = append(lines, fmt.Sprintf("**%s**: could not read policy for %s: %v", client.Account.Bare().String(), peer.String(), err))
			continue
		}
		lines = append(lines, fmt.Sprintf("**%s** → `%s`: %s", client.Account.Bare().String(), peer.String(), formatOMEMOChatMode(current)))
	}
	if setMode && mode == omemo.ChatPlaintext {
		lines = append(lines, "Warning: messages sent in a plaintext chat are not encrypted on XMPP and are visible to the XMPP server.")
	}
	c.omemoReply(ce, strings.Join(lines, "\n\n"))
}

func (c *Connector) commandOMEMOReset(ce *commands.Event, args []string) {
	if len(args) < 2 {
		c.omemoReply(ce, "Usage: omemo reset <peer bare JID> <device id>")
		return
	}
	jid, device, ok := omemoDeviceArgs(args[:2])
	if !ok {
		c.omemoReply(ce, "Enter a peer bare JID and a positive device id.")
		return
	}
	ctx, cancel := context.WithTimeout(ce.Ctx, 15*time.Second)
	defer cancel()
	var applied int
	var lastErr error
	for _, client := range omemoClients(ce.User) {
		if err := client.Engine.ResetOMEMODevice(ctx, jid, device); err == nil {
			applied++
		} else {
			lastErr = err
		}
	}
	if applied == 0 {
		c.omemoReply(ce, fmt.Sprintf("Could not reset OMEMO device %s/%d: %v", jid, device, lastErr))
		return
	}
	c.omemoReply(ce, fmt.Sprintf("Forgot pinned OMEMO session and identity for %s/%d on %d account(s). The next message will pin it as an untrusted device again.", jid, device, applied))
}
