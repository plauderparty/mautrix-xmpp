package connector

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"unicode"

	"maunium.net/go/mautrix/bridgev2"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/connector/i18n"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/engine"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/decisions"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/messaging"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/omemo"
)

// maxOMEMODecisionDevices bounds one Matrix prompt. Normal contacts have a
// handful of devices; this keeps pathological PEP device lists within a
// single editable event. Any remaining devices are prompted after the next
// send attempt instead of being approved without being shown.
const maxOMEMODecisionDevices = 64

type omemoDecisionDevice struct {
	JID         string `json:"jid"`
	Protocol    string `json:"protocol"`
	DeviceID    uint32 `json:"device_id"`
	Fingerprint string `json:"fingerprint"`
}

type omemoDecisionPayload struct {
	Devices []omemoDecisionDevice `json:"devices"`
	// Replay indicates the prompt came from a redacted message whose saved
	// content will be replayed automatically after approval.
	Replay bool `json:"replay,omitempty"`
}

type omemoDecisionHandler struct {
	connector *Connector
}

func contactDecisionScope(account, peer string) string {
	return identity.StableID("contact-decision-scope", account, peer)
}

func omemoDecisionRequestID(owner, account, scope string) string {
	return decisionRequestID(owner, account, decisions.KindOMEMODevice, scope, "contact")
}

func (h *omemoDecisionHandler) Kind() string { return decisions.KindOMEMODevice }

func (h *omemoDecisionHandler) ScopesForChat(account string, chat messaging.Chat) []string {
	if chat.Kind != messaging.ChatDirect {
		return nil
	}
	return []string{contactDecisionScope(account, chat.Peer.Bare().String())}
}

func (h *omemoDecisionHandler) CaptureFailure(ctx context.Context, client *XMPPClient, chat messaging.Chat, cause error) []decisions.Request {
	var untrusted *engine.OMEMOUntrustedError
	if !errors.As(cause, &untrusted) || len(untrusted.Devices) == 0 || chat.Kind != messaging.ChatDirect {
		return nil
	}
	eng := client.getEngine()
	if eng == nil {
		return nil
	}
	statuses, err := eng.OMEMODevices(ctx)
	if err != nil {
		return nil
	}
	owner := client.UserLogin.User
	account := client.Account.Bare().String()
	peer := chat.Peer.Bare().String()
	scope := contactDecisionScope(account, peer)
	var devices []omemoDecisionDevice
	for _, status := range statuses {
		if status.JID != peer || status.State != omemo.TrustUnknown || status.Fingerprint == "" {
			continue
		}
		devices = append(devices, omemoDecisionDevice{
			JID: status.JID, Protocol: status.Protocol, DeviceID: status.DeviceID, Fingerprint: status.Fingerprint,
		})
	}
	devices, err = normalizeOMEMODecisionDevices(devices, 0)
	if err != nil || len(devices) == 0 {
		return nil
	}
	if len(devices) > maxOMEMODecisionDevices {
		devices = devices[:maxOMEMODecisionDevices]
	}
	replay := false
	if client.Main != nil && client.Main.Store != nil && client.UserLogin != nil {
		rows, rowsErr := client.Main.Store.ListBlockedSendsForPortal(ctx, string(client.UserLogin.ID), chat.PortalID())
		replay = rowsErr == nil && len(rows) > 0
	}
	payload, err := json.Marshal(omemoDecisionPayload{Devices: devices, Replay: replay})
	if err != nil {
		return nil
	}
	return []decisions.Request{{
		ID:         omemoDecisionRequestID(string(owner.MXID), account, scope),
		Owner:      string(owner.MXID),
		Account:    account,
		Kind:       decisions.KindOMEMODevice,
		Scope:      scope,
		Payload:    payload,
		DirectPeer: peer,
	}}
}

// normalizeOMEMODecisionDevices validates a prompt snapshot and returns it in
// a stable order. A prompt always targets one bare peer and unique
// protocol/device pairs.
func normalizeOMEMODecisionDevices(in []omemoDecisionDevice, maxDevices int) ([]omemoDecisionDevice, error) {
	if len(in) == 0 {
		return nil, errors.New("OMEMO decision payload is empty")
	}
	out := make([]omemoDecisionDevice, 0, len(in))
	seen := make(map[string]string, len(in))
	var peer string
	for _, device := range in {
		parsed, err := identity.ParseJID(device.JID)
		if err != nil || parsed.Resource != "" || parsed.Local == "" {
			return nil, errors.New("OMEMO decision payload has an invalid JID")
		}
		if device.Protocol != omemo.Protocol2 && device.Protocol != omemo.ProtocolLegacy {
			return nil, errors.New("OMEMO decision payload has an invalid protocol")
		}
		if !omemo.ValidDeviceID(device.DeviceID) || device.Fingerprint == "" {
			return nil, errors.New("OMEMO decision payload is incomplete")
		}
		jid := parsed.Bare().String()
		if peer == "" {
			peer = jid
		} else if peer != jid {
			return nil, errors.New("OMEMO decision payload spans multiple contacts")
		}
		key := device.Protocol + "\x00" + jid + "\x00" + strconv.FormatUint(uint64(device.DeviceID), 10)
		if previous, exists := seen[key]; exists {
			if previous != device.Fingerprint {
				return nil, errors.New("OMEMO decision payload has conflicting fingerprints")
			}
			continue
		}
		seen[key] = device.Fingerprint
		device.JID = jid
		out = append(out, device)
	}
	if maxDevices > 0 && len(out) > maxDevices {
		return nil, errors.New("OMEMO decision payload has too many devices")
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].JID != out[j].JID {
			return out[i].JID < out[j].JID
		}
		if out[i].DeviceID != out[j].DeviceID {
			return out[i].DeviceID < out[j].DeviceID
		}
		return out[i].Protocol < out[j].Protocol
	})
	return out, nil
}

func decodeOMEMODecision(req *decisions.Request) (*omemoDecisionPayload, error) {
	var payload omemoDecisionPayload
	if err := json.Unmarshal(req.Payload, &payload); err != nil {
		return nil, fmt.Errorf("decode OMEMO decision payload: %w", err)
	}
	normalized, err := normalizeOMEMODecisionDevices(payload.Devices, maxOMEMODecisionDevices)
	if err != nil {
		return nil, err
	}
	return &omemoDecisionPayload{Devices: normalized, Replay: payload.Replay}, nil
}

func (h *omemoDecisionHandler) Reconcile(ctx context.Context, user *bridgev2.User, req *decisions.Request) (decisionUpdate, error) {
	payload, err := decodeOMEMODecision(req)
	if err != nil {
		return decisionUpdate{}, err
	}
	client := h.connector.decisions.clientForAccount(user, req.Account)
	if client == nil {
		return decisionUpdate{Keep: true}, nil
	}
	eng := client.getEngine()
	if eng == nil {
		return decisionUpdate{Keep: true}, nil
	}
	peer, _ := identity.ParseJID(payload.Devices[0].JID)
	if mode, modeErr := eng.OMEMOChatMode(ctx, messaging.DirectChat(peer.Bare())); modeErr == nil && mode == omemo.ChatPlaintext {
		return decisionUpdate{RetiredReason: h.connector.text(ctx, user, i18n.KeyDecisionRetiredPlaintext, nil)}, nil
	}
	status, statusErr := eng.OMEMOStatus(ctx)
	if statusErr != nil {
		return decisionUpdate{}, statusErr
	}
	if status.Status != omemo.StatusActive {
		return decisionUpdate{RetiredReason: h.connector.text(ctx, user, i18n.KeyDecisionRetiredInactive, nil)}, nil
	}
	devices, err := eng.OMEMODevices(ctx)
	if err != nil {
		return decisionUpdate{}, err
	}
	byTarget := make(map[string]engine.OMEMODeviceStatus, len(devices))
	for _, device := range devices {
		key := omemoDecisionDeviceKey(device.Protocol, device.JID, device.DeviceID)
		byTarget[key] = device
	}
	kept := make([]omemoDecisionDevice, 0, len(payload.Devices))
	changed := false
	missing := false
	resolved := false
	for _, expected := range payload.Devices {
		current, exists := byTarget[omemoDecisionDeviceKey(expected.Protocol, expected.JID, expected.DeviceID)]
		if !exists {
			missing = true
			continue
		}
		if current.Fingerprint != expected.Fingerprint {
			if current.State != omemo.TrustUnknown {
				resolved = true
				continue
			}
			expected.Fingerprint = current.Fingerprint
			changed = true
			kept = append(kept, expected)
			continue
		}
		if current.State != omemo.TrustUnknown {
			resolved = true
			continue
		}
		kept = append(kept, expected)
	}
	if !changed && len(kept) == len(payload.Devices) {
		return decisionUpdate{Keep: true}, nil
	}
	if len(kept) == 0 {
		key := i18n.KeyDecisionRetiredResolved
		if missing && !resolved {
			key = i18n.KeyDecisionRetiredMissing
		}
		return decisionUpdate{RetiredReason: h.connector.text(ctx, user, key, nil)}, nil
	}
	raw, err := json.Marshal(omemoDecisionPayload{Devices: kept, Replay: payload.Replay})
	if err != nil {
		return decisionUpdate{}, err
	}
	reason := i18n.KeyDecisionRetiredDetailsChanged
	if changed {
		reason = i18n.KeyDecisionRetiredKeyChanged
	}
	return decisionUpdate{
		NewPayload:    raw,
		RetiredReason: h.connector.text(ctx, user, reason, nil),
	}, nil
}

func omemoDecisionDeviceKey(protocol, jid string, device uint32) string {
	return protocol + "\x00" + jid + "\x00" + strconv.FormatUint(uint64(device), 10)
}

func selectOMEMODecisionDevices(payload *omemoDecisionPayload, selection decisionSelection) ([]omemoDecisionDevice, []int, error) {
	if selection.Reject || selection.All {
		positions := make([]int, len(payload.Devices))
		for i := range positions {
			positions[i] = i + 1
		}
		return payload.Devices, positions, nil
	}
	if len(selection.Numbers) == 0 {
		return nil, nil, errors.New("OMEMO decision answer selects no devices")
	}
	selected := make([]omemoDecisionDevice, 0, len(selection.Numbers))
	positions := make([]int, 0, len(selection.Numbers))
	for _, number := range selection.Numbers {
		if number < 1 || number > len(payload.Devices) {
			return nil, nil, errors.New("OMEMO decision answer selects an unknown device")
		}
		selected = append(selected, payload.Devices[number-1])
		positions = append(positions, number)
	}
	return selected, positions, nil
}

func (h *omemoDecisionHandler) ParseAnswer(ctx context.Context, user *bridgev2.User, req *decisions.Request, message string) (decisionSelection, bool) {
	payload, err := decodeOMEMODecision(req)
	if err != nil {
		return decisionSelection{}, false
	}
	lang := h.connector.effectiveLanguageForUser(ctx, user)
	return parseDecisionSelectionForLanguage(lang, message, len(payload.Devices))
}

func (h *omemoDecisionHandler) Apply(ctx context.Context, user *bridgev2.User, req *decisions.Request, selection decisionSelection) (decisionOutcome, error) {
	payload, err := decodeOMEMODecision(req)
	if err != nil {
		return decisionFailed, err
	}
	selected, _, err := selectOMEMODecisionDevices(payload, selection)
	if err != nil {
		return decisionFailed, err
	}
	client := h.connector.decisions.clientForAccount(user, req.Account)
	if client == nil {
		return decisionFailed, errors.New("XMPP account for this decision is unavailable")
	}
	state := omemo.TrustTrusted
	if selection.Reject {
		state = omemo.TrustRejected
	}
	targets := make([]engine.OMEMOTrustTarget, 0, len(selected))
	for _, device := range selected {
		targets = append(targets, engine.OMEMOTrustTarget{
			JID: device.JID, DeviceID: device.DeviceID, Protocol: device.Protocol,
			ExpectedFingerprint: device.Fingerprint,
		})
	}
	eng := client.getEngine()
	if eng == nil {
		return decisionFailed, errors.New("XMPP account for this decision is not initialized")
	}
	result, err := eng.ApplyOMEMOTrustDecisions(ctx, targets, state)
	if err != nil {
		return decisionFailed, err
	}
	chat := messaging.DirectChat(identity.MustParseJID(payload.Devices[0].JID).Bare())
	switch result {
	case engine.OMEMOTrustDecisionApplied, engine.OMEMOTrustDecisionAlreadyDecided:
		if selection.Reject {
			if _, err := client.discardBlockedSends(ctx, chat, "OMEMO device rejected"); err != nil {
				client.UserLogin.Log.Warn().Err(err).Str("portal", chat.PortalID()).Msg("Failed to discard blocked sends after rejection")
			}
		} else {
			if _, err := client.requeueBlockedSends(ctx, chat); err != nil {
				client.UserLogin.Log.Warn().Err(err).Str("portal", chat.PortalID()).Msg("Failed to requeue blocked sends after approval")
			}
		}
	}
	switch result {
	case engine.OMEMOTrustDecisionApplied:
		return decisionApplied, nil
	case engine.OMEMOTrustDecisionAlreadyDecided:
		return decisionAlready, nil
	case engine.OMEMOTrustDecisionChanged:
		return decisionSuperseded, nil
	case engine.OMEMOTrustDecisionMissing:
		return decisionMissing, nil
	case engine.OMEMOTrustDecisionConflict:
		return decisionConflict, nil
	default:
		return decisionFailed, errors.New("unexpected OMEMO decision result")
	}
}

func (h *omemoDecisionHandler) decisionLabels(ctx context.Context, user *bridgev2.User, req *decisions.Request, payload *omemoDecisionPayload) []string {
	labels := make([]string, len(payload.Devices))
	client := h.connector.decisions.clientForAccount(user, req.Account)
	if client == nil {
		return labels
	}
	eng := client.getEngine()
	if eng == nil {
		return labels
	}
	devices, err := eng.OMEMODevices(ctx)
	if err != nil {
		return labels
	}
	byTarget := make(map[string]string, len(devices))
	for _, device := range devices {
		if device.Fingerprint == "" {
			continue
		}
		byTarget[omemoDecisionDeviceKey(device.Protocol, device.JID, device.DeviceID)+"\x00"+device.Fingerprint] = cleanDeviceLabel(device.Label)
	}
	for i, device := range payload.Devices {
		labels[i] = byTarget[omemoDecisionDeviceKey(device.Protocol, device.JID, device.DeviceID)+"\x00"+device.Fingerprint]
	}
	return labels
}

func formatOMEMODecisionDeviceForLanguage(lang string, device omemoDecisionDevice, label string) string {
	l := i18n.Default()
	protocol := "OMEMO 2"
	if device.Protocol == omemo.ProtocolLegacy {
		protocol = l.Render(lang, i18n.KeyDecisionProtocolLegacy, nil)
	}
	params := i18n.Params{
		"device":   markdownCode(strconv.FormatUint(uint64(device.DeviceID), 10)),
		"protocol": protocol,
	}
	if label != "" {
		params["label"] = markdownCode(label)
		return l.Render(lang, i18n.KeyDecisionDeviceLabeled, params)
	}
	return l.Render(lang, i18n.KeyDecisionDevice, params)
}

func formatOMEMODecisionDeviceListForLanguage(lang string, devices []omemoDecisionDevice, labels []string, positions []int) string {
	l := i18n.Default()
	lines := make([]string, 0, len(devices))
	for i, device := range devices {
		label := ""
		if i < len(labels) {
			label = labels[i]
		}
		position := i + 1
		if i < len(positions) {
			position = positions[i]
		}
		description := formatOMEMODecisionDeviceForLanguage(lang, device, label)
		fingerprint := l.Render(lang, i18n.KeyDecisionFingerprint, i18n.Params{
			"fingerprint": markdownCode(device.Fingerprint),
		})
		lines = append(lines, l.Render(lang, i18n.KeyDecisionDeviceListItem, i18n.Params{
			"index": position, "device": description, "fingerprint": fingerprint,
		}))
	}
	return strings.Join(lines, "\n")
}

func (h *omemoDecisionHandler) Prompt(ctx context.Context, user *bridgev2.User, req *decisions.Request, inBotRoom, repeated bool) string {
	payload, err := decodeOMEMODecision(req)
	if err != nil {
		return h.connector.text(ctx, user, i18n.KeyDecisionMalformed, nil)
	}
	lang := h.connector.effectiveLanguageForUser(ctx, user)
	labels := h.decisionLabels(ctx, user, req, payload)
	deviceList := formatOMEMODecisionDeviceListForLanguage(lang, payload.Devices, labels, nil)
	l := i18n.Default()
	key := i18n.KeyDecisionPromptPortal
	if inBotRoom {
		if repeated {
			key = i18n.KeyDecisionPromptBotRepeat
		} else {
			key = i18n.KeyDecisionPromptBot
		}
	} else if repeated {
		key = i18n.KeyDecisionPromptPortalRepeat
	}
	example := "1"
	if len(payload.Devices) == 2 {
		example = "1, 2"
	} else if len(payload.Devices) > 2 {
		example = "1, 3"
	}
	return h.connector.textForLanguage(lang, key, i18n.Params{
		"count":   len(payload.Devices),
		"account": markdownCode(req.Account),
		"target":  markdownCode(payload.Devices[0].JID),
		"devices": deviceList,
		"all":     markdownCode(l.Render(lang, i18n.KeyDecisionAnswerAll, nil)),
		"no":      markdownCode(l.Render(lang, i18n.KeyDecisionNo, nil)),
		"example": markdownCode(example),
	})
}

func (h *omemoDecisionHandler) Acknowledge(ctx context.Context, user *bridgev2.User, req *decisions.Request, selection decisionSelection, outcome decisionOutcome) string {
	payload, err := decodeOMEMODecision(req)
	if err != nil {
		return h.connector.text(ctx, user, i18n.KeyDecisionMalformedAck, nil)
	}
	selected, positions, err := selectOMEMODecisionDevices(payload, selection)
	if err != nil {
		return h.connector.text(ctx, user, i18n.KeyDecisionMalformedAck, nil)
	}
	lang := h.connector.effectiveLanguageForUser(ctx, user)
	allLabels := h.decisionLabels(ctx, user, req, payload)
	labels := make([]string, len(selected))
	for i, position := range positions {
		if position > 0 && position <= len(allLabels) {
			labels[i] = allLabels[position-1]
		}
	}
	deviceList := formatOMEMODecisionDeviceListForLanguage(lang, selected, labels, positions)
	remaining := len(payload.Devices) - len(selected)
	if selection.Reject {
		remaining = 0
	}
	prefix := h.connector.decisionPrefix()
	if prefix == "" {
		prefix = "!xmpp"
	}
	key := i18n.KeyDecisionSaveFailed
	commandVerb := ""
	replayPending := payload.Replay && h.hasBlockedSend(ctx, user, req, payload)
	switch outcome {
	case decisionApplied:
		if selection.Reject {
			key = i18n.KeyDecisionRejected
			commandVerb = "trust"
		} else if remaining > 0 {
			key = i18n.KeyDecisionApprovedPartial
			if replayPending {
				key = i18n.KeyDecisionApprovedPartialReplay
			}
			commandVerb = "reject"
		} else {
			key = i18n.KeyDecisionApproved
			if replayPending {
				key = i18n.KeyDecisionApprovedReplay
			}
			commandVerb = "reject"
		}
	case decisionAlready:
		if selection.Reject {
			key = i18n.KeyDecisionAlreadyRejected
		} else if remaining > 0 {
			key = i18n.KeyDecisionAlreadyApprovedPartial
			if replayPending {
				key = i18n.KeyDecisionAlreadyApprovedPartialReplay
			}
		} else {
			key = i18n.KeyDecisionAlreadyApproved
			if replayPending {
				key = i18n.KeyDecisionAlreadyApprovedReplay
			}
		}
	case decisionSuperseded:
		key = i18n.KeyDecisionSuperseded
	case decisionMissing:
		key = i18n.KeyDecisionMissing
	case decisionConflict:
		key = i18n.KeyDecisionConflict
	}
	commands := make([]string, 0, len(selected))
	if commandVerb != "" {
		for _, device := range selected {
			commands = append(commands, markdownCode(omemoDecisionCommand(prefix, commandVerb, device, req.Account)))
		}
	}
	return h.connector.textForLanguage(lang, key, i18n.Params{
		"count":           len(selected),
		"remaining_count": remaining,
		"target":          markdownCode(payload.Devices[0].JID),
		"devices":         deviceList,
		"commands":        strings.Join(commands, "\n"),
		"command":         markdownCode(prefix + " omemo devices"),
	})
}

func (h *omemoDecisionHandler) hasBlockedSend(ctx context.Context, user *bridgev2.User, req *decisions.Request, payload *omemoDecisionPayload) bool {
	if h == nil || h.connector == nil || h.connector.Store == nil || user == nil || len(payload.Devices) == 0 {
		return false
	}
	client := h.connector.decisions.clientForAccount(user, req.Account)
	if client == nil {
		return false
	}
	peer, err := identity.ParseJID(payload.Devices[0].JID)
	if err != nil {
		return false
	}
	rows, err := h.connector.Store.ListBlockedSendsForPortal(ctx, string(client.UserLogin.ID), messaging.DirectChat(peer.Bare()).PortalID())
	return err == nil && len(rows) > 0
}

func omemoDecisionCommand(prefix, verb string, device omemoDecisionDevice, account string) string {
	if prefix == "" {
		prefix = "!xmpp"
	}
	return fmt.Sprintf("%s omemo %s %s %d %s %s", prefix, verb, device.JID, device.DeviceID, device.Protocol, account)
}

func cleanDeviceLabel(label string) string {
	label = strings.TrimSpace(label)
	if label == "" {
		return ""
	}
	var b strings.Builder
	count := 0
	for _, r := range label {
		if unicode.IsControl(r) || unicode.IsSpace(r) {
			if b.Len() > 0 && !strings.HasSuffix(b.String(), " ") {
				b.WriteByte(' ')
			}
			continue
		}
		if count >= 64 {
			b.WriteString("…")
			break
		}
		b.WriteRune(r)
		count++
	}
	return strings.TrimSpace(b.String())
}
