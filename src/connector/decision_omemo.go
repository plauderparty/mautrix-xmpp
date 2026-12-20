package connector

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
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

type omemoDecisionPayload struct {
	JID         string `json:"jid"`
	Protocol    string `json:"protocol"`
	DeviceID    uint32 `json:"device_id"`
	Fingerprint string `json:"fingerprint"`
}

type omemoDecisionHandler struct {
	connector *Connector
}

func contactDecisionScope(account, peer string) string {
	return identity.StableID("contact-decision-scope", account, peer)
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
	statuses, err := client.Engine.OMEMODevices(ctx)
	if err != nil {
		return nil
	}
	owner := client.UserLogin.User
	account := client.Account.Bare().String()
	scope := contactDecisionScope(account, chat.Peer.Bare().String())
	var out []decisions.Request
	for _, ref := range untrusted.Devices {
		var status *engine.OMEMODeviceStatus
		for i := range statuses {
			d := &statuses[i]
			if d.JID == ref.JID && d.DeviceID == ref.DeviceID && d.Protocol == ref.Protocol {
				status = d
				break
			}
		}
		if status == nil || status.State != omemo.TrustUnknown || status.Fingerprint == "" {
			continue
		}
		payload, err := json.Marshal(omemoDecisionPayload{
			JID: ref.JID, Protocol: ref.Protocol, DeviceID: ref.DeviceID, Fingerprint: status.Fingerprint,
		})
		if err != nil {
			continue
		}
		out = append(out, decisions.Request{
			ID:         decisionRequestID(string(owner.MXID), account, decisions.KindOMEMODevice, scope, fmt.Sprintf("%s/%s/%d", ref.JID, ref.Protocol, ref.DeviceID)),
			Owner:      string(owner.MXID),
			Account:    account,
			Kind:       decisions.KindOMEMODevice,
			Scope:      scope,
			Payload:    payload,
			DirectPeer: chat.Peer.Bare().String(),
		})
	}
	return out
}

func decodeOMEMODecision(req *decisions.Request) (*omemoDecisionPayload, error) {
	var payload omemoDecisionPayload
	if err := json.Unmarshal(req.Payload, &payload); err != nil {
		return nil, fmt.Errorf("decode OMEMO decision payload: %w", err)
	}
	if payload.Protocol != omemo.Protocol2 && payload.Protocol != omemo.ProtocolLegacy {
		return nil, errors.New("OMEMO decision payload has an invalid protocol")
	}
	if _, err := identity.ParseJID(payload.JID); err != nil || payload.DeviceID == 0 || payload.Fingerprint == "" {
		return nil, errors.New("OMEMO decision payload is incomplete")
	}
	return &payload, nil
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
	peer, _ := identity.ParseJID(payload.JID)
	if mode, modeErr := client.Engine.OMEMOChatMode(ctx, messaging.DirectChat(peer.Bare())); modeErr == nil && mode == omemo.ChatPlaintext {
		return decisionUpdate{RetiredReason: h.connector.text(ctx, user, i18n.KeyDecisionRetiredPlaintext, nil)}, nil
	}
	status, statusErr := client.Engine.OMEMOStatus(ctx)
	if statusErr != nil {
		return decisionUpdate{}, statusErr
	}
	if status.Status != omemo.StatusActive {
		return decisionUpdate{RetiredReason: h.connector.text(ctx, user, i18n.KeyDecisionRetiredInactive, nil)}, nil
	}
	devices, err := client.Engine.OMEMODevices(ctx)
	if err != nil {
		return decisionUpdate{}, err
	}
	for _, device := range devices {
		if device.JID != payload.JID || device.DeviceID != payload.DeviceID || device.Protocol != payload.Protocol {
			continue
		}
		if device.Fingerprint != payload.Fingerprint {
			if device.State != omemo.TrustUnknown {
				break
			}
			payload.Fingerprint = device.Fingerprint
			raw, err := json.Marshal(payload)
			if err != nil {
				return decisionUpdate{}, err
			}
			return decisionUpdate{NewPayload: raw, RetiredReason: h.connector.text(ctx, user, i18n.KeyDecisionRetiredKeyChanged, nil)}, nil
		}
		if device.State != omemo.TrustUnknown {
			return decisionUpdate{RetiredReason: h.connector.text(ctx, user, i18n.KeyDecisionRetiredResolved, nil)}, nil
		}
		return decisionUpdate{Keep: true}, nil
	}
	return decisionUpdate{RetiredReason: h.connector.text(ctx, user, i18n.KeyDecisionRetiredMissing, nil)}, nil
}

func (h *omemoDecisionHandler) Apply(ctx context.Context, user *bridgev2.User, req *decisions.Request, approve bool) (decisionOutcome, error) {
	payload, err := decodeOMEMODecision(req)
	if err != nil {
		return decisionFailed, err
	}
	client := h.connector.decisions.clientForAccount(user, req.Account)
	if client == nil {
		return decisionFailed, errors.New("XMPP account for this decision is unavailable")
	}
	state := omemo.TrustRejected
	if approve {
		state = omemo.TrustTrusted
	}
	result, err := client.Engine.ApplyOMEMOTrustDecision(ctx, payload.JID, payload.DeviceID, payload.Protocol, payload.Fingerprint, state)
	if err != nil {
		return decisionFailed, err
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

func (h *omemoDecisionHandler) deviceLabel(ctx context.Context, user *bridgev2.User, req *decisions.Request, payload *omemoDecisionPayload) string {
	client := h.connector.decisions.clientForAccount(user, req.Account)
	if client == nil {
		return ""
	}
	devices, err := client.Engine.OMEMODevices(ctx)
	if err != nil {
		return ""
	}
	for _, device := range devices {
		if device.JID == payload.JID && device.DeviceID == payload.DeviceID &&
			device.Protocol == payload.Protocol && device.Fingerprint == payload.Fingerprint {
			return cleanDeviceLabel(device.Label)
		}
	}
	return ""
}

func formatOMEMODecisionDeviceForLanguage(lang string, payload *omemoDecisionPayload, label string) string {
	l := i18n.Default()
	protocol := "OMEMO 2"
	if payload.Protocol == omemo.ProtocolLegacy {
		protocol = l.Render(lang, i18n.KeyDecisionProtocolLegacy, nil)
	}
	params := i18n.Params{
		"device":   payload.DeviceID,
		"protocol": protocol,
	}
	if label != "" {
		params["label"] = fmt.Sprintf("%q", label)
		return l.Render(lang, i18n.KeyDecisionDeviceLabeled, params)
	}
	return l.Render(lang, i18n.KeyDecisionDevice, params)
}

func formatOMEMODecisionDevice(payload *omemoDecisionPayload, label string) string {
	return formatOMEMODecisionDeviceForLanguage(string(i18n.English), payload, label)
}

func (h *omemoDecisionHandler) Prompt(ctx context.Context, user *bridgev2.User, req *decisions.Request, inBotRoom, repeated bool) string {
	payload, err := decodeOMEMODecision(req)
	if err != nil {
		return h.connector.text(ctx, user, i18n.KeyDecisionMalformed, nil)
	}
	lang := h.connector.effectiveLanguageForUser(ctx, user)
	label := h.deviceLabel(ctx, user, req, payload)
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
	return h.connector.textForLanguage(lang, key, i18n.Params{
		"account":     req.Account,
		"target":      payload.JID,
		"device":      formatOMEMODecisionDeviceForLanguage(lang, payload, label),
		"fingerprint": payload.Fingerprint,
		"yes":         l.Render(lang, i18n.KeyDecisionYes, nil),
		"no":          l.Render(lang, i18n.KeyDecisionNo, nil),
	})
}

func (h *omemoDecisionHandler) Acknowledge(ctx context.Context, user *bridgev2.User, req *decisions.Request, approve bool, outcome decisionOutcome) string {
	payload, err := decodeOMEMODecision(req)
	if err != nil {
		return h.connector.text(ctx, user, i18n.KeyDecisionMalformedAck, nil)
	}
	lang := h.connector.effectiveLanguageForUser(ctx, user)
	label := h.deviceLabel(ctx, user, req, payload)
	device := formatOMEMODecisionDeviceForLanguage(lang, payload, label)
	prefix := h.connector.decisionPrefix()
	trustCmd := omemoDecisionCommand(prefix, "trust", payload, req.Account)
	rejectCmd := omemoDecisionCommand(prefix, "reject", payload, req.Account)
	params := i18n.Params{
		"device":          device,
		"target":          payload.JID,
		"revoke_command":  rejectCmd,
		"approve_command": trustCmd,
		"prefix":          prefix,
	}
	key := i18n.KeyDecisionSaveFailed
	switch outcome {
	case decisionApplied:
		if approve {
			key = i18n.KeyDecisionApproved
		} else {
			key = i18n.KeyDecisionRejected
		}
	case decisionAlready:
		if approve {
			key = i18n.KeyDecisionAlreadyApproved
		} else {
			key = i18n.KeyDecisionAlreadyRejected
		}
	case decisionSuperseded:
		key = i18n.KeyDecisionSuperseded
	case decisionMissing:
		key = i18n.KeyDecisionMissing
	case decisionConflict:
		key = i18n.KeyDecisionConflict
	}
	return h.connector.textForLanguage(lang, key, params)
}

func omemoDecisionCommand(prefix, verb string, payload *omemoDecisionPayload, account string) string {
	if prefix == "" {
		prefix = "!xmpp"
	}
	return fmt.Sprintf("%s omemo %s %s %d %s %s", prefix, verb, payload.JID, payload.DeviceID, payload.Protocol, account)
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
