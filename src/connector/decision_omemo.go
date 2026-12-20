package connector

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"unicode"

	"maunium.net/go/mautrix/bridgev2"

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

func decisionRequestID(owner, account, kind, scope, subject string) string {
	return identity.StableID("decision-request", owner, account, kind, scope, subject)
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
		return decisionUpdate{RetiredReason: "This OMEMO decision is no longer needed because this chat uses plaintext."}, nil
	}
	status, statusErr := client.Engine.OMEMOStatus(ctx)
	if statusErr != nil {
		return decisionUpdate{}, statusErr
	}
	if status.Status != omemo.StatusActive {
		return decisionUpdate{RetiredReason: "This OMEMO decision is no longer needed because OMEMO is not active for this account."}, nil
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
			return decisionUpdate{NewPayload: raw, RetiredReason: "This OMEMO device prompt was replaced because its key changed."}, nil
		}
		if device.State != omemo.TrustUnknown {
			return decisionUpdate{RetiredReason: "This OMEMO decision was already resolved elsewhere."}, nil
		}
		return decisionUpdate{Keep: true}, nil
	}
	return decisionUpdate{RetiredReason: "This OMEMO device is no longer present in the account's OMEMO state."}, nil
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

func formatOMEMODecisionDevice(payload *omemoDecisionPayload, label string) string {
	protocol := "OMEMO 2"
	if payload.Protocol == omemo.ProtocolLegacy {
		protocol = "legacy OMEMO"
	}
	name := ""
	if label != "" {
		name = fmt.Sprintf("%q · ", label)
	}
	return fmt.Sprintf("%s%s · device ID %d", name, protocol, payload.DeviceID)
}

func (h *omemoDecisionHandler) Prompt(ctx context.Context, user *bridgev2.User, req *decisions.Request, inBotRoom, repeated bool) string {
	payload, err := decodeOMEMODecision(req)
	if err != nil {
		return "This OMEMO decision is malformed and cannot be applied."
	}
	label := h.deviceLabel(ctx, user, req, payload)
	lead := "OMEMO device approval needed"
	if repeated {
		lead = "Still waiting for your answer — your message was not sent"
	}
	var out string
	if inBotRoom {
		out = fmt.Sprintf("%s\n\nThe last message for XMPP account %s was not sent because a device belonging to %s needs approval.\n\n",
			lead, req.Account, payload.JID)
	} else {
		out = fmt.Sprintf("%s\n\nYour message was not sent because a device belonging to %s needs approval.\n\n", lead, payload.JID)
	}
	out += fmt.Sprintf("Device: %s\nFingerprint: %s\n\n", formatOMEMODecisionDevice(payload, label), payload.Fingerprint)
	out += "Only this device is being approved. Approving lets it exchange OMEMO messages with this contact.\n\n"
	out += "Reply exactly yes to approve or no to reject. Until you do, nothing else can be sent here. "
	if inBotRoom {
		out += "Bridge commands still work.\n"
	} else {
		out += "Any other message here will not be sent and this prompt will be repeated.\n"
	}
	return out
}

func (h *omemoDecisionHandler) Acknowledge(ctx context.Context, user *bridgev2.User, req *decisions.Request, approve bool, outcome decisionOutcome) string {
	payload, err := decodeOMEMODecision(req)
	if err != nil {
		return "This OMEMO decision is malformed; nothing was changed."
	}
	label := h.deviceLabel(ctx, user, req, payload)
	device := formatOMEMODecisionDevice(payload, label)
	prefix := h.connector.decisionPrefix()
	trustCmd := omemoDecisionCommand(prefix, "trust", payload, req.Account)
	rejectCmd := omemoDecisionCommand(prefix, "reject", payload, req.Account)
	switch outcome {
	case decisionApplied:
		if approve {
			return fmt.Sprintf("Approved %s for %s. Messages can now use this device. Your earlier message was not sent; send it again when ready.\n\nTo revoke this later, use %s.",
				device, payload.JID, rejectCmd)
		}
		return fmt.Sprintf("Rejected %s for %s. It was not added: messages encrypted only for it will not be decrypted, and it will not be used for messages to %s. Your earlier message was not sent.\n\nTo approve it later, use %s.",
			device, payload.JID, payload.JID, trustCmd)
	case decisionAlready:
		if approve {
			return fmt.Sprintf("%s is already approved for %s. Your earlier message was not sent; send it again when ready.", device, payload.JID)
		}
		return fmt.Sprintf("%s is already rejected for %s. It will not be used for messages to this contact.", device, payload.JID)
	case decisionSuperseded:
		return "The key for this device changed after the prompt was shown, so nothing was approved or rejected. Review the updated prompt."
	case decisionMissing:
		return "This device is no longer present in OMEMO state, so nothing was changed."
	case decisionConflict:
		return fmt.Sprintf("This device's decision was changed elsewhere after the prompt was shown. Nothing was changed here. Use %s omemo devices to inspect its current state.", prefix)
	default:
		return "Could not save the OMEMO decision. The device was not changed; please reply yes or no again."
	}
}

func omemoDecisionCommand(prefix, verb string, payload *omemoDecisionPayload, account string) string {
	if prefix == "" {
		prefix = "!xmpp"
	}
	return fmt.Sprintf("%s omemo %s %s %d %s %s", prefix, verb, payload.JID, payload.DeviceID, payload.Protocol, account)
}

func (c *Connector) decisionPrefix() string {
	if c != nil && c.br != nil && c.br.Config != nil && c.br.Config.CommandPrefix != "" {
		return c.br.Config.CommandPrefix
	}
	return "!xmpp"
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
