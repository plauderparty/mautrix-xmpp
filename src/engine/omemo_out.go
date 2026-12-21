package engine

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/media"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/messaging"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/omemo"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/reliability"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/xmpp/wire"
)

func omemoContentEvent(event *messaging.Event) bool {
	if event == nil {
		return false
	}
	switch event.Kind {
	case messaging.EventMessage, messaging.EventEdit, messaging.EventReactions, messaging.EventRetraction:
		return true
	default:
		return false
	}
}

func decodePreparedStanza(raw []byte) (*xmppwire.Element, error) {
	if len(raw) == 0 || len(raw) > 4*xmppwire.MaxElementSize {
		return nil, errors.New("prepared OMEMO stanza has invalid size")
	}
	var el xmppwire.Element
	if err := json.Unmarshal(raw, &el); err != nil {
		return nil, fmt.Errorf("decode prepared OMEMO stanza: %w", err)
	}
	if el.EstimatedSize() > 2*xmppwire.MaxElementSize {
		return nil, errors.New("prepared OMEMO stanza exceeds limits")
	}
	return &el, nil
}

func encodePreparedStanza(el *xmppwire.Element) ([]byte, error) {
	raw, err := json.Marshal(el)
	if err != nil {
		return nil, err
	}
	if len(raw) > 4*xmppwire.MaxElementSize {
		return nil, errors.New("prepared OMEMO stanza is too large")
	}
	return raw, nil
}

type omemoRecipient struct {
	JID      identity.JID
	Device   uint32
	Label    string
	LabelSig []byte
	Bundle   *omemo.Bundle
}

func (r omemoRecipient) key() string {
	return r.JID.Bare().String() + "\x00" + xmppwire.DeviceIDString(r.Device)
}

// OMEMOUntrustedDevice identifies one peer device that needs an explicit trust
// decision. It is intentionally limited to public routing metadata: callers
// must read the pinned fingerprint from OMEMODevices rather than trusting text
// embedded in an error.
type OMEMOUntrustedDevice struct {
	JID      string
	DeviceID uint32
	Protocol string
}

// OMEMOUntrustedError preserves the existing ErrUntrusted classification while
// giving user-facing adapters the exact devices that blocked a send.
type OMEMOUntrustedError struct {
	Devices []OMEMOUntrustedDevice
	legacy  bool
}

func (e *OMEMOUntrustedError) Error() string {
	parts := make([]string, 0, len(e.Devices))
	for _, d := range e.Devices {
		parts = append(parts, fmt.Sprintf("%s/%d", d.JID, d.DeviceID))
	}
	kind := "OMEMO"
	if e.legacy {
		kind = "legacy OMEMO"
	}
	return fmt.Sprintf("%s: approve %s device(s) first: %s", omemo.ErrUntrusted, kind, strings.Join(parts, ", "))
}

func (e *OMEMOUntrustedError) Unwrap() error { return omemo.ErrUntrusted }

func omemoUntrustedError(devices []omemoRecipient) error {
	out := make([]OMEMOUntrustedDevice, 0, len(devices))
	for _, d := range devices {
		out = append(out, OMEMOUntrustedDevice{JID: d.JID.Bare().String(), DeviceID: d.Device, Protocol: omemo.Protocol2})
	}
	return &OMEMOUntrustedError{Devices: out}
}

// omemoOutboundPlan is the result of resolving the pre-ratchet OMEMO routing
// decision. A nil plan means the chat should use plaintext messaging.
type omemoOutboundPlan struct {
	chatMode      string
	rec           *omemo.StoredAccount
	peerDevices   []xmppwire.OMEMODevice
	legacyDevices []uint32
}

func (p *omemoOutboundPlan) legacy() bool {
	return len(p.peerDevices) == 0 && len(p.legacyDevices) > 0
}

// resolveOMEMOOutbound decides whether an outbound message to chat must use
// OMEMO and which recipient devices it should target. It performs PEP reads
// only and never advances ratchet state, so media can use the same decision
// before uploading.
func (e *Engine) resolveOMEMOOutbound(ctx context.Context, store OMEMOStore, chat messaging.Chat) (*omemoOutboundPlan, error) {
	chatMode, err := store.GetOMEMOChatMode(ctx, e.cfg.Account, chat.PortalID())
	if err != nil {
		return nil, err
	}
	if chat.Kind != messaging.ChatDirect {
		if chatMode == omemo.ChatEncrypted {
			return nil, fmt.Errorf("%w: encrypted group chats are not supported", ErrOMEMOUnsupportedContent)
		}
		return nil, nil
	}
	if chatMode == omemo.ChatPlaintext {
		// The owner explicitly chose cleartext for this chat, including when
		// OMEMO setup is pending or the peer advertises devices.
		return nil, nil
	}
	rec, err := store.LoadOMEMOAccount(ctx, e.cfg.Account)
	if err != nil {
		return nil, err
	}
	if rec == nil {
		rec = &omemo.StoredAccount{Desired: omemo.DesiredEnabled, Status: omemo.StatusPending}
	}
	rec.Normalize()
	if rec.Status != omemo.StatusActive {
		if chatMode == omemo.ChatEncrypted {
			return nil, fmt.Errorf("%w (%s)", ErrOMEMONotActive, statusReason(rec))
		}
		if rec.Status == omemo.StatusPending && rec.Desired == omemo.DesiredEnabled {
			// Setup has not completed yet. Hold the message instead of
			// falling back to plaintext for a contact whose support is unknown.
			return nil, ErrOMEMOSetupPending
		}
		return nil, nil
	}
	peerJID := chat.Peer.Bare()
	peerDevices, err := e.omemoFetchDevicesCached(ctx, peerJID)
	if err != nil {
		return nil, err
	}
	if len(peerDevices) > omemo.MaxDevices {
		return nil, omemo.ErrMalformed
	}
	if len(peerDevices) > 0 {
		return &omemoOutboundPlan{chatMode: chatMode, rec: rec, peerDevices: peerDevices}, nil
	}
	// No OMEMO 2 devices: try the legacy OMEMO 0.3 device list.
	legacyDevices, err := e.omemoFetchLegacyDevicesCached(ctx, peerJID)
	if err != nil {
		return nil, err
	}
	if len(legacyDevices) > omemo.MaxDevices {
		return nil, omemo.ErrMalformed
	}
	if len(legacyDevices) > 0 {
		return &omemoOutboundPlan{chatMode: chatMode, rec: rec, legacyDevices: legacyDevices}, nil
	}
	if chatMode == omemo.ChatEncrypted {
		return nil, ErrOMEMONoDevices
	}
	// Peer advertises neither OMEMO version: normal plaintext messaging.
	return nil, nil
}

func validateOMEMOAttachments(event *messaging.Event) error {
	if len(event.Attachments) > 1 {
		return errors.New("OMEMO supports one attachment per message")
	}
	for i := range event.Attachments {
		if !event.Attachments[i].Encrypted() {
			return fmt.Errorf("attachment %d was not encrypted before OMEMO send", i)
		}
		if err := event.Attachments[i].Validate(media.DefaultMaxFileSize, false); err != nil {
			return fmt.Errorf("attachment %d: %w", i, err)
		}
	}
	return nil
}

// prepareOMEMOSend either returns a stored/prepared encrypted stanza (handled
// true) or reports that the event should use the normal plaintext builder.
// A nil stanza with handled true and a nil error must not occur.
func (e *Engine) prepareOMEMOSend(ctx context.Context, conn Connection, job reliability.Job, event *messaging.Event) (*xmppwire.Element, bool, error) {
	store, ok := e.omemoInfra()
	if !ok {
		return nil, false, nil
	}
	if raw, err := store.LoadOMEMOPrepared(ctx, job.ID); err != nil {
		return nil, true, err
	} else if raw != nil {
		el, err := decodePreparedStanza(raw)
		if err != nil {
			return nil, true, err
		}
		return el, true, nil
	}
	if !omemoContentEvent(event) {
		return nil, false, nil
	}

	plan, err := e.resolveOMEMOOutbound(ctx, store, event.Chat)
	if err != nil {
		if event.Kind == messaging.EventRetraction && errors.Is(err, ErrOMEMOUnsupportedContent) {
			return nil, true, fmt.Errorf("%w: %w", ErrRetractionUnsupported, err)
		}
		return nil, true, err
	}
	if plan == nil {
		return nil, false, nil
	}
	if len(event.Attachments) > 0 {
		if err := validateOMEMOAttachments(event); err != nil {
			return nil, true, err
		}
	}
	encryptedChat := plan.chatMode == omemo.ChatEncrypted
	if plan.legacy() {
		return e.prepareLegacyOMEMOSend(ctx, job, event, plan.legacyDevices)
	}
	peerJID := event.Chat.Peer.Bare()
	peerDevices := plan.peerDevices

	ownDevices, err := e.omemoFetchDevicesCached(ctx, e.cfg.Account.Bare())
	if err != nil {
		return nil, true, err
	}
	if len(ownDevices) > omemo.MaxDevices {
		return nil, true, omemo.ErrMalformed
	}

	// Snapshot the account to learn which devices already have sessions and
	// which trusted identities are pinned. Network bundle fetches happen
	// outside omemoMu.
	var acct *omemo.Account
	var rec *omemo.StoredAccount
	e.omemoMu.Lock()
	rec, err = store.LoadOMEMOAccount(ctx, e.cfg.Account)
	if err != nil {
		e.omemoMu.Unlock()
		return nil, true, err
	}
	if rec == nil || rec.Status != omemo.StatusActive || rec.Sealed == "" {
		e.omemoMu.Unlock()
		if encryptedChat {
			return nil, true, ErrOMEMONotActive
		}
		return nil, false, nil
	}
	acct, err = e.unsealOMEMOAccount(e.cfg.Account, rec.Sealed)
	e.omemoMu.Unlock()
	if err != nil {
		_ = e.omemoDisable(context.Background(), omemo.ReasonIntegrity, "stored OMEMO state cannot be decrypted", true)
		return nil, true, fmt.Errorf("%w: stored OMEMO state cannot be decrypted", ErrOMEMONotActive)
	}

	recipients := make([]omemoRecipient, 0, len(peerDevices)+len(ownDevices))
	seenRecipients := make(map[string]struct{})
	for _, dev := range peerDevices {
		r := omemoRecipient{JID: peerJID, Device: dev.ID, Label: dev.Label, LabelSig: dev.LabelSig}
		if _, ok := seenRecipients[r.key()]; ok {
			continue
		}
		seenRecipients[r.key()] = struct{}{}
		recipients = append(recipients, r)
	}
	for _, dev := range ownDevices {
		if dev.ID == acct.DeviceID {
			continue
		}
		r := omemoRecipient{JID: e.cfg.Account.Bare(), Device: dev.ID, Label: dev.Label, LabelSig: dev.LabelSig}
		if _, ok := seenRecipients[r.key()]; ok {
			continue
		}
		seenRecipients[r.key()] = struct{}{}
		recipients = append(recipients, r)
	}
	if len(recipients) > omemo.MaxDevices*2 {
		return nil, true, omemo.ErrMalformed
	}
	sort.Slice(recipients, func(i, j int) bool { return recipients[i].key() < recipients[j].key() })

	var needBundle []omemoRecipient
	for i := range recipients {
		r := &recipients[i]
		key := omemo.Protocol2 + "\x00" + r.key()
		session := acct.Sessions[key]
		peer := acct.Peer(omemo.Protocol2, r.JID.Bare().String(), r.Device)
		if peer != nil && peer.State == omemo.TrustRejected {
			continue
		}
		if session == nil {
			needBundle = append(needBundle, *r)
		}
	}
	// Fetch bundles for devices without an established session.
	for i := range needBundle {
		r := &needBundle[i]
		bundle, err := e.omemoFetchBundle(ctx, r.JID.Bare(), r.Device)
		if err != nil {
			if errors.Is(err, errOMEMOBundleMissing) || errors.Is(err, xmppwire.ErrPubSubItemNotFound) {
				e.log.Debug().Str("jid", r.JID.Bare().String()).Uint32("device_id", r.Device).Msg("Skipping OMEMO device with missing bundle")
				continue
			}
			if omemoTransientError(err) {
				return nil, true, err
			}
			return nil, true, err
		}
		if r.Label != "" && !omemo.VerifyLabel(bundle.IdentityKey, r.Label, r.LabelSig) {
			r.Label = ""
		}
		r.Bundle = bundle
	}
	bundles := make(map[string]*omemo.Bundle, len(needBundle))
	labels := make(map[string]string, len(needBundle))
	for i := range needBundle {
		r := needBundle[i]
		if r.Bundle != nil {
			bundles[r.key()] = r.Bundle
			labels[r.key()] = r.Label
		}
	}

	// Now mutate ratchet state and persist the exact stanza atomically.
	e.omemoMu.Lock()
	rec, err = store.LoadOMEMOAccount(ctx, e.cfg.Account)
	if err != nil {
		e.omemoMu.Unlock()
		return nil, true, err
	}
	if rec == nil || rec.Status != omemo.StatusActive || rec.Sealed == "" {
		e.omemoMu.Unlock()
		return nil, true, errors.New("OMEMO was disabled while preparing the message")
	}
	acct, err = e.unsealOMEMOAccount(e.cfg.Account, rec.Sealed)
	if err != nil {
		e.omemoMu.Unlock()
		_ = e.omemoDisable(context.Background(), omemo.ReasonIntegrity, "stored OMEMO state cannot be decrypted", true)
		return nil, true, errors.New("stored OMEMO state cannot be decrypted")
	}
	now := e.cfg.Now()
	usable := make([]omemoRecipient, 0, len(recipients))
	newUnknown := make([]omemoRecipient, 0)
	usablePeer := 0
	for _, r := range recipients {
		key := omemo.Protocol2 + "\x00" + r.key()
		peer := acct.Peer(omemo.Protocol2, r.JID.Bare().String(), r.Device)
		bundle := bundles[r.key()]
		if peer != nil && bundle != nil && !bytesEqual(peer.IdentityKey, bundle.IdentityKey) {
			e.omemoMu.Unlock()
			return nil, true, fmt.Errorf("%w: %s device %d", omemo.ErrIdentityChanged, r.JID.Bare().String(), r.Device)
		}
		if peer == nil {
			if bundle == nil {
				continue // bundle was missing
			}
			recorded, _, recErr := acct.RecordPeer(omemo.Protocol2, r.JID.Bare().String(), r.Device, bundle.IdentityKey, labels[r.key()], now)
			if recErr != nil {
				e.omemoMu.Unlock()
				return nil, true, recErr
			}
			peer = recorded
		}
		if err := e.trustOwnOMEMODevice(acct, omemo.Protocol2, r.JID, r.Device, now); err != nil {
			e.omemoMu.Unlock()
			return nil, true, err
		}
		switch peer.State {
		case omemo.TrustRejected:
			continue
		case omemo.TrustTrusted, omemo.TrustVerified:
		default:
			if acct.Sessions[key] != nil || bundle != nil {
				newUnknown = append(newUnknown, r)
			}
			continue
		}
		if acct.Sessions[key] == nil {
			if bundle == nil {
				continue
			}
			if _, err := acct.BuildActiveSession(r.JID.Bare().String(), r.Device, bundle, labels[r.key()], now, rand.Reader); err != nil {
				e.omemoMu.Unlock()
				return nil, true, err
			}
		}
		usable = append(usable, r)
		if !r.JID.Bare().EqualBare(e.cfg.Account) {
			usablePeer++
		}
	}
	if usablePeer == 0 {
		if len(newUnknown) > 0 {
			// Persist newly pinned identities so the user's trust command and
			// decision prompt can address them, then fail closed without sending.
			sealed, sealErr := e.sealOMEMOAccount(e.cfg.Account, acct)
			if sealErr != nil {
				e.omemoMu.Unlock()
				return nil, true, sealErr
			}
			rec.Sealed = sealed
			rec.UpdatedAt = now
			_, saveErr := store.SaveOMEMOAccount(ctx, *rec, rec.Revision)
			e.omemoMu.Unlock()
			if saveErr != nil {
				return nil, true, saveErr
			}
			return nil, true, omemoUntrustedError(newUnknown)
		}
		e.omemoMu.Unlock()
		return nil, true, ErrOMEMONoDevices
	}
	// Unknown devices are excluded from the recipient set. If at least one
	// trusted device is usable, send to it; otherwise the block above asked
	// for approval. Any newly pinned identity is persisted atomically with the
	// prepared stanza below.

	contentEl, err := xmppwire.BuildMessageContent(event)
	if err != nil {
		e.omemoMu.Unlock()
		return nil, true, err
	}
	var pad [24]byte
	if _, err := rand.Read(pad[:]); err != nil {
		e.omemoMu.Unlock()
		return nil, true, err
	}
	padLen := 16 + int(pad[0]%48)
	padding := make([]byte, padLen)
	if _, err := rand.Read(padding); err != nil {
		e.omemoMu.Unlock()
		return nil, true, err
	}
	envelope, err := xmppwire.BuildSCEEnvelope(contentEl, e.cfg.Account.Bare().String(), "", padding)
	if err != nil {
		e.omemoMu.Unlock()
		return nil, true, err
	}
	plaintext, err := xmppwire.EncodeXML(envelope)
	if err != nil {
		e.omemoMu.Unlock()
		return nil, true, err
	}
	ciphertext, keyMaterial, err := omemo.EncryptContent(plaintext, rand.Reader)
	if err != nil {
		e.omemoMu.Unlock()
		return nil, true, err
	}
	keys := make([]xmppwire.OMEMO2Key, 0, len(usable))
	for _, r := range usable {
		wireKey, isKex, encErr := acct.EncryptKeyMaterial(r.JID.Bare().String(), r.Device, keyMaterial, now, rand.Reader)
		if encErr != nil {
			e.omemoMu.Unlock()
			return nil, true, encErr
		}
		keys = append(keys, xmppwire.OMEMO2Key{
			JID: r.JID.Bare().String(), Device: r.Device, Data: wireKey, Kex: isKex,
		})
	}
	stanza, err := xmppwire.BuildOMEMO2Message(event, acct.DeviceID, keys, ciphertext, true)
	if err != nil {
		e.omemoMu.Unlock()
		return nil, true, err
	}
	if _, _, err := e.ensureOMEMOChatEncrypted(ctx, store, event.Chat); err != nil {
		e.omemoMu.Unlock()
		return nil, true, err
	}
	if err := e.savePreparedOMEMO(ctx, store, rec, acct, omemo.Protocol2, job.ID, stanza); err != nil {
		e.omemoMu.Unlock()
		return nil, true, err
	}
	e.omemoMu.Unlock()
	return stanza, true, nil
}

// savePreparedOMEMO seals the advanced account state and stores the exact
// outbound stanza for retries in one optimistic transaction. The caller holds
// omemoMu.
func (e *Engine) savePreparedOMEMO(ctx context.Context, store OMEMOStore, rec *omemo.StoredAccount, acct *omemo.Account, protocols, jobID string, stanza *xmppwire.Element) error {
	sealed, err := e.sealOMEMOAccount(e.cfg.Account, acct)
	if err != nil {
		return err
	}
	rawStanza, err := encodePreparedStanza(stanza)
	if err != nil {
		return err
	}
	rec.Sealed = sealed
	rec.DeviceID = acct.DeviceID
	rec.Protocols = mergeOMEMOProtocols(rec.Protocols, protocols)
	rec.UpdatedAt = e.cfg.Now()
	_, err = store.SaveOMEMOAccountWithPrepared(ctx, *rec, rec.Revision, jobID, rawStanza)
	return err
}

func statusReason(rec *omemo.StoredAccount) string {
	if rec == nil {
		return "pending"
	}
	if rec.Reason != "" {
		return rec.Reason
	}
	return rec.Status
}
