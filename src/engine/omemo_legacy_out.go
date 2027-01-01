package engine

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"errors"
	"fmt"
	"sort"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/messaging"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/omemo"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/reliability"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/xmpp/wire"
)

type legacyRecipient struct {
	JID    identity.JID
	Device uint32
	Bundle *omemo.LegacyBundle
}

func (r legacyRecipient) key() string {
	return r.JID.Bare().String() + "\x00" + xmppwire.DeviceIDString(r.Device)
}

func omemoLegacyUntrustedError(devices []legacyRecipient) error {
	out := make([]OMEMOUntrustedDevice, 0, len(devices))
	for _, d := range devices {
		out = append(out, OMEMOUntrustedDevice{JID: d.JID.Bare().String(), DeviceID: d.Device, Protocol: omemo.ProtocolLegacy})
	}
	return &OMEMOUntrustedError{Devices: out, legacy: true}
}

// prepareLegacyOMEMOSend handles OMEMO 0.3 conversations. The legacy protocol
// authenticates only the payload, so only plain text bodies and plain-text
// corrections of those bodies are supported. A correction encrypts its
// replacement body and carries the XEP-0308 target outside the encrypted
// payload, like XEP-0461 reply metadata. Encrypted attachments use their
// XEP-0454 aesgcm:// URL as that body; no OOB element is emitted outside the
// encrypted payload. XEP-0444 reactions are body-less metadata that legacy
// payloads cannot carry, so they are sent as normal clear-text reaction
// stanzas without touching OMEMO state.
func (e *Engine) prepareLegacyOMEMOSend(ctx context.Context, job reliability.Job, event *messaging.Event, peerDevices []uint32) (*xmppwire.Element, bool, error) {
	store, ok := e.omemoInfra()
	if !ok {
		return nil, false, nil
	}
	if event.Kind == messaging.EventReactions {
		return nil, false, nil
	}
	if event.Kind != messaging.EventMessage && event.Kind != messaging.EventEdit {
		return nil, true, fmt.Errorf("%w: legacy OMEMO only supports plain text messages and edits", ErrOMEMOUnsupportedContent)
	}
	if len(event.Attachments) > 0 {
		if event.Kind == messaging.EventEdit {
			return nil, true, fmt.Errorf("%w: legacy OMEMO edits do not support attachments", ErrOMEMOUnsupportedContent)
		}
		if err := validateOMEMOAttachments(event); err != nil {
			return nil, true, err
		}
	}
	body, err := xmppwire.BuildMessageBody(event, true)
	if err != nil {
		return nil, true, err
	}
	if body == "" {
		return nil, true, fmt.Errorf("%w: legacy OMEMO requires a plain text body", ErrOMEMOUnsupportedContent)
	}
	peerJID := event.Chat.Peer.Bare()

	ownLegacyDevices, err := e.omemoFetchLegacyDevicesCached(ctx, e.cfg.Account.Bare())
	if err != nil {
		return nil, true, err
	}

	var acct *omemo.Account
	e.omemoMu.Lock()
	rec, err := store.LoadOMEMOAccount(ctx, e.cfg.Account)
	if err != nil {
		e.omemoMu.Unlock()
		return nil, true, err
	}
	if rec == nil || rec.Status != omemo.StatusActive || rec.Sealed == "" {
		e.omemoMu.Unlock()
		return nil, true, ErrOMEMONotActive
	}
	acct, err = e.unsealOMEMOAccount(e.cfg.Account, rec.Sealed)
	e.omemoMu.Unlock()
	if err != nil {
		_ = e.omemoDisable(context.Background(), omemo.ReasonIntegrity, "stored OMEMO state cannot be decrypted", true)
		return nil, true, fmt.Errorf("%w: stored OMEMO state cannot be decrypted", ErrOMEMONotActive)
	}
	if acct.Legacy == nil {
		_ = e.omemoDisable(context.Background(), omemo.ReasonIntegrity, "legacy OMEMO state is missing", true)
		return nil, true, fmt.Errorf("%w: legacy OMEMO state is missing", ErrOMEMONotActive)
	}

	recipients := make([]legacyRecipient, 0, len(peerDevices)+len(ownLegacyDevices))
	seen := make(map[string]struct{})
	for _, dev := range peerDevices {
		r := legacyRecipient{JID: peerJID, Device: dev}
		if _, ok := seen[r.key()]; ok {
			continue
		}
		seen[r.key()] = struct{}{}
		recipients = append(recipients, r)
	}
	for _, dev := range ownLegacyDevices {
		if dev == acct.DeviceID {
			continue
		}
		r := legacyRecipient{JID: e.cfg.Account.Bare(), Device: dev}
		if _, ok := seen[r.key()]; ok {
			continue
		}
		seen[r.key()] = struct{}{}
		recipients = append(recipients, r)
	}
	if len(recipients) == 0 || len(recipients) > omemo.MaxDevices*2 {
		return nil, true, ErrOMEMONoDevices
	}
	sort.Slice(recipients, func(i, j int) bool { return recipients[i].key() < recipients[j].key() })

	var needBundle []legacyRecipient
	for _, r := range recipients {
		peer := acct.Peer(omemo.ProtocolLegacy, r.JID.Bare().String(), r.Device)
		if peer != nil && peer.State == omemo.TrustRejected {
			continue
		}
		if !acct.LegacyHasSession(r.JID.Bare().String(), r.Device) {
			needBundle = append(needBundle, r)
		}
	}
	bundles := make(map[string]*omemo.LegacyBundle, len(needBundle))
	for _, r := range needBundle {
		bundle, fetchErr := e.omemoFetchLegacyBundle(ctx, r.JID.Bare(), r.Device)
		if fetchErr != nil {
			if errors.Is(fetchErr, errOMEMOBundleMissing) {
				e.log.Debug().Str("jid", r.JID.Bare().String()).Uint32("device_id", r.Device).Msg("Skipping legacy OMEMO device with missing bundle")
				continue
			}
			return nil, true, fetchErr
		}
		bundles[r.key()] = bundle
	}

	e.omemoMu.Lock()
	rec, err = store.LoadOMEMOAccount(ctx, e.cfg.Account)
	if err != nil {
		e.omemoMu.Unlock()
		return nil, true, err
	}
	if rec == nil || rec.Status != omemo.StatusActive || rec.Sealed == "" {
		e.omemoMu.Unlock()
		return nil, true, fmt.Errorf("%w: OMEMO was disabled while preparing the message", ErrOMEMONotActive)
	}
	acct, err = e.unsealOMEMOAccount(e.cfg.Account, rec.Sealed)
	if err != nil {
		e.omemoMu.Unlock()
		_ = e.omemoDisable(context.Background(), omemo.ReasonIntegrity, "stored OMEMO state cannot be decrypted", true)
		return nil, true, fmt.Errorf("%w: stored OMEMO state cannot be decrypted", ErrOMEMONotActive)
	}
	if acct.Legacy == nil {
		e.omemoMu.Unlock()
		return nil, true, fmt.Errorf("%w: legacy OMEMO state is missing", ErrOMEMONotActive)
	}
	now := e.cfg.Now()
	var usable []legacyRecipient
	var newUnknown []legacyRecipient
	usablePeer := 0
	for _, r := range recipients {
		peer := acct.Peer(omemo.ProtocolLegacy, r.JID.Bare().String(), r.Device)
		bundle := bundles[r.key()]
		if bundle != nil && len(bundle.IdentityKey) == 33 {
			if peer != nil && !bytesEqual(peer.IdentityKey, bundle.IdentityKey[1:]) {
				e.omemoMu.Unlock()
				return nil, true, fmt.Errorf("%w: %s legacy device %d", omemo.ErrIdentityChanged, r.JID.Bare().String(), r.Device)
			}
			if peer == nil {
				recorded, _, recErr := acct.RecordPeer(omemo.ProtocolLegacy, r.JID.Bare().String(), r.Device, bundle.IdentityKey[1:], "", now)
				if recErr != nil {
					e.omemoMu.Unlock()
					return nil, true, recErr
				}
				peer = recorded
			}
		}
		if peer == nil {
			continue
		}
		if err := e.trustOwnOMEMODevice(acct, omemo.ProtocolLegacy, r.JID, r.Device, now); err != nil {
			e.omemoMu.Unlock()
			return nil, true, err
		}
		switch peer.State {
		case omemo.TrustRejected:
			continue
		case omemo.TrustTrusted, omemo.TrustVerified:
		default:
			if acct.LegacyHasSession(r.JID.Bare().String(), r.Device) || bundle != nil {
				newUnknown = append(newUnknown, r)
			}
			continue
		}
		if !acct.LegacyHasSession(r.JID.Bare().String(), r.Device) {
			if bundle == nil {
				continue
			}
			if err := acct.LegacyBuildActiveSession(r.JID.Bare().String(), r.Device, bundle, now.Unix(), rand.Reader); err != nil {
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
			return nil, true, omemoLegacyUntrustedError(newUnknown)
		}
		e.omemoMu.Unlock()
		return nil, true, fmt.Errorf("%w: no usable legacy OMEMO recipient devices", ErrOMEMONoDevices)
	}
	// Unknown devices are skipped; trusted devices can still receive the
	// message. Newly pinned identities are persisted with the prepared stanza.

	key := make([]byte, 16)
	if _, err := rand.Read(key); err != nil {
		e.omemoMu.Unlock()
		return nil, true, err
	}
	iv := make([]byte, 12)
	if _, err := rand.Read(iv); err != nil {
		e.omemoMu.Unlock()
		return nil, true, err
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		e.omemoMu.Unlock()
		return nil, true, err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		e.omemoMu.Unlock()
		return nil, true, err
	}
	ciphertext := gcm.Seal(nil, iv, []byte(body), nil)
	if len(ciphertext) < 16 {
		e.omemoMu.Unlock()
		return nil, true, errors.New("legacy payload encryption failed")
	}
	tag := ciphertext[len(ciphertext)-16:]
	payload := append([]byte(nil), ciphertext[:len(ciphertext)-16]...)
	keyMaterial := append(append([]byte(nil), key...), tag...)
	keys := make([]xmppwire.LegacyKey, 0, len(usable))
	for _, r := range usable {
		wireKey, preKey, encErr := acct.LegacyEncryptKeyMaterial(r.JID.Bare().String(), r.Device, keyMaterial, now.Unix())
		if encErr != nil {
			e.omemoMu.Unlock()
			return nil, true, encErr
		}
		keys = append(keys, xmppwire.LegacyKey{Device: r.Device, Data: wireKey, PreKey: preKey})
	}
	stanza, err := xmppwire.BuildLegacyMessage(event, acct.DeviceID, iv, keys, payload, true)
	if err != nil {
		e.omemoMu.Unlock()
		return nil, true, err
	}
	if _, _, err := e.ensureOMEMOChatEncrypted(ctx, store, event.Chat); err != nil {
		e.omemoMu.Unlock()
		return nil, true, err
	}
	if err := e.savePreparedOMEMO(ctx, store, rec, acct, omemo.Protocol2+","+omemo.ProtocolLegacy, job.ID, stanza); err != nil {
		e.omemoMu.Unlock()
		return nil, true, err
	}
	e.omemoMu.Unlock()
	return stanza, true, nil
}
