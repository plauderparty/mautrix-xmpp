package engine

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"errors"
	"fmt"
	"time"
	"unicode/utf8"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/messaging"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/omemo"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/xmpp/wire"
)

func openLegacyPayload(keyMaterial, iv, payload []byte) ([]byte, error) {
	if (len(keyMaterial) != 32 && len(keyMaterial) != 16) || len(iv) != 12 {
		return nil, fmt.Errorf("%w: legacy payload parameters", omemo.ErrMalformed)
	}
	block, err := aes.NewCipher(keyMaterial[:16])
	if err != nil {
		return nil, err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	combined := append([]byte(nil), payload...)
	if len(keyMaterial) == 32 {
		// Standard OMEMO 0.3 carries the GCM tag in the encrypted key
		// material and the payload is ciphertext only.
		combined = append(combined, keyMaterial[16:32]...)
	}
	plaintext, err := gcm.Open(nil, iv, combined, nil)
	if err != nil {
		return nil, fmt.Errorf("%w: legacy payload authentication", omemo.ErrMalformed)
	}
	return plaintext, nil
}

func (e *Engine) handleLegacyOMEMOInbound(ctx context.Context, conn Connection, stanza *xmppwire.Element, info *xmppwire.MessageInfo, enc *xmppwire.EncryptedInbound, opts xmppwire.DecodeOptions) (bool, error) {
	store, ok := e.omemoInfra()
	if !ok || enc == nil || enc.Protocol != omemo.ProtocolLegacy || enc.Base == nil || enc.Base.Chat.Kind != messaging.ChatDirect || enc.Legacy == nil {
		return false, nil
	}
	base := enc.Base
	if base.OriginID != "" {
		suppressed, err := e.store.IsBridgeOrigin(ctx, e.cfg.Account, base.Chat.PortalID(), base.OriginID)
		if err != nil {
			return true, fmt.Errorf("%w: check OMEMO echo: %v", ErrStorage, err)
		}
		if suppressed {
			e.recordSuppressedEchoAliases(ctx, base)
			acknowledge(conn, stanza)
			return true, nil
		}
	}
	if checker, ok := e.store.(omemoSeenChecker); ok {
		pre := *base
		pre.Kind = messaging.EventMessage
		seen, seenErr := checker.HasSeen(ctx, pre.DedupKeys())
		if seenErr != nil && ctx.Err() == nil {
			return true, fmt.Errorf("%w: check OMEMO dedup: %v", ErrStorage, seenErr)
		}
		if seen {
			acknowledge(conn, stanza)
			return true, nil
		}
	}

	e.omemoMu.Lock()
	rec, err := store.LoadOMEMOAccount(ctx, e.cfg.Account)
	if err != nil {
		e.omemoMu.Unlock()
		return true, fmt.Errorf("%w: load OMEMO state: %v", ErrStorage, err)
	}
	if rec == nil {
		e.omemoMu.Unlock()
		return false, nil
	}
	rec.Normalize()
	if rec.Status != omemo.StatusActive || rec.Desired == omemo.DesiredDisabled || rec.Sealed == "" {
		e.omemoMu.Unlock()
		return false, nil
	}
	acct, err := e.unsealOMEMOAccount(e.cfg.Account, rec.Sealed)
	if err != nil {
		e.omemoMu.Unlock()
		_ = e.omemoDisable(ctx, omemo.ReasonIntegrity, "stored OMEMO state cannot be decrypted", true)
		return false, nil
	}
	if acct.Legacy == nil {
		e.omemoMu.Unlock()
		_ = e.omemoDisable(ctx, omemo.ReasonIntegrity, "legacy OMEMO state is missing", true)
		return false, nil
	}
	now := e.cfg.Now()
	senderBare := base.Sender.Bare()
	senderDevice := enc.Legacy.SID
	if enc.Legacy.PreKey {
		identityRaw, idErr := omemo.LegacyPreKeyIdentity(enc.Legacy.Key)
		if idErr != nil {
			e.omemoMu.Unlock()
			return false, nil
		}
		peer, _, recErr := acct.RecordPeer(omemo.ProtocolLegacy, senderBare.String(), senderDevice, identityRaw, "", now)
		if recErr != nil {
			e.omemoMu.Unlock()
			if !errors.Is(recErr, omemo.ErrIdentityChanged) {
				e.log.Debug().Err(recErr).Msg("Could not pin legacy OMEMO device identity")
			}
			return false, nil
		}
		if peer.State == omemo.TrustRejected {
			e.omemoMu.Unlock()
			return false, nil
		}
	} else if peer := acct.Peer(omemo.ProtocolLegacy, senderBare.String(), senderDevice); peer != nil && peer.State == omemo.TrustRejected {
		e.omemoMu.Unlock()
		return false, nil
	}
	decryptResult, decErr := acct.LegacyDecryptKeyMaterialResult(senderBare.String(), senderDevice, enc.Legacy.Key, enc.Legacy.PreKey, now.Unix())
	if decErr != nil {
		e.omemoMu.Unlock()
		if errors.Is(decErr, omemo.ErrDuplicate) {
			// The ratchet already consumed this message key. This is expected
			// for duplicate live/MAM/carbon copies and must never become a
			// visible unsupported-content placeholder.
			acknowledge(conn, stanza)
			return true, nil
		}
		e.log.Debug().
			Str("error_type", errorCategory(decErr)).
			Bool("is_mam", base.IsMAM).
			Msg("Legacy OMEMO message could not be decrypted")
		return false, nil
	}
	keyMaterial := decryptResult.KeyMaterial
	consumedPreKey := decryptResult.ConsumedPreKey
	if err := e.trustOwnOMEMODevice(acct, omemo.ProtocolLegacy, senderBare, senderDevice, now); err != nil {
		e.omemoMu.Unlock()
		return true, fmt.Errorf("%w: trust own legacy OMEMO device: %v", ErrStorage, err)
	}
	e.invalidateOMEMODeviceIfUnknown(senderBare, true, senderDevice)
	var event *messaging.Event
	if !enc.Legacy.HasPayload {
		if len(keyMaterial) != 16 {
			event = omemoPlaceholder(base, legacyPlaceholderMarker)
		}
		// A valid key transport element is a protocol control message.
	} else if len(keyMaterial) != 32 && len(keyMaterial) != 16 {
		event = omemoPlaceholder(base, legacyPlaceholderMarker)
	} else {
		plaintext, openErr := openLegacyPayload(keyMaterial, enc.Legacy.IV, enc.Legacy.Payload)
		if openErr != nil || !utf8.Valid(plaintext) || len(plaintext) > messaging.MaxBodyBytes {
			event = omemoPlaceholder(base, legacyPlaceholderMarker)
		} else {
			content := xmppwire.BuildBodyMessage(string(plaintext))
			decoded, decodeErr := xmppwire.DecodeDecryptedContent(base, content, opts)
			if decodeErr != nil {
				event = omemoPlaceholder(base, legacyPlaceholderMarker)
			} else {
				event = decoded
				applyOuterReplyMetadata(event, enc)
				applyOuterCorrectionMetadata(event, enc.Inner)
			}
		}
	}
	_, chatChanged, err := e.ensureOMEMOChatEncrypted(ctx, store, base.Chat)
	if err != nil {
		e.omemoMu.Unlock()
		return true, fmt.Errorf("%w: persist OMEMO chat policy: %v", ErrStorage, err)
	}
	if event != nil {
		event.RemoteID = assignRemoteID(event)
	}
	inboxItem, capture, inboxInserted, persistErr := e.persistDecryptedOMEMO(ctx, store, rec, acct, event, info, omemo.Protocol2+","+omemo.ProtocolLegacy, now)
	if persistErr != nil {
		e.omemoMu.Unlock()
		return true, fmt.Errorf("%w: %v", ErrStorage, persistErr)
	}
	e.omemoMu.Unlock()

	acknowledge(conn, stanza)
	if enc.Legacy.PreKey && !senderBare.EqualBare(e.cfg.Account) {
		e.sendLegacyEmptyAck(ctx, conn, senderBare, senderDevice)
	}
	if consumedPreKey {
		// A consumed one-time prekey was removed locally by commit(). Republish
		// the bundle even when the sender replaced a session for an
		// already-known device; otherwise peers can fetch a consumed prekey.
		go func() {
			refreshCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			if err := e.bootstrapOMEMO(refreshCtx, true); err != nil {
				e.log.Debug().Err(err).Msg("Background legacy OMEMO bundle refresh deferred")
			}
		}()
	}
	if event == nil {
		return true, nil
	}
	if capture {
		if e.captureArchiveEvent(ctx, info, event) {
			return true, nil
		}
		id, inserted, persistErr := e.persistInbound(ctx, event)
		if persistErr != nil {
			e.log.Warn().Err(persistErr).Str("portal", event.Chat.PortalID()).Msg("Failed to retain uncaptured legacy OMEMO event")
		} else if inserted && e.claimInboxDelivery(id) {
			e.deliverClaimedInbox(ctx, id, event, 0, e.cfg.Now())
		}
		return true, nil
	}
	if !inboxInserted {
		return true, nil
	}
	if err := e.deliverEvent(ctx, event); err != nil {
		e.log.Warn().Err(err).Str("inbox_id", inboxItem.ID).Msg("Inbound legacy OMEMO event delivery deferred")
		e.scheduleInboxRetry(inboxItem.ID, 1, err)
	} else if chatChanged && !base.IsMAM && len(event.Unsupported) == 0 {
		e.notifyOMEMOChatEnabled(ctx, base.Chat)
	}
	return true, nil
}

func (e *Engine) sendLegacyEmptyAck(ctx context.Context, conn Connection, sender identity.JID, senderDevice uint32) {
	store, ok := e.omemoInfra()
	if !ok || conn == nil {
		return
	}
	e.omemoMu.Lock()
	rec, err := store.LoadOMEMOAccount(ctx, e.cfg.Account)
	if err != nil || rec == nil || rec.Status != omemo.StatusActive || rec.Sealed == "" {
		e.omemoMu.Unlock()
		return
	}
	acct, err := e.unsealOMEMOAccount(e.cfg.Account, rec.Sealed)
	if err != nil || acct.Legacy == nil {
		e.omemoMu.Unlock()
		return
	}
	keyMaterial := make([]byte, 16)
	if _, err := rand.Read(keyMaterial); err != nil {
		e.omemoMu.Unlock()
		return
	}
	wireKey, preKey, err := acct.LegacyEncryptKeyMaterial(sender.Bare().String(), senderDevice, keyMaterial, e.cfg.Now().Unix())
	if err != nil {
		e.omemoMu.Unlock()
		return
	}
	iv := make([]byte, 12)
	if _, err := rand.Read(iv); err != nil {
		e.omemoMu.Unlock()
		return
	}
	sealed, err := e.sealOMEMOAccount(e.cfg.Account, acct)
	if err != nil {
		e.omemoMu.Unlock()
		return
	}
	rec.Sealed = sealed
	rec.UpdatedAt = time.Now().UTC()
	_, err = store.SaveOMEMOAccount(ctx, *rec, rec.Revision)
	e.omemoMu.Unlock()
	if err != nil {
		return
	}
	event := &messaging.Event{
		Account:   e.cfg.Account,
		Chat:      messaging.DirectChat(sender.Bare()),
		OriginID:  randomID("omemo-legacy-ack-"),
		Timestamp: e.cfg.Now(),
		Kind:      messaging.EventMessage,
	}
	msg, err := xmppwire.BuildLegacyMessage(event, acct.DeviceID, iv,
		[]xmppwire.LegacyKey{{Device: senderDevice, Data: wireKey, PreKey: preKey}}, nil, false)
	if err != nil {
		return
	}
	if err := conn.Send(ctx, msg); err != nil {
		e.log.Debug().Err(err).Msg("Failed to send legacy OMEMO key exchange acknowledgement")
	}
}
