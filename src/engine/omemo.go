package engine

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"net"
	"sort"
	"strings"
	"syscall"
	"time"
	"unicode"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/messaging"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/omemo"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/xmpp/conn"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/xmpp/wire"
)

const (
	omemoRequestTimeout  = 10 * time.Second
	omemoLabel           = "mautrix-xmpp"
	omemoSPKRotation     = 30 * 24 * time.Hour
	omemoMaxDetailLength = 200
)

// omemoRequiredPEPFeatures lists the PEP features that setup and verification
// depend on. Open node access is requested in publish-options and verified by
// publication/read-back instead of requiring servers to advertise
// pubsub#access-open, which some PEP implementations omit.
var omemoRequiredPEPFeatures = []string{
	"http://jabber.org/protocol/pubsub#persistent-items",
	"http://jabber.org/protocol/pubsub#publish-options",
	"http://jabber.org/protocol/pubsub#retrieve-items",
}

var ErrOMEMOUnavailable = errors.New("OMEMO is not available for this account")

// OMEMOStatus is a redacted account state snapshot for commands and tests.
type OMEMOStatus struct {
	Account     string
	Desired     string
	Status      string
	Reason      string
	Detail      string
	Protocols   string
	DeviceID    uint32
	Generation  uint64
	Notice      string
	UpdatedAt   time.Time
	Fingerprint string
}

// OMEMODeviceStatus describes a pinned remote device for trust commands.
type OMEMODeviceStatus struct {
	JID         string
	DeviceID    uint32
	Protocol    string
	Label       string
	State       string
	Fingerprint string
	FirstSeen   time.Time
	VerifiedAt  time.Time
}

func (e *Engine) omemoInfra() (OMEMOStore, bool) {
	store, ok := e.store.(OMEMOStore)
	return store, ok && e.cfg.OMEMOBox != nil
}

const (
	omemo2PlaceholderMarker = "encrypted:urn:xmpp:omemo:2"
	legacyPlaceholderMarker = "encrypted:eu.siacs.conversations.axolotl"
)

func omemoSupportedMarker(marker string) bool {
	return marker == omemo2PlaceholderMarker || marker == legacyPlaceholderMarker
}

// markOMEMOChatEncrypted persists the sticky per-chat policy and reports
// whether this call made the transition. Callers must not hold omemoMu when
// passing a store that could block; the OMEMO inbound handlers call it while
// serializing ratchet state.
func markOMEMOChatEncrypted(ctx context.Context, store OMEMOStore, account identity.JID, chat messaging.Chat) (bool, error) {
	mode, err := store.GetOMEMOChatMode(ctx, account, chat.PortalID())
	if err != nil {
		return false, err
	}
	if mode == omemo.ChatEncrypted || mode == omemo.ChatPlaintext {
		// Required chats are already sticky; an explicit plaintext chat must
		// not be silently switched back to encrypted by inbound traffic.
		return false, nil
	}
	if err := store.SetOMEMOChatMode(ctx, account, chat.PortalID(), omemo.ChatEncrypted); err != nil {
		return false, err
	}
	return true, nil
}

// ensureOMEMOChatEncrypted serializes automatic encryption transitions with
// explicit commands so a concurrent plaintext choice cannot be overwritten. It
// returns the policy observed before the possible transition.
func (e *Engine) ensureOMEMOChatEncrypted(ctx context.Context, store OMEMOStore, chat messaging.Chat) (previous string, changed bool, err error) {
	e.omemoChatMu.Lock()
	defer e.omemoChatMu.Unlock()
	previous, err = store.GetOMEMOChatMode(ctx, e.cfg.Account, chat.PortalID())
	if err != nil || previous == omemo.ChatEncrypted || previous == omemo.ChatPlaintext {
		return previous, false, err
	}
	if err := store.SetOMEMOChatMode(ctx, e.cfg.Account, chat.PortalID(), omemo.ChatEncrypted); err != nil {
		return previous, false, err
	}
	return previous, true, nil
}

func (e *Engine) notifyOMEMOChatEnabled(ctx context.Context, chat messaging.Chat) {
	sink, ok := e.sink.(OMEMOChatSink)
	if !ok || chat.Kind != messaging.ChatDirect {
		return
	}
	key := e.cfg.Account.Bare().String() + "\x00" + chat.PortalID()
	e.omemoChatNoticeMu.Lock()
	if e.omemoChatNotices == nil {
		e.omemoChatNotices = make(map[string]struct{})
	}
	if _, already := e.omemoChatNotices[key]; already {
		e.omemoChatNoticeMu.Unlock()
		return
	}
	// Reserve the notice while the callback runs so concurrent handlers cannot
	// deliver duplicates. A failed callback releases the reservation for retry.
	e.omemoChatNotices[key] = struct{}{}
	e.omemoChatNoticeMu.Unlock()
	sendCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	if err := sink.HandleOMEMOChatEnabled(sendCtx, e.cfg.Account, chat); err != nil {
		e.omemoChatNoticeMu.Lock()
		delete(e.omemoChatNotices, key)
		e.omemoChatNoticeMu.Unlock()
		e.log.Warn().Err(err).Str("portal", chat.PortalID()).Msg("Failed to deliver OMEMO chat-enabled notice")
	}
}

func omemoAccountAAD(account identity.JID) []byte {
	return []byte("mautrix-xmpp-omemo-account-v1\x00" + account.Bare().String())
}

// mergeOMEMOProtocols records every protocol version observed or published in
// the account record. Updating one direction must not drop the other version.
func mergeOMEMOProtocols(existing, used string) string {
	has2, hasLegacy := false, false
	for _, list := range []string{existing, used} {
		for _, p := range strings.Split(list, ",") {
			switch strings.TrimSpace(p) {
			case omemo.Protocol2:
				has2 = true
			case omemo.ProtocolLegacy:
				hasLegacy = true
			}
		}
	}
	switch {
	case has2 && hasLegacy:
		return omemo.Protocol2 + "," + omemo.ProtocolLegacy
	case has2:
		return omemo.Protocol2
	case hasLegacy:
		return omemo.ProtocolLegacy
	default:
		return ""
	}
}

func (e *Engine) sealOMEMOAccount(account identity.JID, acct *omemo.Account) (string, error) {
	raw, err := acct.Marshal()
	if err != nil {
		return "", err
	}
	sealed, err := e.cfg.OMEMOBox.Seal(raw, omemoAccountAAD(account))
	clear(raw)
	return sealed, err
}

func (e *Engine) unsealOMEMOAccount(account identity.JID, sealed string) (*omemo.Account, error) {
	if sealed == "" {
		return nil, omemo.ErrMalformed
	}
	raw, err := e.cfg.OMEMOBox.Open(sealed, omemoAccountAAD(account))
	if err != nil {
		return nil, err
	}
	defer clear(raw)
	return omemo.UnmarshalAccount(raw)
}

func omemoSanitizeDetail(v string) string {
	v = strings.Map(func(r rune) rune {
		if unicode.IsControl(r) {
			return ' '
		}
		return r
	}, strings.TrimSpace(v))
	if len(v) > omemoMaxDetailLength {
		v = v[:omemoMaxDetailLength]
	}
	return v
}

func omemoIQError(err error) (string, bool) {
	var iqErr *IQError
	if !errors.As(err, &iqErr) {
		return "", false
	}
	return iqErr.Condition, true
}

// omemoTransientError reports whether an operation failure is consistent with
// ordinary connectivity trouble and should be retried after reconnecting.
func omemoTransientError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, ErrNotConnected) || errors.Is(err, ErrOMEMOUnavailable) ||
		errors.Is(err, xmppconn.ErrAmbiguousSend) || errors.Is(err, ErrOMEMOSetupPending) || errors.Is(err, io.EOF) ||
		errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, syscall.ECONNRESET) ||
		errors.Is(err, syscall.EPIPE) || errors.Is(err, syscall.ETIMEDOUT) {
		return true
	}
	var netErr net.Error
	if errors.As(err, &netErr) {
		return true
	}
	if cond, ok := omemoIQError(err); ok {
		switch cond {
		case "timeout", "internal-server-error", "resource-constraint", "remote-server-timeout", "system-shutdown", "undefined-condition":
			return true
		}
	}
	return false
}

// omemoPermanentError reports whether retrying the same operation without
// state or server changes cannot succeed.
func omemoPermanentError(err error) bool {
	return err != nil && !omemoTransientError(err)
}

func (e *Engine) omemoRequest(ctx context.Context, iq *xmppwire.Element) (*xmppwire.Element, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	reqCtx, cancel := context.WithTimeout(ctx, omemoRequestTimeout)
	defer cancel()
	expected := iq.Attr("to")
	if expected == "" {
		expected = e.cfg.Account.Bare().String()
	}
	res, err := e.RequestIQFrom(reqCtx, iq, expected)
	if err != nil {
		return nil, err
	}
	if res == nil {
		return nil, errors.New("empty IQ response")
	}
	return res, nil
}

func (e *Engine) omemoFeatures(ctx context.Context) ([]string, error) {
	iq := xmppwire.BuildDiscoInfo(e.cfg.Account.Bare().String(), randomID("omemo-disco-"))
	res, err := e.omemoRequest(ctx, iq)
	if err != nil {
		return nil, err
	}
	query := res.Child(xmppwire.NSDiscoInfo, "query")
	if query == nil {
		return nil, errors.New("disco response has no query")
	}
	var out []string
	for _, f := range query.ChildrenNamed(xmppwire.NSDiscoInfo, "feature") {
		if v := f.Attr("var"); v != "" {
			out = append(out, v)
		}
	}
	return out, nil
}

func missingFeatures(have []string, want []string) []string {
	set := make(map[string]struct{}, len(have))
	for _, f := range have {
		set[f] = struct{}{}
	}
	var missing []string
	for _, f := range want {
		if _, ok := set[f]; !ok {
			missing = append(missing, f)
		}
	}
	return missing
}

func (e *Engine) omemoFetchDevices(ctx context.Context, jid identity.JID) ([]xmppwire.OMEMODevice, error) {
	iq := xmppwire.BuildPubSubFetch(jid.Bare().String(), xmppwire.OMEMONodeDevices, nil, randomID("omemo-dev-"))
	res, err := e.omemoRequest(ctx, iq)
	if err != nil {
		if cond, ok := omemoIQError(err); ok && cond == "item-not-found" {
			return nil, nil
		}
		return nil, err
	}
	return xmppwire.DecodeOMEMODeviceList(res)
}

var errOMEMOBundleMissing = errors.New("OMEMO bundle is missing")

func (e *Engine) omemoFetchBundle(ctx context.Context, jid identity.JID, device uint32) (*omemo.Bundle, error) {
	iq := xmppwire.BuildPubSubFetch(jid.Bare().String(), xmppwire.OMEMONodeBundles,
		[]string{xmppwire.DeviceIDString(device)}, randomID("omemo-bundle-"))
	res, err := e.omemoRequest(ctx, iq)
	if err != nil {
		if cond, ok := omemoIQError(err); ok && cond == "item-not-found" {
			return nil, errOMEMOBundleMissing
		}
		return nil, err
	}
	bundle, err := xmppwire.DecodeOMEMOBundle(res, device)
	if err != nil {
		return nil, err
	}
	return bundle, nil
}

func (e *Engine) omemoPublish(ctx context.Context, node, itemID string, payload *xmppwire.Element, opts, config [][2]string, publishID string) error {
	to := e.cfg.Account.Bare().String()
	req := xmppwire.BuildPubSubPublish(to, node, itemID, payload, opts, publishID)
	_, err := e.omemoRequest(ctx, req)
	if err == nil {
		return nil
	}
	cond, isIQ := omemoIQError(err)
	if !isIQ || (cond != "precondition-not-met" && cond != "conflict" && cond != "not-acceptable") {
		return err
	}
	cfgReq := xmppwire.BuildPubSubConfigure(to, node, config, randomID("omemo-cfg-"))
	if _, cfgErr := e.omemoRequest(ctx, cfgReq); cfgErr != nil {
		return fmt.Errorf("configure PEP node %s: %w", node, cfgErr)
	}
	retryReq := xmppwire.BuildPubSubPublish(to, node, itemID, payload, opts, randomID("omemo-pub-"))
	if _, retryErr := e.omemoRequest(ctx, retryReq); retryErr != nil {
		return retryErr
	}
	return nil
}

func deviceMap(devices []xmppwire.OMEMODevice) map[uint32]xmppwire.OMEMODevice {
	out := make(map[uint32]xmppwire.OMEMODevice, len(devices))
	for _, d := range devices {
		out[d.ID] = d
	}
	return out
}

func (e *Engine) omemoPublishOwn(ctx context.Context, acct *omemo.Account, ownDevices []xmppwire.OMEMODevice) error {
	accountJID := e.cfg.Account.Bare()
	bundle, err := acct.Bundle()
	if err != nil {
		return err
	}
	if err := e.omemoPublish(ctx, xmppwire.OMEMONodeBundles, xmppwire.DeviceIDString(acct.DeviceID), xmppwire.BuildOMEMOBundle(bundle),
		[][2]string{{"pubsub#max_items", "max"}, {"pubsub#access_model", "open"}},
		[][2]string{{"pubsub#persist_items", "true"}, {"pubsub#max_items", "max"}, {"pubsub#access_model", "open"}},
		randomID("omemo-pub-bundle-")); err != nil {
		return err
	}
	labelSig, err := acct.Identity.Sign([]byte(omemoLabel))
	if err != nil {
		return err
	}
	list := make([]xmppwire.OMEMODevice, 0, len(ownDevices)+1)
	for _, dev := range ownDevices {
		if dev.ID != acct.DeviceID {
			list = append(list, dev)
		}
	}
	list = append(list, xmppwire.OMEMODevice{ID: acct.DeviceID, Label: omemoLabel, LabelSig: labelSig})
	if err := e.omemoPublish(ctx, xmppwire.OMEMONodeDevices, "current", xmppwire.BuildOMEMODeviceList(list),
		[][2]string{{"pubsub#access_model", "open"}},
		[][2]string{{"pubsub#persist_items", "true"}, {"pubsub#max_items", "1"}, {"pubsub#access_model", "open"}},
		randomID("omemo-pub-devices-")); err != nil {
		return err
	}
	// Verify what the server actually stores for our device. A silently
	// rejected publish must disable OMEMO rather than leave peers encrypting
	// to a bundle we do not have published.
	published, err := e.omemoFetchBundle(ctx, accountJID, acct.DeviceID)
	if err != nil {
		return fmt.Errorf("verify published OMEMO bundle: %w", err)
	}
	if !bytesEqual(published.IdentityKey, bundle.IdentityKey) || published.SignedPreKeyID != bundle.SignedPreKeyID || !bytesEqual(published.SignedPreKey, bundle.SignedPreKey) {
		return errors.New("published OMEMO bundle does not match local state")
	}
	devices, err := e.omemoFetchDevices(ctx, accountJID)
	if err != nil {
		return fmt.Errorf("verify published OMEMO device list: %w", err)
	}
	found := false
	for _, dev := range devices {
		if dev.ID == acct.DeviceID {
			found = true
			break
		}
	}
	if !found {
		return errors.New("published OMEMO device list does not contain this device")
	}
	e.storeCachedOMEMODevices(accountJID, devices)
	return nil
}

func bytesEqual(a, b []byte) bool {
	if len(a) != len(b) {
		return false
	}
	var diff byte
	for i := range a {
		diff |= a[i] ^ b[i]
	}
	return diff == 0
}

// omemoDisable transitions an account to disabled with a machine-readable
// reason. notify controls whether this is an automatic failure that owes the
// user one notice. Callers must not hold omemoMu.
func (e *Engine) omemoDisable(ctx context.Context, reason, detail string, notify bool) error {
	store, ok := e.omemoInfra()
	if !ok {
		return ErrOMEMOUnavailable
	}
	detail = omemoSanitizeDetail(detail)
	var rec *omemo.StoredAccount
	e.omemoMu.Lock()
	existing, err := store.LoadOMEMOAccount(ctx, e.cfg.Account)
	if err != nil {
		e.omemoMu.Unlock()
		return err
	}
	if existing == nil {
		existing = &omemo.StoredAccount{
			Account: e.cfg.Account.Bare().String(), Desired: omemo.DesiredEnabled,
			Status: omemo.StatusDisabled, Reason: reason, Detail: detail,
			Generation: 0, Notice: omemo.NoticeNone, UpdatedAt: time.Now().UTC(),
		}
		if notify {
			existing.Generation = 1
			existing.Notice = omemo.NoticePending
		}
		rev, createErr := store.CreateOMEMOAccount(ctx, *existing)
		if createErr != nil {
			e.omemoMu.Unlock()
			return createErr
		}
		existing.Revision = rev
		rec = existing
	} else {
		if existing.Desired == omemo.DesiredDisabled {
			notify = false
			reason = omemo.ReasonUserDisabled
			detail = ""
		}
		if existing.Status == omemo.StatusDisabled && existing.Reason == reason {
			// Already disabled; never repeat a notice for the same failure.
			e.omemoMu.Unlock()
			return nil
		}
		if existing.Generation == 0 && notify {
			existing.Generation = 1
		} else if notify {
			existing.Generation++
		}
		existing.Status = omemo.StatusDisabled
		existing.Reason = reason
		existing.Detail = detail
		if notify {
			existing.Notice = omemo.NoticePending
		} else {
			existing.Notice = omemo.NoticeNone
		}
		existing.UpdatedAt = time.Now().UTC()
		rev, saveErr := store.SaveOMEMOAccount(ctx, *existing, existing.Revision)
		if saveErr != nil {
			e.omemoMu.Unlock()
			return saveErr
		}
		existing.Revision = rev
		rec = existing
	}
	e.omemoMu.Unlock()
	signalChannel(e.deferredWake)
	if rec != nil && rec.Notice == omemo.NoticePending {
		e.omemoDeliverNotice(ctx, rec)
	}
	return nil
}

func (e *Engine) omemoDeliverNotice(ctx context.Context, rec *omemo.StoredAccount) {
	sink, ok := e.sink.(OMEMOSink)
	if !ok || rec == nil || rec.Notice != omemo.NoticePending {
		return
	}
	sendCtx := ctx
	var cancel context.CancelFunc
	if sendCtx == nil || sendCtx.Err() != nil {
		sendCtx, cancel = context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
	}
	if err := sink.HandleOMEMODisabled(sendCtx, e.cfg.Account, rec); err != nil {
		e.log.Warn().Err(err).Str("account", e.cfg.Account.Bare().String()).Msg("Failed to deliver OMEMO disabled notice; will retry")
		return
	}
	store, ok := e.omemoInfra()
	if !ok {
		return
	}
	if err := store.SetOMEMONoticeState(sendCtx, e.cfg.Account, rec.Generation, omemo.NoticeSent); err != nil && !errors.Is(err, omemo.ErrStoreConflict) {
		e.log.Warn().Err(err).Msg("Failed to record OMEMO notice delivery")
	}
}

// FlushOMEMONotice retries a pending auto-disable notice, for example after
// the Matrix send failed or the bridge restarted.
func (e *Engine) FlushOMEMONotice(ctx context.Context) {
	store, ok := e.omemoInfra()
	if !ok {
		return
	}
	rec, err := store.LoadOMEMOAccount(ctx, e.cfg.Account)
	if err != nil || rec == nil || rec.Status != omemo.StatusDisabled || rec.Notice != omemo.NoticePending {
		return
	}
	e.omemoDeliverNotice(ctx, rec)
}

// bootstrapOMEMO attempts account setup. It returns an error when setup failed
// or was deferred; transient failures leave the record pending for reconnect.
// If notify is true, a definitive failure auto-disables and notifies once.
func (e *Engine) bootstrapOMEMO(ctx context.Context, notify bool) error {
	if _, ok := e.omemoInfra(); !ok {
		return nil
	}
	e.omemoSetupMu.Lock()
	defer e.omemoSetupMu.Unlock()
	return e.bootstrapOMEMOLocked(ctx, notify)
}

func (e *Engine) bootstrapOMEMOLocked(ctx context.Context, notify bool) error {
	store, ok := e.omemoInfra()
	if !ok {
		return nil
	}
	accountJID := e.cfg.Account.Bare()
	e.omemoMu.Lock()
	rec, err := store.LoadOMEMOAccount(ctx, accountJID)
	if err != nil {
		e.omemoMu.Unlock()
		return err
	}
	if rec == nil {
		rec = &omemo.StoredAccount{
			Account: accountJID.String(), Desired: omemo.DesiredEnabled,
			Status: omemo.StatusPending, Notice: omemo.NoticeNone, UpdatedAt: time.Now().UTC(),
		}
		rev, createErr := store.CreateOMEMOAccount(ctx, *rec)
		if createErr != nil {
			e.omemoMu.Unlock()
			if errors.Is(createErr, omemo.ErrStoreConflict) {
				rec, err = store.LoadOMEMOAccount(ctx, accountJID)
				if err != nil || rec == nil {
					return createErr
				}
			} else {
				return createErr
			}
		} else {
			rec.Revision = rev
		}
	}
	rec.Normalize()
	if rec.Desired == omemo.DesiredDisabled || rec.Status == omemo.StatusDisabled {
		e.omemoMu.Unlock()
		return nil
	}
	e.omemoMu.Unlock()

	features, err := e.omemoFeatures(ctx)
	if err != nil {
		if omemoPermanentError(err) {
			return e.omemoDisable(ctx, omemo.ReasonUnsupported, "XMPP server does not provide OMEMO PEP support: "+err.Error(), notify)
		}
		return err
	}
	if missing := missingFeatures(features, omemoRequiredPEPFeatures); len(missing) > 0 {
		return e.omemoDisable(ctx, omemo.ReasonUnsupported, "XMPP server lacks required PEP features: "+strings.Join(missing, ", "), notify)
	}

	// Load or create the cryptographic account state. Network requests for
	// device-list collision checks happen outside omemoMu so inbound handling
	// on the receive loop can never deadlock against setup waiting for an IQ.
	var acct *omemo.Account
	dirty := false
	e.omemoMu.Lock()
	rec, err = store.LoadOMEMOAccount(ctx, accountJID)
	if err != nil {
		e.omemoMu.Unlock()
		return err
	}
	if rec == nil || rec.Desired == omemo.DesiredDisabled || rec.Status == omemo.StatusDisabled {
		e.omemoMu.Unlock()
		return nil
	}
	rec.Normalize()
	if rec.Sealed != "" {
		acct, err = e.unsealOMEMOAccount(accountJID, rec.Sealed)
		if err != nil {
			e.omemoMu.Unlock()
			return e.omemoDisable(ctx, omemo.ReasonIntegrity, "stored OMEMO state cannot be decrypted; key file or database mismatch", notify)
		}
	} else {
		e.omemoMu.Unlock()
		ownDevices, fetchErr := e.omemoFetchDevices(ctx, accountJID)
		if fetchErr != nil {
			if omemoPermanentError(fetchErr) {
				return e.omemoDisable(ctx, omemo.ReasonUnsupported, "cannot read own PEP device list: "+fetchErr.Error(), notify)
			}
			return fetchErr
		}
		existing := deviceMap(ownDevices)
		legacyOwn, legacyErr := e.omemoFetchLegacyDevices(ctx, accountJID)
		if legacyErr != nil {
			if omemoPermanentError(legacyErr) {
				return e.omemoDisable(ctx, omemo.ReasonUnsupported, "cannot read own legacy PEP device list: "+legacyErr.Error(), notify)
			}
			return legacyErr
		}
		usedIDs := make(map[uint32]struct{}, len(existing)+len(legacyOwn))
		for id := range existing {
			usedIDs[id] = struct{}{}
		}
		for _, id := range legacyOwn {
			usedIDs[id] = struct{}{}
		}
		var deviceID uint32
		for attempt := 0; attempt < 32; attempt++ {
			id, genErr := omemo.NewDeviceID(rand.Reader)
			if genErr != nil {
				return genErr
			}
			if _, used := usedIDs[id]; !used {
				deviceID = id
				break
			}
		}
		if deviceID == 0 {
			return errors.New("could not choose a free OMEMO device id")
		}
		newAcct, genErr := omemo.NewAccount(deviceID, e.cfg.Now(), rand.Reader)
		if genErr != nil {
			return genErr
		}
		// Reload after the network calls; another path may have initialized or
		// disabled the account in the meantime.
		e.omemoMu.Lock()
		rec, err = store.LoadOMEMOAccount(ctx, accountJID)
		if err != nil {
			e.omemoMu.Unlock()
			return err
		}
		if rec == nil || rec.Desired == omemo.DesiredDisabled || rec.Status == omemo.StatusDisabled {
			e.omemoMu.Unlock()
			return nil
		}
		rec.Normalize()
		if rec.Sealed != "" {
			acct, err = e.unsealOMEMOAccount(accountJID, rec.Sealed)
			if err != nil {
				e.omemoMu.Unlock()
				return e.omemoDisable(ctx, omemo.ReasonIntegrity, "stored OMEMO state cannot be decrypted; key file or database mismatch", notify)
			}
		} else {
			acct = newAcct
			rec.DeviceID = deviceID
			dirty = true
		}
	}

	// Prekey refill and signed-prekey rotation are local state changes; seal
	// and save before publishing so PEP never advertises keys we might lose.
	spkBefore, preKeyCountBefore := acct.SignedPreKey.ID, len(acct.PreKeys)
	if err := acct.MaybeRotateSignedPreKey(e.cfg.Now(), omemoSPKRotation, rand.Reader); err != nil {
		e.omemoMu.Unlock()
		return e.omemoDisable(ctx, omemo.ReasonIntegrity, "cannot rotate signed prekey: "+err.Error(), notify)
	}
	if err := acct.Refill(rand.Reader); err != nil {
		e.omemoMu.Unlock()
		return e.omemoDisable(ctx, omemo.ReasonIntegrity, "cannot replenish prekeys: "+err.Error(), notify)
	}
	legacyBeforePresent := acct.Legacy != nil
	legacyChanged, err := acct.EnsureLegacy(e.cfg.Now().Unix(), omemoSPKRotation, rand.Reader)
	if err != nil {
		e.omemoMu.Unlock()
		return e.omemoDisable(ctx, omemo.ReasonIntegrity, "cannot initialize legacy OMEMO keys: "+err.Error(), notify)
	}
	if legacyChanged || !legacyBeforePresent || acct.SignedPreKey.ID != spkBefore || len(acct.PreKeys) != preKeyCountBefore {
		dirty = true
	}
	if dirty || rec.Sealed == "" {
		sealed, sealErr := e.sealOMEMOAccount(accountJID, acct)
		if sealErr != nil {
			e.omemoMu.Unlock()
			return sealErr
		}
		rec.Sealed = sealed
		rec.DeviceID = acct.DeviceID
		rec.UpdatedAt = time.Now().UTC()
		rev, saveErr := store.SaveOMEMOAccount(ctx, *rec, rec.Revision)
		if saveErr != nil {
			e.omemoMu.Unlock()
			return saveErr
		}
		rec.Revision = rev
	}
	persistedRevision := rec.Revision
	e.omemoMu.Unlock()

	ownDevices, err := e.omemoFetchDevices(ctx, accountJID)
	if err != nil {
		if omemoPermanentError(err) {
			return e.omemoDisable(ctx, omemo.ReasonUnsupported, "cannot read own PEP device list: "+err.Error(), notify)
		}
		return err
	}
	if err := e.omemoPublishOwn(ctx, acct, ownDevices); err != nil {
		if omemoPermanentError(err) {
			return e.omemoDisable(ctx, omemo.ReasonSetupFailed, "OMEMO PEP publication failed: "+err.Error(), notify)
		}
		return err
	}
	if err := e.omemoPublishOwnLegacy(ctx, acct); err != nil {
		if omemoPermanentError(err) {
			return e.omemoDisable(ctx, omemo.ReasonSetupFailed, "legacy OMEMO PEP publication failed: "+err.Error(), notify)
		}
		return err
	}

	e.omemoMu.Lock()
	rec, err = store.LoadOMEMOAccount(ctx, accountJID)
	if err != nil {
		e.omemoMu.Unlock()
		return err
	}
	if rec == nil || rec.Desired == omemo.DesiredDisabled {
		e.omemoMu.Unlock()
		return nil
	}
	if rec.Revision == persistedRevision {
		// Only replace the sealed state if no inbound/outbound ratchet step or
		// trust change happened while PEP requests were in flight. Otherwise the
		// newer stored state already includes any prekey refund/rotation we
		// saved before publishing.
		sealed, sealErr := e.sealOMEMOAccount(accountJID, acct)
		if sealErr != nil {
			e.omemoMu.Unlock()
			return sealErr
		}
		rec.Sealed = sealed
	}
	rec.Status = omemo.StatusActive
	rec.Reason = omemo.ReasonNone
	rec.Detail = ""
	rec.DeviceID = acct.DeviceID
	rec.Protocols = omemo.Protocol2 + "," + omemo.ProtocolLegacy
	rec.Notice = omemo.NoticeNone
	rec.UpdatedAt = time.Now().UTC()
	rev, err := store.SaveOMEMOAccount(ctx, *rec, rec.Revision)
	e.omemoMu.Unlock()
	if err != nil {
		return err
	}
	rec.Revision = rev
	signalChannel(e.deferredWake)
	e.log.Info().Msg("OMEMO enabled")
	e.log.Debug().Str("account", accountJID.String()).Uint32("device_id", acct.DeviceID).Msg("OMEMO account state published")
	return nil
}

func (e *Engine) trackOMEMOAutoChatLocked(chat messaging.Chat) {
	if chat.Kind != messaging.ChatDirect {
		return
	}
	if e.omemoAutoChats == nil {
		e.omemoAutoChats = make(map[string]messaging.Chat)
	}
	e.omemoAutoChats[chat.PortalID()] = chat
}

// scheduleOMEMOAutoEnable retries a previously auto-disabled account once per
// failure generation after a peer sends OMEMO in a direct chat. The caller is
// the receive loop, so it only transitions the record to pending and starts
// setup asynchronously; IQ requests must never run synchronously there.
func (e *Engine) scheduleOMEMOAutoEnable(ctx context.Context, chat messaging.Chat) bool {
	store, ok := e.omemoInfra()
	if !ok {
		return false
	}
	e.omemoAutoMu.Lock()
	defer e.omemoAutoMu.Unlock()
	if e.omemoAutoInFlight {
		e.trackOMEMOAutoChatLocked(chat)
		return false
	}
	e.omemoMu.Lock()
	rec, err := store.LoadOMEMOAccount(ctx, e.cfg.Account)
	if err != nil {
		e.omemoMu.Unlock()
		e.log.Warn().Err(err).Msg("Failed to load OMEMO state for automatic recovery")
		return false
	}
	if rec == nil {
		e.omemoMu.Unlock()
		return false
	}
	rec.Normalize()
	if rec.Desired != omemo.DesiredEnabled || rec.Status != omemo.StatusDisabled ||
		(rec.Reason != omemo.ReasonUnsupported && rec.Reason != omemo.ReasonSetupFailed) {
		e.omemoMu.Unlock()
		return false
	}
	if e.omemoAutoTried && e.omemoAutoGeneration == rec.Generation {
		e.omemoMu.Unlock()
		return false
	}
	generation := rec.Generation
	rec.Status = omemo.StatusPending
	rec.Reason = omemo.ReasonNone
	rec.Detail = ""
	rec.UpdatedAt = e.cfg.Now()
	_, saveErr := store.SaveOMEMOAccount(ctx, *rec, rec.Revision)
	e.omemoMu.Unlock()
	if saveErr != nil {
		e.log.Warn().Err(saveErr).Msg("Failed to transition OMEMO to pending for automatic recovery")
		return false
	}
	// A pending disable notice is obsolete once recovery starts. Failure of the
	// automatic attempt stays silent so it never repeats the disable notice.
	_ = store.SetOMEMONoticeState(ctx, e.cfg.Account, generation, omemo.NoticeNone)
	e.omemoAutoInFlight = true
	e.omemoAutoTried = true
	e.omemoAutoGeneration = generation
	e.omemoAutoChats = nil
	e.trackOMEMOAutoChatLocked(chat)
	go e.autoEnableOMEMO(ctx)
	return true
}

func (e *Engine) autoEnableOMEMO(parent context.Context) {
	ctx, cancel := context.WithTimeout(parent, 2*time.Minute)
	defer cancel()
	conn := e.connection()
	attempted := false
	var err error
	e.omemoSetupMu.Lock()
	if store, ok := e.omemoInfra(); ok {
		e.omemoMu.Lock()
		rec, loadErr := store.LoadOMEMOAccount(ctx, e.cfg.Account)
		eligible := loadErr == nil && rec != nil && rec.Desired == omemo.DesiredEnabled && rec.Status == omemo.StatusPending
		e.omemoMu.Unlock()
		if loadErr != nil {
			err = loadErr
		} else if eligible {
			attempted = true
			err = e.bootstrapOMEMOLocked(ctx, false)
		}
	}
	e.omemoSetupMu.Unlock()

	active := false
	if attempted {
		if store, ok := e.omemoInfra(); ok {
			e.omemoMu.Lock()
			rec, loadErr := store.LoadOMEMOAccount(ctx, e.cfg.Account)
			if loadErr == nil && rec != nil {
				rec.Normalize()
				active = rec.Status == omemo.StatusActive && rec.Desired == omemo.DesiredEnabled
			}
			e.omemoMu.Unlock()
		}
	}
	var chats []messaging.Chat
	e.omemoAutoMu.Lock()
	if active {
		for _, chat := range e.omemoAutoChats {
			chats = append(chats, chat)
		}
	}
	e.omemoAutoChats = nil
	e.omemoAutoInFlight = false
	e.omemoAutoMu.Unlock()

	for _, chat := range chats {
		if e.hasDeferredOMEMOForChat(parent, chat) {
			// The deferred worker delivers the triggering message first and
			// sends the chat-enabled notice after it.
			continue
		}
		e.notifyOMEMOChatEnabled(parent, chat)
	}
	if attempted && err != nil && omemoTransientError(err) && parent.Err() == nil && conn != nil && e.connection() == conn {
		e.log.Debug().Err(err).Msg("Automatic OMEMO recovery deferred after transient failure")
		go e.retryOMEMOSetup(parent, conn)
	}
}

func (e *Engine) resetOMEMOAutoRecovery() {
	e.omemoAutoMu.Lock()
	e.omemoAutoTried = false
	e.omemoAutoGeneration = 0
	e.omemoAutoMu.Unlock()
}

// retryOMEMOSetup retries setup after a transient failure on the same live
// connection. It stops when that connection closes, the context is cancelled,
// OMEMO becomes active or is disabled, or a definitive failure has already
// transitioned the account.
func (e *Engine) retryOMEMOSetup(ctx context.Context, conn Connection) {
	store, ok := e.omemoInfra()
	if !ok || conn == nil {
		return
	}
	delay := 5 * time.Second
	for attempt := 1; attempt <= 3; attempt++ {
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
		if e.connection() != conn {
			return
		}
		rec, err := store.LoadOMEMOAccount(ctx, e.cfg.Account)
		if err != nil {
			continue
		}
		if rec == nil || rec.Desired == omemo.DesiredDisabled || rec.Status == omemo.StatusDisabled {
			return
		}
		err = e.bootstrapOMEMO(ctx, true)
		if err == nil || !omemoTransientError(err) {
			return
		}
		if attempt == 3 && ctx.Err() == nil && e.connection() == conn {
			// A persistently reachable stream whose setup still fails is an
			// automatic disable, never a transient outage. Use a bounded write
			// context so shutdown is not blocked by the notice path.
			disableCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
			_ = e.omemoDisable(disableCtx, omemo.ReasonSetupFailed, "OMEMO setup did not complete after retries: "+err.Error(), true)
			cancel()
			return
		}
		delay *= 2
	}
}

// UnpublishOMEMO removes this bridge device from the account's PEP nodes on a
// best-effort basis. It is used before logout while the XMPP session is still
// available; local secrets are deleted separately.
func (e *Engine) UnpublishOMEMO(ctx context.Context) {
	e.omemoSetupMu.Lock()
	defer e.omemoSetupMu.Unlock()
	store, ok := e.omemoInfra()
	if !ok || e.connection() == nil {
		return
	}
	rec, err := store.LoadOMEMOAccount(ctx, e.cfg.Account)
	if err != nil || rec == nil || rec.Sealed == "" {
		return
	}
	e.omemoMu.Lock()
	acct, err := e.unsealOMEMOAccount(e.cfg.Account, rec.Sealed)
	e.omemoMu.Unlock()
	if err != nil {
		return
	}
	e.omemoUnpublish(ctx, acct)
	e.omemoUnpublishLegacy(ctx, acct)
}

// OMEMOChatMode returns the persisted policy for one direct chat. Empty is
// automatic/sticky, "encrypted" is required and "plain" is explicit cleartext.
func (e *Engine) OMEMOChatMode(ctx context.Context, chat messaging.Chat) (string, error) {
	if chat.Kind != messaging.ChatDirect {
		return "", errors.New("OMEMO chat policy applies only to direct chats")
	}
	store, ok := e.omemoInfra()
	if !ok {
		return "", nil
	}
	mode, err := store.GetOMEMOChatMode(ctx, e.cfg.Account, chat.PortalID())
	if err != nil {
		return "", err
	}
	switch mode {
	case "", omemo.ChatEncrypted, omemo.ChatPlaintext:
		return mode, nil
	default:
		return "", errors.New("stored OMEMO chat policy is invalid")
	}
}

// SetOMEMOChatMode updates one direct chat's encryption policy. It is safe
// while offline because outbound encryption is resolved immediately before a
// send, and it affects only content not already committed for transmission.
func (e *Engine) SetOMEMOChatMode(ctx context.Context, chat messaging.Chat, mode string) error {
	if chat.Kind != messaging.ChatDirect {
		return errors.New("OMEMO chat policy applies only to direct chats")
	}
	if mode != omemo.ChatAuto && mode != omemo.ChatPlaintext && mode != omemo.ChatEncrypted {
		return errors.New("invalid OMEMO chat policy")
	}
	store, ok := e.omemoInfra()
	if !ok {
		return errors.New("OMEMO storage is unavailable")
	}
	e.omemoChatMu.Lock()
	defer e.omemoChatMu.Unlock()
	if err := store.SetOMEMOChatMode(ctx, e.cfg.Account, chat.PortalID(), mode); err != nil {
		return fmt.Errorf("save OMEMO chat policy: %w", err)
	}
	return nil
}

// OMEMOStatus returns the persisted state for the account. A fresh account
// with no row yet is reported as pending with default-enabled intent.
func (e *Engine) OMEMOStatus(ctx context.Context) (OMEMOStatus, error) {
	store, ok := e.omemoInfra()
	if !ok {
		return OMEMOStatus{Account: e.cfg.Account.Bare().String(), Status: omemo.StatusDisabled, Reason: omemo.ReasonUnsupported}, ErrOMEMOUnavailable
	}
	rec, err := store.LoadOMEMOAccount(ctx, e.cfg.Account)
	if err != nil {
		return OMEMOStatus{}, err
	}
	out := OMEMOStatus{
		Account: e.cfg.Account.Bare().String(), Desired: omemo.DesiredEnabled, Status: omemo.StatusPending,
	}
	if rec == nil {
		return out, nil
	}
	rec.Normalize()
	out.Desired, out.Status, out.Reason, out.Detail = rec.Desired, rec.Status, rec.Reason, rec.Detail
	out.Protocols, out.DeviceID, out.Generation, out.Notice = rec.Protocols, rec.DeviceID, rec.Generation, rec.Notice
	out.UpdatedAt = rec.UpdatedAt
	if rec.Sealed != "" {
		e.omemoMu.Lock()
		acct, err := e.unsealOMEMOAccount(e.cfg.Account, rec.Sealed)
		e.omemoMu.Unlock()
		if err == nil {
			out.Fingerprint = omemo.Fingerprint(acct.Identity.PublicKey())
			if out.DeviceID == 0 {
				out.DeviceID = acct.DeviceID
			}
		}
	}
	return out, nil
}

// EnableOMEMO clears a user or automatic disable and retries setup now when
// connected. A setup failure is persisted and returned to the command caller;
// it does not also create an unsolicited notice.
func (e *Engine) EnableOMEMO(ctx context.Context) error {
	store, ok := e.omemoInfra()
	if !ok {
		return ErrOMEMOUnavailable
	}
	e.omemoSetupMu.Lock()
	e.omemoMu.Lock()
	accountJID := e.cfg.Account.Bare()
	rec, err := store.LoadOMEMOAccount(ctx, accountJID)
	if err != nil {
		e.omemoMu.Unlock()
		e.omemoSetupMu.Unlock()
		return err
	}
	if rec == nil {
		rec = &omemo.StoredAccount{
			Account: accountJID.String(), Desired: omemo.DesiredEnabled, Status: omemo.StatusPending,
			Notice: omemo.NoticeNone, UpdatedAt: time.Now().UTC(),
		}
		rev, createErr := store.CreateOMEMOAccount(ctx, *rec)
		if createErr != nil {
			e.omemoMu.Unlock()
			e.omemoSetupMu.Unlock()
			return createErr
		}
		rec.Revision = rev
	} else {
		rec.Desired = omemo.DesiredEnabled
		rec.Status = omemo.StatusPending
		rec.Reason = omemo.ReasonNone
		rec.Detail = ""
		rec.UpdatedAt = time.Now().UTC()
		rev, saveErr := store.SaveOMEMOAccount(ctx, *rec, rec.Revision)
		if saveErr != nil {
			e.omemoMu.Unlock()
			e.omemoSetupMu.Unlock()
			return saveErr
		}
		rec.Revision = rev
	}
	e.omemoMu.Unlock()
	e.resetOMEMOAutoRecovery()
	// A pending failure notice is superseded by the user's explicit command.
	_ = store.SetOMEMONoticeState(ctx, accountJID, rec.Generation, omemo.NoticeNone)
	if e.connection() == nil {
		// The account is offline; setup will run after the next connection.
		e.omemoSetupMu.Unlock()
		return nil
	}
	err = e.bootstrapOMEMOLocked(ctx, false)
	if err == nil {
		if now, loadErr := store.LoadOMEMOAccount(ctx, accountJID); loadErr == nil && now != nil && now.Status == omemo.StatusDisabled {
			msg := now.Reason
			if now.Detail != "" {
				msg += ": " + now.Detail
			}
			err = fmt.Errorf("OMEMO setup failed: %s", msg)
		}
	}
	e.omemoSetupMu.Unlock()
	return err
}

// DisableOMEMO explicitly stops using OMEMO for the account. It best-effort
// removes this device from PEP, suppresses automatic re-enabling and leaves
// the encrypted identity in place so a later enable keeps the same device.
func (e *Engine) DisableOMEMO(ctx context.Context) error {
	store, ok := e.omemoInfra()
	if !ok {
		return ErrOMEMOUnavailable
	}
	e.omemoSetupMu.Lock()
	defer e.omemoSetupMu.Unlock()
	accountJID := e.cfg.Account.Bare()
	e.omemoMu.Lock()
	rec, err := store.LoadOMEMOAccount(ctx, accountJID)
	if err != nil {
		e.omemoMu.Unlock()
		return err
	}
	if rec == nil {
		rec = &omemo.StoredAccount{
			Account: accountJID.String(), Desired: omemo.DesiredDisabled, Status: omemo.StatusDisabled,
			Reason: omemo.ReasonUserDisabled, Notice: omemo.NoticeNone, UpdatedAt: time.Now().UTC(),
		}
		rev, createErr := store.CreateOMEMOAccount(ctx, *rec)
		e.omemoMu.Unlock()
		if createErr != nil {
			return createErr
		}
		rec.Revision = rev
		return nil
	}
	var acct *omemo.Account
	if rec.Sealed != "" {
		if opened, openErr := e.unsealOMEMOAccount(accountJID, rec.Sealed); openErr == nil {
			acct = opened
		}
	}
	e.omemoMu.Unlock()

	if acct != nil && e.connection() != nil {
		e.omemoUnpublish(ctx, acct)
		e.omemoUnpublishLegacy(ctx, acct)
	}

	e.omemoMu.Lock()
	rec, err = store.LoadOMEMOAccount(ctx, accountJID)
	if err != nil {
		e.omemoMu.Unlock()
		return err
	}
	if rec == nil {
		e.omemoMu.Unlock()
		return nil
	}
	rec.Desired = omemo.DesiredDisabled
	rec.Status = omemo.StatusDisabled
	rec.Reason = omemo.ReasonUserDisabled
	rec.Detail = ""
	rec.Notice = omemo.NoticeNone
	rec.UpdatedAt = time.Now().UTC()
	rev, saveErr := store.SaveOMEMOAccount(ctx, *rec, rec.Revision)
	e.omemoMu.Unlock()
	if saveErr != nil {
		return saveErr
	}
	rec.Revision = rev
	_ = store.SetOMEMONoticeState(ctx, accountJID, rec.Generation, omemo.NoticeNone)
	return nil
}

func (e *Engine) omemoUnpublish(ctx context.Context, acct *omemo.Account) {
	defer e.invalidateCachedOMEMODevices(e.cfg.Account.Bare())
	accountJID := e.cfg.Account.Bare()
	devices, err := e.omemoFetchDevices(ctx, accountJID)
	if err == nil {
		list := make([]xmppwire.OMEMODevice, 0, len(devices))
		for _, dev := range devices {
			if dev.ID != acct.DeviceID {
				list = append(list, dev)
			}
		}
		_ = e.omemoPublish(ctx, xmppwire.OMEMONodeDevices, "current", xmppwire.BuildOMEMODeviceList(list),
			[][2]string{{"pubsub#access_model", "open"}},
			[][2]string{{"pubsub#persist_items", "true"}, {"pubsub#max_items", "1"}, {"pubsub#access_model", "open"}},
			randomID("omemo-unpub-devices-"))
	}
	req := xmppwire.BuildPubSubRetract(accountJID.String(), xmppwire.OMEMONodeBundles, xmppwire.DeviceIDString(acct.DeviceID), randomID("omemo-unpub-bundle-"))
	if _, err := e.omemoRequest(ctx, req); err != nil {
		e.log.Debug().Err(err).Msg("Best-effort OMEMO bundle retraction did not complete")
	}
}

// OMEMODevices lists pinned peer devices and their trust states.
func (e *Engine) OMEMODevices(ctx context.Context) ([]OMEMODeviceStatus, error) {
	store, ok := e.omemoInfra()
	if !ok {
		return nil, ErrOMEMOUnavailable
	}
	e.omemoMu.Lock()
	defer e.omemoMu.Unlock()
	rec, err := store.LoadOMEMOAccount(ctx, e.cfg.Account)
	if err != nil || rec == nil || rec.Sealed == "" {
		return nil, err
	}
	acct, err := e.unsealOMEMOAccount(e.cfg.Account, rec.Sealed)
	if err != nil {
		return nil, err
	}
	out := make([]OMEMODeviceStatus, 0, len(acct.Peers))
	for _, peer := range acct.Peers {
		out = append(out, OMEMODeviceStatus{
			JID: peer.JID, DeviceID: peer.DeviceID, Protocol: peer.Protocol, Label: peer.Label,
			State: peer.State, Fingerprint: omemo.Fingerprint(peer.IdentityKey),
			FirstSeen: time.Unix(peer.FirstSeen, 0).UTC(), VerifiedAt: time.Unix(peer.VerifiedAt, 0).UTC(),
		})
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

func parseOMEMOTrustTarget(jid string, device uint32) (identity.JID, error) {
	parsed, err := identity.ParseJID(jid)
	if err != nil || parsed.Resource != "" || parsed.Local == "" {
		return identity.JID{}, errors.New("invalid bare JID")
	}
	if !omemo.ValidDeviceID(device) {
		return identity.JID{}, errors.New("invalid OMEMO device id")
	}
	return parsed.Bare(), nil
}

func validOMEMOTrustProtocol(protocol string, allowEmpty bool) bool {
	return (allowEmpty && protocol == "") || protocol == omemo.Protocol2 || protocol == omemo.ProtocolLegacy
}

func (e *Engine) saveOMEMOAccount(ctx context.Context, store OMEMOStore, rec *omemo.StoredAccount, acct *omemo.Account) error {
	sealed, err := e.sealOMEMOAccount(e.cfg.Account, acct)
	if err != nil {
		return err
	}
	rec.Sealed = sealed
	rec.UpdatedAt = time.Now().UTC()
	rev, err := store.SaveOMEMOAccount(ctx, *rec, rec.Revision)
	if err != nil {
		return err
	}
	rec.Revision = rev
	return nil
}

func (e *Engine) persistOMEMOTrust(ctx context.Context, store OMEMOStore, rec *omemo.StoredAccount, acct *omemo.Account, protocol, jid string, device uint32, state string) error {
	if err := acct.SetPeerState(protocol, jid, device, state, e.cfg.Now()); err != nil {
		return err
	}
	if state == omemo.TrustRejected {
		acct.RemoveRejectedSessions()
		if protocol == omemo.ProtocolLegacy {
			acct.LegacyDeleteSession(jid, device)
		}
	}
	return e.saveOMEMOAccount(ctx, store, rec, acct)
}

// trustOwnOMEMODevice marks another OMEMO endpoint of this same XMPP account
// as trusted when its identity is first seen. Contact devices still require an
// explicit user decision; explicit rejections are preserved and identity
// changes are rejected by RecordPeer before this helper is called.
func (e *Engine) trustOwnOMEMODevice(acct *omemo.Account, protocol string, jid identity.JID, device uint32, now time.Time) error {
	if acct == nil {
		return nil
	}
	jid = jid.Bare()
	if !jid.EqualBare(e.cfg.Account) {
		return nil
	}
	peer := acct.Peer(protocol, jid.String(), device)
	if peer == nil || (peer.State != omemo.TrustUnknown && peer.State != "") {
		return nil
	}
	return acct.SetPeerState(protocol, jid.String(), device, omemo.TrustTrusted, now)
}

// SetOMEMOTrust updates the trust decision for a pinned device. If only one
// protocol version has this device id it is selected automatically.
func (e *Engine) SetOMEMOTrust(ctx context.Context, jid string, device uint32, state string) error {
	return e.SetOMEMOTrustProtocol(ctx, jid, device, "", state)
}

// SetOMEMOTrustProtocol is SetOMEMOTrust with an explicit protocol selection
// (omemo.Protocol2 or omemo.ProtocolLegacy) for dual-stack devices that share
// a device id with independent identity keys.
func (e *Engine) SetOMEMOTrustProtocol(ctx context.Context, jid string, device uint32, protocol, state string) error {
	store, ok := e.omemoInfra()
	if !ok {
		return ErrOMEMOUnavailable
	}
	parsed, err := parseOMEMOTrustTarget(jid, device)
	if err != nil {
		return err
	}
	if !validOMEMOTrustProtocol(protocol, true) {
		return errors.New("unknown OMEMO protocol")
	}
	e.omemoMu.Lock()
	defer e.omemoMu.Unlock()
	rec, err := store.LoadOMEMOAccount(ctx, e.cfg.Account)
	if err != nil || rec == nil || rec.Sealed == "" {
		if err != nil {
			return err
		}
		return errors.New("OMEMO account state is not initialized")
	}
	acct, err := e.unsealOMEMOAccount(e.cfg.Account, rec.Sealed)
	if err != nil {
		return err
	}
	jidBare := parsed.String()
	if protocol == "" {
		has2 := acct.Peer(omemo.Protocol2, jidBare, device) != nil
		hasLegacy := acct.Peer(omemo.ProtocolLegacy, jidBare, device) != nil
		switch {
		case has2 && hasLegacy:
			return errors.New("device id exists in both OMEMO versions; specify omemo2 or omemo0")
		case has2:
			protocol = omemo.Protocol2
		case hasLegacy:
			protocol = omemo.ProtocolLegacy
		default:
			return errors.New("OMEMO peer device not found")
		}
	}
	if acct.Peer(protocol, jidBare, device) == nil {
		return errors.New("OMEMO peer device not found for the selected protocol")
	}
	return e.persistOMEMOTrust(ctx, store, rec, acct, protocol, jidBare, device, state)
}

// OMEMOTrustDecisionResult describes whether a decision from an older prompt
// could be applied to the device's current pinned identity.
type OMEMOTrustDecisionResult string

const (
	OMEMOTrustDecisionApplied        OMEMOTrustDecisionResult = "applied"
	OMEMOTrustDecisionAlreadyDecided OMEMOTrustDecisionResult = "already_decided"
	OMEMOTrustDecisionChanged        OMEMOTrustDecisionResult = "changed"
	OMEMOTrustDecisionMissing        OMEMOTrustDecisionResult = "missing"
	OMEMOTrustDecisionConflict       OMEMOTrustDecisionResult = "conflict"
)

// OMEMOTrustTarget identifies one pinned device and the fingerprint shown in
// a decision prompt. A batch is applied only when every target still matches.
type OMEMOTrustTarget struct {
	JID                 string
	DeviceID            uint32
	Protocol            string
	ExpectedFingerprint string
}

// ApplyOMEMOTrustDecision atomically compares the device's pinned fingerprint
// with the identity shown in a user prompt before applying approve/reject. A
// stale answer can therefore never trust a newly announced key, and a stale
// rejection can never revoke a device the user has since approved elsewhere.
func (e *Engine) ApplyOMEMOTrustDecision(ctx context.Context, jid string, device uint32, protocol, expectedFingerprint, state string) (OMEMOTrustDecisionResult, error) {
	return e.ApplyOMEMOTrustDecisions(ctx, []OMEMOTrustTarget{{
		JID: jid, DeviceID: device, Protocol: protocol, ExpectedFingerprint: expectedFingerprint,
	}}, state)
}

// ApplyOMEMOTrustDecisions applies one answer to every device listed in a
// prompt. It validates the complete fingerprint snapshot before changing any
// pinned state, so a changed, missing or conflicting device leaves the entire
// batch untouched. Devices that already have the requested state are accepted
// without downgrading verified identities, making answer retries harmless.
func (e *Engine) ApplyOMEMOTrustDecisions(ctx context.Context, targets []OMEMOTrustTarget, state string) (OMEMOTrustDecisionResult, error) {
	if state != omemo.TrustTrusted && state != omemo.TrustRejected {
		return "", errors.New("unsupported OMEMO trust decision")
	}
	if len(targets) == 0 {
		return "", errors.New("missing OMEMO trust decision targets")
	}
	store, ok := e.omemoInfra()
	if !ok {
		return "", ErrOMEMOUnavailable
	}
	type validatedTarget struct {
		jid         string
		device      uint32
		protocol    string
		fingerprint string
	}
	validated := make([]validatedTarget, len(targets))
	seen := make(map[string]struct{}, len(targets))
	for i, target := range targets {
		parsed, err := parseOMEMOTrustTarget(target.JID, target.DeviceID)
		if err != nil {
			return "", err
		}
		if !validOMEMOTrustProtocol(target.Protocol, false) {
			return "", errors.New("unknown OMEMO protocol")
		}
		if target.ExpectedFingerprint == "" {
			return "", errors.New("missing expected OMEMO fingerprint")
		}
		key := target.Protocol + "\x00" + parsed.String() + "\x00" + fmt.Sprint(target.DeviceID)
		if _, duplicate := seen[key]; duplicate {
			return "", errors.New("duplicate OMEMO trust decision target")
		}
		seen[key] = struct{}{}
		validated[i] = validatedTarget{
			jid: parsed.String(), device: target.DeviceID, protocol: target.Protocol,
			fingerprint: target.ExpectedFingerprint,
		}
	}
	e.omemoMu.Lock()
	defer e.omemoMu.Unlock()
	rec, err := store.LoadOMEMOAccount(ctx, e.cfg.Account)
	if err != nil {
		return "", err
	}
	if rec == nil || rec.Sealed == "" {
		return "", errors.New("OMEMO account state is not initialized")
	}
	acct, err := e.unsealOMEMOAccount(e.cfg.Account, rec.Sealed)
	if err != nil {
		return "", err
	}
	// Validate the whole batch before mutating the in-memory account.
	pending := make([]validatedTarget, 0, len(validated))
	for _, target := range validated {
		peer := acct.Peer(target.protocol, target.jid, target.device)
		if peer == nil {
			return OMEMOTrustDecisionMissing, nil
		}
		if omemo.Fingerprint(peer.IdentityKey) != target.fingerprint {
			return OMEMOTrustDecisionChanged, nil
		}
		if peer.State == state || (state == omemo.TrustTrusted && peer.State == omemo.TrustVerified) {
			continue
		}
		if state == omemo.TrustTrusted && peer.State == omemo.TrustRejected ||
			state == omemo.TrustRejected && (peer.State == omemo.TrustTrusted || peer.State == omemo.TrustVerified) {
			return OMEMOTrustDecisionConflict, nil
		}
		if peer.State != omemo.TrustUnknown && peer.State != "" {
			return OMEMOTrustDecisionConflict, nil
		}
		pending = append(pending, target)
	}
	if len(pending) == 0 {
		return OMEMOTrustDecisionAlreadyDecided, nil
	}
	now := e.cfg.Now()
	for _, target := range pending {
		if err := acct.SetPeerState(target.protocol, target.jid, target.device, state, now); err != nil {
			return "", err
		}
	}
	if state == omemo.TrustRejected {
		acct.RemoveRejectedSessions()
		for _, target := range pending {
			if target.protocol == omemo.ProtocolLegacy {
				acct.LegacyDeleteSession(target.jid, target.device)
			}
		}
	}
	if err := e.saveOMEMOAccount(ctx, store, rec, acct); err != nil {
		return "", err
	}
	return OMEMOTrustDecisionApplied, nil
}

// ResetOMEMODevice forgets the pinned identity and session for a device so a
// legitimately reinstalled device can be accepted again.
func (e *Engine) ResetOMEMODevice(ctx context.Context, jid string, device uint32) error {
	store, ok := e.omemoInfra()
	if !ok {
		return ErrOMEMOUnavailable
	}
	parsed, err := identity.ParseJID(jid)
	if err != nil || parsed.Resource != "" || parsed.Local == "" {
		return errors.New("invalid bare JID")
	}
	e.omemoMu.Lock()
	defer e.omemoMu.Unlock()
	rec, err := store.LoadOMEMOAccount(ctx, e.cfg.Account)
	if err != nil || rec == nil || rec.Sealed == "" {
		if err != nil {
			return err
		}
		return errors.New("OMEMO account state is not initialized")
	}
	acct, err := e.unsealOMEMOAccount(e.cfg.Account, rec.Sealed)
	if err != nil {
		return err
	}
	jidBare := parsed.Bare().String()
	if acct.Peer(omemo.Protocol2, jidBare, device) != nil {
		acct.RemovePeer(omemo.Protocol2, jidBare, device)
	}
	if acct.Peer(omemo.ProtocolLegacy, jidBare, device) != nil {
		acct.RemovePeer(omemo.ProtocolLegacy, jidBare, device)
		acct.LegacyDeleteSession(jidBare, device)
	}
	sealed, err := e.sealOMEMOAccount(e.cfg.Account, acct)
	if err != nil {
		return err
	}
	rec.Sealed = sealed
	rec.UpdatedAt = time.Now().UTC()
	rev, err := store.SaveOMEMOAccount(ctx, *rec, rec.Revision)
	if err != nil {
		return err
	}
	rec.Revision = rev
	return nil
}
