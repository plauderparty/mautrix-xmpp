package engine

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/media"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/xmpp/wire"
)

const (
	maxCachedUserAvatars    = 2048
	maxCachedAvatarBytes    = 64 << 20
	maxQueuedAvatarFetches  = 1024
	avatarRequestTimeout    = 20 * time.Second
	ownAvatarRequestTimeout = 30 * time.Second
	avatarRetryBase         = 2 * time.Second
	avatarRetryMax          = 2 * time.Minute
)

// UserAvatar is a verified user avatar image cached by the engine. An entry
// with an empty ContentID represents a known removed/absent avatar.
type UserAvatar struct {
	ContentID string
	MIMEType  string
	Data      []byte
}

type cachedUserAvatar struct {
	contentID string
	sha1      string
	mimeType  string
	data      []byte
}

func (c cachedUserAvatar) public() UserAvatar {
	if c.contentID == "" {
		return UserAvatar{}
	}
	return UserAvatar{
		ContentID: c.contentID,
		MIMEType:  c.mimeType,
		Data:      append([]byte(nil), c.data...),
	}
}

type avatarFetchSource uint8

const (
	avatarSourceInitial avatarFetchSource = iota
	avatarSourcePresence
	avatarSourcePEP
)

type avatarFetchRequest struct {
	jid         identity.JID
	hintPresent bool
	hintHash    string
	source      avatarFetchSource
}

type ownAvatarPayload struct {
	remove    bool
	data      []byte
	mimeType  string
	contentID string
	sha1      string
}

type avatarFetchResult struct {
	data     []byte
	mimeType string
	present  bool
}

func sha256Hex(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

// UserAvatar returns the closest cached avatar for jid. The boolean reports
// whether the JID has been observed; a known absent avatar is returned with an
// empty ContentID.
func (e *Engine) UserAvatar(jid identity.JID) (UserAvatar, bool) {
	if e == nil || jid.IsZero() {
		return UserAvatar{}, false
	}
	key := jid.Bare().String()
	e.avatarMu.Lock()
	cached, ok := e.avatarCache[key]
	e.avatarMu.Unlock()
	if !ok {
		return UserAvatar{}, false
	}
	return cached.public(), true
}

// RefreshUserAvatar queues a bounded background refresh of a user's avatar.
// The engine receive loop never performs this network I/O inline.
func (e *Engine) RefreshUserAvatar(jid identity.JID) {
	if e == nil || jid.IsZero() || jid.Local == "" {
		return
	}
	if jid.Bare().EqualBare(e.cfg.Account) {
		e.requestOwnAvatarRefresh()
		return
	}
	e.queueContactAvatarFetch(jid.Bare(), "", false, avatarSourceInitial)
}

// SetOwnAvatar records the Matrix account owner's avatar as the desired XMPP
// account avatar. Validation is synchronous; network publication is queued
// so reconnects and concurrent profile changes coalesce to the latest state.
func (e *Engine) SetOwnAvatar(_ context.Context, data []byte, mimeType string) error {
	if e == nil {
		return errors.New("engine is unavailable")
	}
	if err := xmppwire.ValidateAvatarImage(data, mimeType); err != nil {
		return err
	}
	detected := http.DetectContentType(data)
	payload := &ownAvatarPayload{
		data:      append([]byte(nil), data...),
		mimeType:  detected,
		contentID: sha256Hex(data),
		sha1:      xmppwire.SHA1Hex(data),
	}
	e.ownAvatarMu.Lock()
	e.ownAvatarDesired = payload
	e.ownAvatarDesiredGen++
	e.ownAvatarMu.Unlock()
	signalChannel(e.ownAvatarWake)
	return nil
}

// ClearOwnAvatar records that the XMPP account should have no avatar, matching
// a removed Matrix profile avatar.
func (e *Engine) ClearOwnAvatar(_ context.Context) error {
	if e == nil {
		return errors.New("engine is unavailable")
	}
	e.ownAvatarMu.Lock()
	e.ownAvatarDesired = &ownAvatarPayload{remove: true}
	e.ownAvatarDesiredGen++
	e.ownAvatarMu.Unlock()
	signalChannel(e.ownAvatarWake)
	return nil
}

// RefreshOwnAvatar asks the engine to fetch the current XMPP account avatar.
// It is used for external changes detected through presence or PEP hints.
func (e *Engine) RefreshOwnAvatar() {
	if e == nil {
		return
	}
	e.requestOwnAvatarRefresh()
}

func (e *Engine) requestOwnAvatarRefresh() {
	if e == nil {
		return
	}
	e.ownAvatarMu.Lock()
	e.ownAvatarRefreshGen++
	e.ownAvatarMu.Unlock()
	signalChannel(e.ownAvatarWake)
}

func (e *Engine) ownAvatarExpectedHash() (string, bool) {
	if e == nil {
		return "", false
	}
	e.ownPresenceMu.Lock()
	if e.ownAvatarPresenceKnown {
		hash := e.ownAvatarPresenceHash
		e.ownPresenceMu.Unlock()
		return hash, true
	}
	e.ownPresenceMu.Unlock()
	e.ownAvatarMu.Lock()
	desired := e.ownAvatarDesired
	e.ownAvatarMu.Unlock()
	if desired != nil {
		if desired.remove {
			return "", true
		}
		return desired.sha1, true
	}
	e.avatarMu.Lock()
	cached, ok := e.avatarCache[e.cfg.Account.Bare().String()]
	e.avatarMu.Unlock()
	if ok {
		return cached.sha1, true
	}
	return "", false
}

func (e *Engine) forgetCachedUserAvatar(jid identity.JID) {
	if e == nil || jid.IsZero() {
		return
	}
	key := jid.Bare().String()
	e.avatarMu.Lock()
	if cached, ok := e.avatarCache[key]; ok {
		e.avatarCacheBytes -= len(cached.data)
		if e.avatarCacheBytes < 0 {
			e.avatarCacheBytes = 0
		}
		delete(e.avatarCache, key)
	}
	delete(e.avatarSeen, key)
	delete(e.avatarQueue, key)
	e.avatarMu.Unlock()
}

func (e *Engine) storeUserAvatar(jid identity.JID, data []byte, mimeType string) (entry cachedUserAvatar, had, changed bool) {
	key := jid.Bare().String()
	if len(data) > 0 {
		entry = cachedUserAvatar{
			contentID: sha256Hex(data),
			sha1:      xmppwire.SHA1Hex(data),
			mimeType:  mimeType,
			data:      append([]byte(nil), data...),
		}
	}
	e.avatarMu.Lock()
	previous, ok := e.avatarCache[key]
	had = ok
	changed = !ok || previous.contentID != entry.contentID || previous.mimeType != entry.mimeType
	e.avatarCache[key] = entry
	e.avatarCacheBytes += len(entry.data) - len(previous.data)
	for len(e.avatarCache) > maxCachedUserAvatars || e.avatarCacheBytes > maxCachedAvatarBytes {
		evicted := false
		for existing, cached := range e.avatarCache {
			if existing == key {
				continue
			}
			delete(e.avatarCache, existing)
			e.avatarCacheBytes -= len(cached.data)
			evicted = true
			break
		}
		if !evicted {
			break
		}
	}
	if e.avatarCacheBytes < 0 {
		e.avatarCacheBytes = 0
	}
	e.avatarMu.Unlock()
	return entry, had, changed
}

func (e *Engine) notifyUserAvatar(ctx context.Context, jid identity.JID, data []byte, mimeType string, remove bool) {
	if e == nil || e.sink == nil || jid.IsZero() {
		return
	}
	sink, ok := e.sink.(UserAvatarSink)
	if !ok {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	var copied []byte
	if !remove {
		copied = append([]byte(nil), data...)
	}
	if err := sink.HandleUserAvatar(ctx, jid.Bare(), copied, mimeType, remove); err != nil {
		e.log.Debug().Err(err).Str("jid", jid.String()).Msg("Failed to forward user avatar update")
	}
}

func (e *Engine) queueContactAvatarFetch(jid identity.JID, hintHash string, hintPresent bool, source avatarFetchSource) {
	if e == nil || jid.IsZero() {
		return
	}
	jid = jid.Bare()
	if jid.IsZero() || jid.Local == "" || jid.EqualBare(e.cfg.Account) {
		return
	}
	hintHash = normalizeAvatarSHA1(hintHash)
	if !hintPresent {
		hintHash = ""
	}
	if hintPresent {
		e.avatarMu.Lock()
		if cached, ok := e.avatarCache[jid.String()]; ok {
			if hintHash == "" && cached.contentID == "" {
				e.avatarMu.Unlock()
				return
			}
			if hintHash != "" && cached.sha1 == hintHash {
				e.avatarMu.Unlock()
				return
			}
		}
		e.avatarMu.Unlock()
	}
	key := jid.String()
	e.avatarMu.Lock()
	if existing, ok := e.avatarQueue[key]; ok {
		if hintPresent {
			existing.hintPresent = true
			if hintHash != "" {
				existing.hintHash = hintHash
			}
		}
		if source == avatarSourcePEP {
			existing.source = avatarSourcePEP
		}
		e.avatarQueue[key] = existing
	} else {
		if len(e.avatarQueue) >= maxQueuedAvatarFetches {
			e.avatarMu.Unlock()
			return
		}
		e.avatarQueue[key] = avatarFetchRequest{
			jid: jid, hintPresent: hintPresent, hintHash: hintHash, source: source,
		}
	}
	e.avatarMu.Unlock()
	signalChannel(e.avatarWake)
}

func normalizeAvatarSHA1(raw string) string {
	value := strings.ToLower(strings.TrimSpace(raw))
	if len(value) != 40 {
		return ""
	}
	if _, err := hex.DecodeString(value); err != nil {
		return ""
	}
	return value
}

func (e *Engine) popAvatarRequest() (avatarFetchRequest, bool) {
	e.avatarMu.Lock()
	defer e.avatarMu.Unlock()
	for key, req := range e.avatarQueue {
		delete(e.avatarQueue, key)
		return req, true
	}
	return avatarFetchRequest{}, false
}

func (e *Engine) resetAvatarSession() {
	if e == nil {
		return
	}
	e.avatarMu.Lock()
	clear(e.avatarSeen)
	e.avatarMu.Unlock()
}

func (e *Engine) avatarLoop(ctx context.Context, conn Connection) {
	for {
		if ctx.Err() != nil {
			return
		}
		if req, ok := e.popAvatarRequest(); ok {
			if e.connection() != conn {
				return
			}
			e.processContactAvatarRequest(ctx, req)
			continue
		}
		select {
		case <-ctx.Done():
			return
		case <-e.avatarWake:
		}
	}
}

func (e *Engine) contactAvatarAllowed(ctx context.Context, jid identity.JID) bool {
	store := e.contactStore()
	if store == nil {
		return false
	}
	blocked, err := e.IsBlocked(ctx, jid)
	if err != nil || blocked {
		return false
	}
	rec, err := store.GetContact(ctx, e.cfg.Account, jid.Bare())
	if err != nil || rec == nil {
		return false
	}
	return rec.Accepted || rec.SubscribedTo
}

func (e *Engine) processContactAvatarRequest(ctx context.Context, req avatarFetchRequest) {
	if !e.contactAvatarAllowed(ctx, req.jid) {
		return
	}
	runCtx, cancel := context.WithTimeout(ctx, avatarRequestTimeout)
	defer cancel()
	result, err := e.fetchAvatarWithSources(runCtx, req.jid, req.source, req.hintPresent, req.hintHash)
	if err != nil {
		e.avatarMu.Lock()
		delete(e.avatarSeen, req.jid.Bare().String())
		e.avatarMu.Unlock()
		e.log.Debug().Err(err).Str("jid", req.jid.String()).Msg("Failed to fetch XMPP user avatar")
		return
	}
	remove := !result.present
	entry, _, changed := e.storeUserAvatar(req.jid, result.data, result.mimeType)
	if !changed {
		return
	}
	e.notifyUserAvatar(ctx, req.jid, entry.data, entry.mimeType, remove)
}

func (e *Engine) fetchAvatarWithSources(ctx context.Context, jid identity.JID, source avatarFetchSource, hintPresent bool, hintHash string) (avatarFetchResult, error) {
	preferPEP := source == avatarSourcePEP || source == avatarSourceInitial
	// Presence vCard hashes usually identify a vCard photo; try vCard first to
	// avoid an extra PEP round trip. Initial/explicit refresh prefers PEP.
	if source == avatarSourcePresence && hintPresent && hintHash != "" {
		preferPEP = false
	}
	preferredHash := ""
	if hintPresent {
		preferredHash = normalizeAvatarSHA1(hintHash)
	}
	fetchPEP := func(ctx context.Context, jid identity.JID) (avatarFetchResult, error) {
		return e.fetchPEPAvatar(ctx, jid, preferredHash)
	}
	first := e.fetchVCardAvatar
	second := fetchPEP
	if preferPEP {
		first, second = fetchPEP, e.fetchVCardAvatar
	}
	firstResult, firstErr := first(ctx, jid)
	if firstErr == nil && firstResult.present {
		return firstResult, nil
	}
	secondResult, secondErr := second(ctx, jid)
	if secondErr == nil && secondResult.present {
		return secondResult, nil
	}
	// Only report removal when every attempted source succeeded with no image.
	// A failed source keeps the previous cached avatar instead of clearing it.
	if firstErr != nil {
		return avatarFetchResult{}, firstErr
	}
	if secondErr != nil {
		return avatarFetchResult{}, secondErr
	}
	return avatarFetchResult{}, nil
}

func (e *Engine) fetchVCardAvatar(ctx context.Context, jid identity.JID) (avatarFetchResult, error) {
	resp, err := e.RequestIQFrom(ctx, xmppwire.BuildVCardGet(jid.Bare().String(), randomID("avatar-vcard-")), jid.Bare().String())
	if err != nil {
		if isIQCondition(err, "item-not-found") {
			return avatarFetchResult{}, nil
		}
		return avatarFetchResult{}, err
	}
	data, mimeType, present, err := xmppwire.DecodeVCardPhotoMaybe(resp)
	if err != nil {
		return avatarFetchResult{}, err
	}
	if !present {
		return avatarFetchResult{}, nil
	}
	return avatarFetchResult{data: data, mimeType: mimeType, present: true}, nil
}

func (e *Engine) fetchPEPAvatar(ctx context.Context, jid identity.JID, preferredHash string) (avatarFetchResult, error) {
	metaResp, err := e.RequestIQFrom(ctx,
		xmppwire.BuildPubSubFetch(jid.Bare().String(), xmppwire.NSUserAvatarMetadata, nil, randomID("avatar-pep-meta-")),
		jid.Bare().String())
	if err != nil {
		if isPEPUnavailableError(err) {
			return avatarFetchResult{}, nil
		}
		return avatarFetchResult{}, err
	}
	meta, err := xmppwire.DecodePubSubAvatarMetadata(metaResp)
	if err != nil {
		return avatarFetchResult{}, err
	}
	infos := sortedAvatarInfos(meta)
	if preferredHash != "" {
		for i := range infos {
			if infos[i].ID == preferredHash {
				if i > 0 {
					preferred := infos[i]
					copy(infos[1:i+1], infos[0:i])
					infos[0] = preferred
				}
				break
			}
		}
	}
	if len(infos) == 0 {
		return avatarFetchResult{}, nil
	}
	var lastErr error
	for _, info := range infos {
		dataResp, fetchErr := e.RequestIQFrom(ctx,
			xmppwire.BuildPubSubFetch(jid.Bare().String(), xmppwire.NSUserAvatarData, []string{info.ID}, randomID("avatar-pep-data-")),
			jid.Bare().String())
		if fetchErr == nil {
			data, detected, decodeErr := xmppwire.DecodePubSubAvatarData(dataResp, info.ID)
			if decodeErr == nil {
				if err := xmppwire.ValidateAvatarImage(data, info.MIMEType); err != nil {
					lastErr = err
				} else {
					return avatarFetchResult{data: data, mimeType: detected, present: true}, nil
				}
			} else {
				lastErr = decodeErr
			}
		} else {
			lastErr = fetchErr
		}
		if info.URL != "" {
			// Some publishers only host data at the metadata URL. Fetch it
			// through the SSRF-safe media fetcher and verify the XEP-0084 ID.
			data, detected, urlErr := e.fetchAvatarURL(ctx, info.URL, info.ID)
			if urlErr == nil {
				if err := xmppwire.ValidateAvatarImage(data, info.MIMEType); err != nil {
					lastErr = err
				} else {
					return avatarFetchResult{data: data, mimeType: detected, present: true}, nil
				}
			} else {
				lastErr = urlErr
			}
		}
	}
	if lastErr == nil {
		lastErr = errors.New("no usable XEP-0084 avatar data")
	}
	return avatarFetchResult{}, lastErr
}

func sortedAvatarInfos(meta *xmppwire.AvatarMetadata) []xmppwire.AvatarInfo {
	if meta == nil || len(meta.Infos) == 0 {
		return nil
	}
	rank := func(mime string) int {
		switch mime {
		case "image/png":
			return 0
		case "image/jpeg":
			return 1
		case "image/gif":
			return 2
		case "image/webp":
			return 3
		default:
			return 99
		}
	}
	infos := append([]xmppwire.AvatarInfo(nil), meta.Infos...)
	for i := 1; i < len(infos); i++ {
		for j := i; j > 0 && rank(infos[j].MIMEType) < rank(infos[j-1].MIMEType); j-- {
			infos[j], infos[j-1] = infos[j-1], infos[j]
		}
	}
	return infos
}

func (e *Engine) fetchAvatarURL(ctx context.Context, rawURL, wantID string) ([]byte, string, error) {
	fetcher := media.NewFetcher(media.FetchPolicy{
		AllowHTTP:    e.cfg.AllowHTTP,
		AllowPrivate: e.cfg.AllowPrivateHTTP,
		MaxBytes:     int64(xmppwire.MaxAvatarBytes),
		Timeout:      avatarRequestTimeout,
	})
	fetched, err := fetcher.Fetch(ctx, rawURL)
	if err != nil {
		return nil, "", err
	}
	if len(fetched.Data) == 0 || len(fetched.Data) > xmppwire.MaxAvatarBytes {
		return nil, "", errors.New("XEP-0084 avatar URL returned invalid data size")
	}
	if !xmppwire.ValidSHA1AvatarHash(fetched.Data, wantID) {
		return nil, "", errors.New("XEP-0084 avatar URL data does not match metadata id")
	}
	if err := xmppwire.ValidateAvatarImage(fetched.Data, ""); err != nil {
		return nil, "", err
	}
	return fetched.Data, http.DetectContentType(fetched.Data), nil
}

func isIQCondition(err error, conditions ...string) bool {
	var iqErr *IQError
	if !errors.As(err, &iqErr) {
		return false
	}
	for _, condition := range conditions {
		if strings.EqualFold(iqErr.Condition, condition) {
			return true
		}
	}
	return false
}

func isPEPUnavailableError(err error) bool {
	if err == nil {
		return false
	}
	return isIQCondition(err, "item-not-found", "feature-not-found", "service-unavailable", "not-allowed", "forbidden", "not-acceptable")
}

func (e *Engine) observeContactAvatarPresence(_ context.Context, jid identity.JID, update xmppwire.VCardUpdate) {
	if e == nil || e.contactStore() == nil || jid.IsZero() {
		return
	}
	jid = jid.Bare()
	key := jid.String()
	hintPresent := update.Supported && update.HasPhoto
	hintHash := normalizeAvatarSHA1(update.PhotoHash)
	if hintPresent {
		e.avatarMu.Lock()
		if cached, ok := e.avatarCache[key]; ok {
			if hintHash == "" && cached.contentID == "" {
				e.avatarMu.Unlock()
				return
			}
			if hintHash != "" && cached.sha1 == hintHash {
				e.avatarMu.Unlock()
				return
			}
		}
		e.avatarSeen[key] = struct{}{}
		e.avatarMu.Unlock()
		e.queueContactAvatarFetch(jid, hintHash, true, avatarSourcePresence)
		return
	}
	e.avatarMu.Lock()
	if _, seen := e.avatarSeen[key]; seen {
		e.avatarMu.Unlock()
		return
	}
	e.avatarSeen[key] = struct{}{}
	e.avatarMu.Unlock()
	e.queueContactAvatarFetch(jid, "", false, avatarSourceInitial)
}

func (e *Engine) handleAvatarPEPEvent(_ context.Context, evt *xmppwire.AvatarPEPEvent) {
	if e == nil || evt == nil || evt.From.IsZero() {
		return
	}
	jid := evt.From.Bare()
	hintPresent := false
	hintHash := ""
	if evt.Node == xmppwire.NSUserAvatarMetadata {
		hintPresent = true
		if evt.Metadata != nil {
			if info, ok := xmppwire.SelectAvatarInfo(evt.Metadata); ok {
				hintHash = info.ID
			}
		}
	}
	if jid.EqualBare(e.cfg.Account) {
		expected, known := e.ownAvatarExpectedHash()
		if hintPresent && known && hintHash == expected {
			return
		}
		e.requestOwnAvatarRefresh()
		return
	}
	if e.contactStore() == nil {
		return
	}
	if hintPresent && hintHash != "" {
		e.avatarMu.Lock()
		cached, ok := e.avatarCache[jid.String()]
		e.avatarMu.Unlock()
		if ok && cached.sha1 == hintHash {
			return
		}
	}
	e.queueContactAvatarFetch(jid, hintHash, hintPresent, avatarSourcePEP)
}

func (e *Engine) ownAvatarLoop(ctx context.Context, conn Connection) {
	var seenDesired, seenRefresh uint64
	first := true
	var backoff time.Duration
	for {
		if ctx.Err() != nil {
			return
		}
		e.ownAvatarMu.Lock()
		desired := e.ownAvatarDesired
		desiredGen := e.ownAvatarDesiredGen
		refreshGen := e.ownAvatarRefreshGen
		e.ownAvatarMu.Unlock()

		applyDesired := desired != nil && (first || desiredGen != seenDesired)
		fetchCurrent := false
		if refreshGen != seenRefresh {
			if applyDesired {
				// Matrix wins: a concurrent desired update consumes older refresh
				// hints instead of reporting the soon-to-be-overwritten avatar.
				seenRefresh = refreshGen
			} else {
				fetchCurrent = true
			}
		}
		if applyDesired {
			if err := e.applyOwnAvatar(ctx, conn, desired); err != nil {
				e.log.Warn().Err(err).Msg("Failed to apply XMPP account avatar")
				backoff = nextAvatarRetry(backoff)
				if !waitOwnAvatar(ctx, e.ownAvatarWake, backoff) {
					return
				}
				continue
			}
			seenDesired = desiredGen
			if refreshGen != seenRefresh {
				seenRefresh = refreshGen
			}
			first = false
			backoff = 0
			continue
		}
		if fetchCurrent {
			if err := e.refreshOwnAvatarState(ctx, conn, desired); err != nil {
				e.log.Debug().Err(err).Msg("Failed to refresh XMPP account avatar")
				backoff = nextAvatarRetry(backoff)
				if !waitOwnAvatar(ctx, e.ownAvatarWake, backoff) {
					return
				}
				continue
			}
			seenRefresh = refreshGen
			first = false
			backoff = 0
			continue
		}
		first = false
		backoff = 0
		select {
		case <-ctx.Done():
			return
		case <-e.ownAvatarWake:
		}
	}
}

func nextAvatarRetry(current time.Duration) time.Duration {
	if current <= 0 {
		return avatarRetryBase
	}
	next := current * 2
	if next > avatarRetryMax {
		return avatarRetryMax
	}
	return next
}

func waitOwnAvatar(ctx context.Context, wake <-chan struct{}, delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	case <-wake:
		return true
	}
}

func (e *Engine) requestOwnVCard(ctx context.Context, own identity.JID) (*xmppwire.Element, error) {
	resp, err := e.RequestIQFrom(ctx,
		xmppwire.BuildVCardGet(own.String(), randomID("avatar-own-vcard-get-")),
		own.String())
	if err != nil {
		if isIQCondition(err, "item-not-found") {
			return nil, nil
		}
		return nil, err
	}
	return resp, nil
}

func (e *Engine) applyOwnAvatar(ctx context.Context, _ Connection, desired *ownAvatarPayload) error {
	if desired == nil {
		return nil
	}
	runCtx, cancel := context.WithTimeout(ctx, ownAvatarRequestTimeout)
	defer cancel()
	own := e.cfg.Account.Bare()
	if desired.remove {
		existing, err := e.requestOwnVCard(runCtx, own)
		if err != nil {
			return fmt.Errorf("fetch own vCard before clearing avatar: %w", err)
		}
		if existing != nil {
			if vcard := existing.Child(xmppwire.NSVCard, "vCard"); vcard != nil && vcard.Child(xmppwire.NSVCard, "PHOTO") != nil {
				if _, err := e.RequestIQFrom(runCtx,
					xmppwire.BuildVCardPhotoClearPreserving(own.String(), randomID("avatar-own-vcard-clear-"), existing),
					own.String()); err != nil {
					return fmt.Errorf("clear own vCard avatar: %w", err)
				}
			}
		}
		matches, err := e.ownPEPMatches(runCtx, own, desired)
		if err != nil {
			return err
		}
		if !matches {
			if err := e.publishOwnPEPRemove(runCtx, own); err != nil {
				if !isPEPUnsupportedError(err) {
					return fmt.Errorf("clear own PEP avatar: %w", err)
				}
				e.log.Debug().Err(err).Msg("XMPP server does not support clearing PEP avatars")
			}
		}
		e.storeUserAvatar(own, nil, "")
		e.setOwnAvatarPresence(true, "")
		return nil
	}

	existing, err := e.requestOwnVCard(runCtx, own)
	if err != nil {
		return fmt.Errorf("fetch own vCard before setting avatar: %w", err)
	}
	needVCard := true
	if existing != nil {
		if data, mimeType, present, decodeErr := xmppwire.DecodeVCardPhotoMaybe(existing); decodeErr == nil && present &&
			bytes.Equal(data, desired.data) && mimeType == desired.mimeType {
			needVCard = false
		}
	}
	if needVCard {
		if _, err := e.RequestIQFrom(runCtx,
			xmppwire.BuildVCardPhotoSetPreserving(own.String(), randomID("avatar-own-vcard-set-"), existing, desired.data, desired.mimeType),
			own.String()); err != nil {
			return fmt.Errorf("set own vCard avatar: %w", err)
		}
	}
	matches, err := e.ownPEPMatches(runCtx, own, desired)
	if err != nil {
		return err
	}
	if !matches {
		if err := e.publishOwnPEPAvatar(runCtx, own, desired); err != nil {
			if !isPEPUnsupportedError(err) {
				return fmt.Errorf("publish own PEP avatar: %w", err)
			}
			e.log.Debug().Err(err).Msg("XMPP server does not support PEP avatars")
		}
	}
	e.storeUserAvatar(own, desired.data, desired.mimeType)
	e.setOwnAvatarPresence(true, desired.sha1)
	return nil
}

func (e *Engine) ownPEPMatches(ctx context.Context, own identity.JID, desired *ownAvatarPayload) (bool, error) {
	metaResp, err := e.RequestIQFrom(ctx,
		xmppwire.BuildPubSubFetch(own.String(), xmppwire.NSUserAvatarMetadata, nil, randomID("avatar-own-pep-meta-")),
		own.String())
	if err != nil {
		if isIQCondition(err, "item-not-found") {
			// The metadata node does not exist yet. For removal there is
			// nothing to clear; for a set we still need to publish it.
			return desired.remove, nil
		}
		if isPEPUnavailableError(err) {
			return true, nil
		}
		return false, err
	}
	meta, err := xmppwire.DecodePubSubAvatarMetadata(metaResp)
	if err != nil {
		return false, err
	}
	if desired.remove {
		return len(meta.Infos) == 0, nil
	}
	info, ok := xmppwire.SelectAvatarInfo(meta)
	if !ok || info.ID != desired.sha1 || info.MIMEType != desired.mimeType {
		return false, nil
	}
	dataResp, err := e.RequestIQFrom(ctx,
		xmppwire.BuildPubSubFetch(own.String(), xmppwire.NSUserAvatarData, []string{info.ID}, randomID("avatar-own-pep-data-")),
		own.String())
	if err != nil {
		return false, nil
	}
	data, detected, err := xmppwire.DecodePubSubAvatarData(dataResp, info.ID)
	if err != nil || detected != desired.mimeType || !bytes.Equal(data, desired.data) {
		return false, nil
	}
	return true, nil
}

func (e *Engine) publishOwnPEPAvatar(ctx context.Context, own identity.JID, desired *ownAvatarPayload) error {
	if err := e.publishOwnPEPItem(ctx, own, xmppwire.NSUserAvatarData, desired.sha1, xmppwire.BuildAvatarData(desired.data)); err != nil {
		return err
	}
	return e.publishOwnPEPItem(ctx, own, xmppwire.NSUserAvatarMetadata, desired.sha1, xmppwire.BuildAvatarMetadata(desired.data, desired.mimeType))
}

func (e *Engine) publishOwnPEPRemove(ctx context.Context, own identity.JID) error {
	return e.publishOwnPEPItem(ctx, own, xmppwire.NSUserAvatarMetadata, "", xmppwire.BuildEmptyAvatarMetadata())
}

func (e *Engine) publishOwnPEPItem(ctx context.Context, own identity.JID, node, itemID string, payload *xmppwire.Element) error {
	to := own.String()
	opts := [][2]string{{"pubsub#access_model", "open"}}
	config := [][2]string{{"pubsub#persist_items", "true"}, {"pubsub#max_items", "1"}, {"pubsub#access_model", "open"}}
	publish := func() error {
		_, err := e.RequestIQFrom(ctx,
			xmppwire.BuildPubSubPublish(to, node, itemID, payload, opts, randomID("avatar-own-pep-pub-")),
			to)
		return err
	}
	err := publish()
	if err == nil {
		return nil
	}
	if !isIQCondition(err, "precondition-not-met", "conflict", "not-acceptable") {
		return err
	}
	if _, cfgErr := e.RequestIQFrom(ctx,
		xmppwire.BuildPubSubConfigure(to, node, config, randomID("avatar-own-pep-cfg-")),
		to); cfgErr != nil {
		return fmt.Errorf("configure PEP node %s: %w", node, cfgErr)
	}
	return publish()
}

func isPEPUnsupportedError(err error) bool {
	if err == nil {
		return false
	}
	var iqErr *IQError
	if !errors.As(err, &iqErr) {
		return false
	}
	switch strings.ToLower(iqErr.Condition) {
	case "feature-not-found", "service-unavailable", "not-allowed", "forbidden", "item-not-found":
		return true
	}
	return false
}

func (e *Engine) fetchOwnAvatar(ctx context.Context) (avatarFetchResult, error) {
	return e.fetchAvatarWithSources(ctx, e.cfg.Account.Bare(), avatarSourceInitial, false, "")
}

func (e *Engine) refreshOwnAvatarState(ctx context.Context, _ Connection, desired *ownAvatarPayload) error {
	runCtx, cancel := context.WithTimeout(ctx, avatarRequestTimeout)
	defer cancel()
	own := e.cfg.Account.Bare()
	result, err := e.fetchOwnAvatar(runCtx)
	if err != nil {
		return err
	}
	remove := !result.present
	entry, _, changed := e.storeUserAvatar(own, result.data, result.mimeType)
	hash := ""
	if !remove {
		hash = xmppwire.SHA1Hex(result.data)
	}
	e.setOwnAvatarPresence(true, hash)
	matchesDesired := false
	if desired != nil {
		if desired.remove {
			matchesDesired = remove
		} else {
			matchesDesired = !remove && bytes.Equal(result.data, desired.data) && result.mimeType == desired.mimeType
		}
	}
	if matchesDesired || !changed {
		return nil
	}
	e.notifyUserAvatar(ctx, own, entry.data, entry.mimeType, remove)
	return nil
}
