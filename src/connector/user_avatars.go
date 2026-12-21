package connector

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net/http"
	"strings"
	"time"

	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/bridgev2"
	bvmatrix "maunium.net/go/mautrix/bridgev2/matrix"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/engine"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/xmpp/wire"
)

var (
	_ engine.UserAvatarSink              = (*XMPPClient)(nil)
	_ bridgev2.ProfileUpdatingNetworkAPI = (*XMPPClient)(nil)
)

const (
	maxQueuedContactAvatarUpdates = 512
	maxQueuedContactAvatarBytes   = 32 << 20
	maxProfileDataBytes           = 64 << 20
	matrixAvatarUploadTimeout     = 30 * time.Second
)

// HandleUserAvatar implements engine.UserAvatarSink. Callbacks may originate
// from engine workers, so all Matrix-side work is queued and coalesced.
func (c *XMPPClient) HandleUserAvatar(_ context.Context, jid identity.JID, data []byte, mimeType string, remove bool) error {
	if c == nil || c.Main == nil || jid.IsZero() {
		return nil
	}
	jid = jid.Bare()
	if c.Account.Bare().EqualBare(jid) {
		c.Main.queueOwnAvatarEvent(c, data, mimeType, remove)
		return nil
	}
	c.Main.queueContactAvatar(c, jid, data, mimeType, remove)
	return nil
}

type contactAvatarUpdate struct {
	client *XMPPClient
	jid    identity.JID
	data   []byte
	mime   string
	remove bool
}

func (c *Connector) queueContactAvatar(client *XMPPClient, jid identity.JID, data []byte, mimeType string, remove bool) {
	if c == nil || jid.IsZero() {
		return
	}
	update := contactAvatarUpdate{
		client: client, jid: jid.Bare(), mime: mimeType, remove: remove,
	}
	if !remove && len(data) > 0 {
		update.data = append([]byte(nil), data...)
	}
	key := jid.Bare().String()
	c.contactAvatarMu.Lock()
	if c.contactAvatars == nil {
		c.contactAvatars = make(map[string]contactAvatarUpdate)
	}
	// Bound both entry count and retained bytes; evict older queued avatars
	// before dropping the newest update.
	totalBytes := 0
	for _, queued := range c.contactAvatars {
		totalBytes += len(queued.data)
	}
	_, replacing := c.contactAvatars[key]
	if existing, ok := c.contactAvatars[key]; ok {
		totalBytes -= len(existing.data)
	}
	for (!replacing && len(c.contactAvatars) >= maxQueuedContactAvatarUpdates) || totalBytes+len(update.data) > maxQueuedContactAvatarBytes {
		evicted := false
		for oldKey, oldUpdate := range c.contactAvatars {
			if oldKey == key {
				continue
			}
			delete(c.contactAvatars, oldKey)
			totalBytes -= len(oldUpdate.data)
			evicted = true
			break
		}
		if !evicted {
			break
		}
	}
	if totalBytes+len(update.data) <= maxQueuedContactAvatarBytes {
		c.contactAvatars[key] = update
	}
	c.contactAvatarMu.Unlock()
	signalWake(c.contactAvatarWake)
}

func (c *Connector) contactAvatarLoop(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-c.contactAvatarWake:
		}
		for ctx.Err() == nil {
			update, ok := c.popContactAvatarUpdate()
			if !ok {
				break
			}
			c.processContactAvatarUpdate(ctx, update)
		}
	}
}

func (c *Connector) popContactAvatarUpdate() (contactAvatarUpdate, bool) {
	c.contactAvatarMu.Lock()
	defer c.contactAvatarMu.Unlock()
	for key, update := range c.contactAvatars {
		delete(c.contactAvatars, key)
		return update, true
	}
	return contactAvatarUpdate{}, false
}

func (c *Connector) processContactAvatarUpdate(ctx context.Context, update contactAvatarUpdate) {
	if c == nil || c.br == nil || update.jid.IsZero() {
		return
	}
	if update.client != nil && update.client.purging.Load() {
		return
	}
	ghostID := networkid.UserID(identity.UserID(update.jid))
	ghost, err := c.br.GetExistingGhostByID(ctx, ghostID)
	if err != nil {
		c.br.Log.Warn().Err(err).Str("jid", update.jid.String()).Msg("Failed to load ghost for XMPP avatar update")
		return
	}
	if ghost == nil {
		// No Matrix ghost exists yet; GetUserInfo will use the engine cache when
		// the ghost is eventually created.
		return
	}
	avatar := &bridgev2.Avatar{Remove: update.remove}
	if !update.remove {
		data := append([]byte(nil), update.data...)
		mime := update.mime
		if mime == "" {
			mime = http.DetectContentType(data)
		}
		if err := xmppwire.ValidateAvatarImage(data, mime); err != nil {
			c.br.Log.Warn().Err(err).Str("jid", update.jid.String()).Msg("Ignoring invalid XMPP user avatar")
			return
		}
		avatar.ID = networkid.AvatarID(avatarContentID(data))
		avatar.Get = func(context.Context) ([]byte, error) {
			return append([]byte(nil), data...), nil
		}
	}
	ghost.UpdateInfo(ctx, &bridgev2.UserInfo{Avatar: avatar})
}

func avatarContentID(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func avatarFileExtension(mimeType string) string {
	switch strings.ToLower(strings.TrimSpace(mimeType)) {
	case "image/jpeg":
		return ".jpg"
	case "image/gif":
		return ".gif"
	case "image/webp":
		return ".webp"
	default:
		return ".png"
	}
}

// Matrix profile state is shared by all XMPP logins owned by one Matrix user.
// Matrix is authoritative: profile snapshots are pushed to every login and a
// live XMPP-side avatar change is only accepted when Matrix has not changed
// since the last synchronized state and double puppeting can update the real
// Matrix profile.
type matrixProfileState struct {
	AvatarURL       id.ContentURIString
	ContentID       string
	MIMEType        string
	Data            []byte
	Known           bool
	LastSynced      string
	LastSyncedKnown bool
}

type ownAvatarEvent struct {
	client   *XMPPClient
	data     []byte
	mimeType string
	remove   bool
}

type profileAvatarJob struct {
	ownEvent *ownAvatarEvent
}

func (c *Connector) registerMatrixProfileObserver() {
	if c == nil || c.br == nil {
		return
	}
	mc, ok := c.br.Matrix.(*bvmatrix.Connector)
	if !ok || mc.EventProcessor == nil {
		return
	}
	mc.EventProcessor.On(event.StateMember, c.handleMatrixProfileMember)
}

func (c *Connector) handleMatrixProfileMember(ctx context.Context, evt *event.Event) {
	if c == nil || c.br == nil || evt == nil || evt.Type != event.StateMember || evt.StateKey == nil || *evt.StateKey == "" {
		return
	}
	if evt.Sender.String() != *evt.StateKey {
		return
	}
	member := evt.Content.AsMember()
	if member == nil || member.Membership != event.MembershipJoin {
		return
	}
	mxid := id.UserID(*evt.StateKey)
	user, err := c.br.GetExistingUserByMXID(ctx, mxid)
	if err != nil || user == nil || !userHasXMPPLogin(user) {
		return
	}
	avatarURL := member.AvatarURL
	c.profileAvatarMu.Lock()
	state := c.matrixProfiles[mxid]
	if state != nil && state.Known && state.AvatarURL == avatarURL && state.LastSyncedKnown {
		c.profileAvatarMu.Unlock()
		return
	}
	c.profileAvatarMu.Unlock()
	c.queueMatrixProfileSync(mxid)
}

func userHasXMPPLogin(user *bridgev2.User) bool {
	if user == nil {
		return false
	}
	for _, login := range user.GetUserLogins() {
		if login == nil {
			continue
		}
		if _, ok := login.Client.(*XMPPClient); ok {
			return true
		}
	}
	return false
}

func (c *Connector) queueMatrixProfileSync(mxid id.UserID) {
	if c == nil || mxid == "" {
		return
	}
	c.profileAvatarMu.Lock()
	if c.profileJobs == nil {
		c.profileJobs = make(map[id.UserID]*profileAvatarJob)
	}
	job := c.profileJobs[mxid]
	if job == nil {
		job = &profileAvatarJob{}
		c.profileJobs[mxid] = job
	}
	c.profileAvatarMu.Unlock()
	signalWake(c.profileAvatarWake)
}

func (c *Connector) queueOwnAvatarEvent(client *XMPPClient, data []byte, mimeType string, remove bool) {
	if c == nil || client == nil || client.UserLogin == nil || client.UserLogin.User == nil {
		return
	}
	evt := &ownAvatarEvent{client: client, mimeType: mimeType, remove: remove}
	if !remove && len(data) > 0 {
		evt.data = append([]byte(nil), data...)
	}
	mxid := client.UserLogin.User.MXID
	c.profileAvatarMu.Lock()
	if c.profileJobs == nil {
		c.profileJobs = make(map[id.UserID]*profileAvatarJob)
	}
	job := c.profileJobs[mxid]
	if job == nil {
		job = &profileAvatarJob{}
		c.profileJobs[mxid] = job
	}
	job.ownEvent = evt
	c.profileAvatarMu.Unlock()
	signalWake(c.profileAvatarWake)
}

func (c *Connector) profileAvatarLoop(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-c.profileAvatarWake:
		}
		for ctx.Err() == nil {
			mxid, job, ok := c.popProfileAvatarJob()
			if !ok {
				break
			}
			c.processProfileAvatarJob(ctx, mxid, job)
		}
	}
}

func (c *Connector) popProfileAvatarJob() (id.UserID, *profileAvatarJob, bool) {
	c.profileAvatarMu.Lock()
	defer c.profileAvatarMu.Unlock()
	for mxid, job := range c.profileJobs {
		delete(c.profileJobs, mxid)
		return mxid, job, true
	}
	return "", nil, false
}

func (c *Connector) snapshotProfileState(mxid id.UserID) matrixProfileState {
	c.profileAvatarMu.Lock()
	defer c.profileAvatarMu.Unlock()
	if state := c.matrixProfiles[mxid]; state != nil {
		copied := *state
		if len(state.Data) > 0 {
			copied.Data = append([]byte(nil), state.Data...)
		}
		return copied
	}
	return matrixProfileState{}
}

func (c *Connector) cachedMatrixProfileAvatar(mxid id.UserID) (*bridgev2.Avatar, bool) {
	if c == nil || mxid == "" {
		return nil, false
	}
	c.profileAvatarMu.Lock()
	state := c.matrixProfiles[mxid]
	if state == nil || !state.Known {
		c.profileAvatarMu.Unlock()
		return nil, false
	}
	contentID := state.ContentID
	data := append([]byte(nil), state.Data...)
	c.profileAvatarMu.Unlock()
	if contentID == "" {
		return &bridgev2.Avatar{Remove: true}, true
	}
	if len(data) == 0 {
		return nil, false
	}
	return &bridgev2.Avatar{
		ID: networkid.AvatarID(contentID),
		Get: func(context.Context) ([]byte, error) {
			return append([]byte(nil), data...), nil
		},
	}, true
}

func (c *Connector) saveProfileState(mxid id.UserID, state matrixProfileState) {
	c.profileAvatarMu.Lock()
	defer c.profileAvatarMu.Unlock()
	if c.matrixProfiles == nil {
		c.matrixProfiles = make(map[id.UserID]*matrixProfileState)
	}
	copied := state
	if len(state.Data) > 0 {
		copied.Data = append([]byte(nil), state.Data...)
	} else {
		copied.Data = nil
	}
	c.matrixProfiles[mxid] = &copied
	totalBytes := 0
	for _, stored := range c.matrixProfiles {
		totalBytes += len(stored.Data)
	}
	for totalBytes > maxProfileDataBytes {
		evicted := false
		for otherID, stored := range c.matrixProfiles {
			if otherID == mxid || len(stored.Data) == 0 {
				continue
			}
			totalBytes -= len(stored.Data)
			stored.Data = nil
			evicted = true
			break
		}
		if !evicted {
			break
		}
	}
}

type matrixProfileReader interface {
	GetProfileFor(ctx context.Context, userID id.UserID) (*mautrix.RespUserProfile, error)
}

func (c *Connector) getMatrixUserProfile(ctx context.Context, mxid id.UserID) (*mautrix.RespUserProfile, error) {
	if c == nil || c.br == nil || c.br.Bot == nil {
		return nil, errors.New("Matrix bot is not available")
	}
	bot := unwrapManagementRoomBot(c.br.Bot)
	if reader, ok := bot.(matrixProfileReader); ok {
		return reader.GetProfileFor(ctx, mxid)
	}
	if intent, ok := bot.(*bvmatrix.ASIntent); ok {
		return intent.Matrix().GetProfile(ctx, mxid)
	}
	return nil, errors.New("Matrix connector does not support reading profiles")
}

func (c *Connector) processProfileAvatarJob(ctx context.Context, mxid id.UserID, job *profileAvatarJob) {
	if c == nil || c.br == nil || job == nil {
		return
	}
	state := c.snapshotProfileState(mxid)
	defer func() { c.saveProfileState(mxid, state) }()
	profileCtx, cancelProfile := context.WithTimeout(ctx, matrixAvatarUploadTimeout)
	profile, err := c.getMatrixUserProfile(profileCtx, mxid)
	cancelProfile()
	if err != nil {
		c.br.Log.Debug().Err(err).Stringer("user_id", mxid).Msg("Failed to read Matrix user profile for avatar sync")
		if state.Known {
			c.applyMatrixProfileAvatarToLogins(ctx, mxid, &state)
		}
		return
	}
	avatarURL := id.ContentURIString(profile.AvatarURL.String())
	if avatarURL == "" {
		state.AvatarURL = ""
		state.ContentID = ""
		state.MIMEType = ""
		state.Data = nil
		state.Known = true
	} else if !state.Known || state.AvatarURL != avatarURL || len(state.Data) == 0 {
		downloadCtx, cancelDownload := context.WithTimeout(ctx, matrixAvatarUploadTimeout)
		data, err := c.br.Bot.DownloadMedia(downloadCtx, avatarURL, nil)
		cancelDownload()
		if err != nil {
			c.br.Log.Warn().Err(err).Stringer("user_id", mxid).Msg("Failed to download Matrix profile avatar")
			if state.Known {
				c.applyMatrixProfileAvatarToLogins(ctx, mxid, &state)
			}
			return
		}
		mimeType := http.DetectContentType(data)
		if err := xmppwire.ValidateAvatarImage(data, mimeType); err != nil {
			c.br.Log.Warn().Err(err).Stringer("user_id", mxid).Msg("Ignoring invalid Matrix profile avatar")
			if state.Known {
				c.applyMatrixProfileAvatarToLogins(ctx, mxid, &state)
			}
			return
		}
		state.AvatarURL = avatarURL
		state.ContentID = avatarContentID(data)
		state.MIMEType = mimeType
		state.Data = append([]byte(nil), data...)
		state.Known = true
	}

	viewCtx := ctx
	if job.ownEvent != nil && job.ownEvent.client != nil {
		viewCtx = job.ownEvent.client.UserLogin.Log.WithContext(ctx)
	}

	if job.ownEvent != nil {
		evt := job.ownEvent
		eventID := ""
		if !evt.remove {
			if err := xmppwire.ValidateAvatarImage(evt.data, evt.mimeType); err != nil {
				c.applyMatrixProfileAvatarToLogins(viewCtx, mxid, &state)
				return
			}
			eventID = avatarContentID(evt.data)
		}
		if state.Known && eventID == state.ContentID {
			state.LastSynced = state.ContentID
			state.LastSyncedKnown = true
			c.applyMatrixProfileAvatarToLogins(viewCtx, mxid, &state)
			return
		}
		matrixChanged := !state.LastSyncedKnown || state.ContentID != state.LastSynced
		if matrixChanged {
			// Matrix changed since the last sync (or this is the initial
			// reconciliation), so the Matrix profile wins.
			state.LastSynced = state.ContentID
			state.LastSyncedKnown = true
			c.applyMatrixProfileAvatarToLogins(viewCtx, mxid, &state)
			return
		}
		dp := c.doublePuppetIntent(viewCtx, mxid)
		if dp == nil {
			// Without double puppeting the Matrix user's own profile cannot be
			// modified; keep Matrix authoritative and restore the XMPP side.
			c.applyMatrixProfileAvatarToLogins(viewCtx, mxid, &state)
			return
		}
		if evt.remove {
			if err := dp.SetAvatarURL(viewCtx, ""); err != nil {
				c.br.Log.Warn().Err(err).Stringer("user_id", mxid).Msg("Failed to remove Matrix avatar from XMPP change")
				c.applyMatrixProfileAvatarToLogins(viewCtx, mxid, &state)
				return
			}
			state.AvatarURL = ""
			state.ContentID = ""
			state.MIMEType = ""
			state.Data = nil
			state.Known = true
		} else {
			data := append([]byte(nil), evt.data...)
			mimeType := evt.mimeType
			if mimeType == "" {
				mimeType = http.DetectContentType(data)
			}
			mimeType = http.DetectContentType(data)
			uploadCtx, cancel := context.WithTimeout(viewCtx, matrixAvatarUploadTimeout)
			mxc, _, uploadErr := dp.UploadMedia(uploadCtx, "", data, "avatar"+avatarFileExtension(mimeType), mimeType)
			cancel()
			if uploadErr != nil {
				c.br.Log.Warn().Err(uploadErr).Stringer("user_id", mxid).Msg("Failed to upload XMPP avatar to Matrix")
				c.applyMatrixProfileAvatarToLogins(viewCtx, mxid, &state)
				return
			}
			if _, parseErr := id.ParseContentURI(string(mxc)); parseErr != nil || mxc == "" {
				c.br.Log.Warn().Err(parseErr).Stringer("user_id", mxid).Msg("Matrix upload returned an invalid avatar MXC URI")
				c.applyMatrixProfileAvatarToLogins(viewCtx, mxid, &state)
				return
			}
			if err := dp.SetAvatarURL(viewCtx, mxc); err != nil {
				c.br.Log.Warn().Err(err).Stringer("user_id", mxid).Msg("Failed to set Matrix avatar from XMPP change")
				c.applyMatrixProfileAvatarToLogins(viewCtx, mxid, &state)
				return
			}
			state.AvatarURL = mxc
			state.ContentID = avatarContentID(data)
			state.MIMEType = mimeType
			state.Data = data
			state.Known = true
		}
		state.LastSynced = state.ContentID
		state.LastSyncedKnown = true
		c.applyMatrixProfileAvatarToLogins(viewCtx, mxid, &state)
		return
	}

	state.LastSynced = state.ContentID
	state.LastSyncedKnown = true
	c.applyMatrixProfileAvatarToLogins(viewCtx, mxid, &state)
}

func (c *Connector) doublePuppetIntent(ctx context.Context, mxid id.UserID) bridgev2.MatrixAPI {
	if c == nil || c.br == nil || mxid == "" {
		return nil
	}
	user, err := c.br.GetExistingUserByMXID(ctx, mxid)
	if err != nil || user == nil {
		return nil
	}
	api := user.DoublePuppet(ctx)
	if api == nil || !api.IsDoublePuppet() {
		return nil
	}
	return api
}

func (c *Connector) applyMatrixProfileAvatarToLogins(ctx context.Context, mxid id.UserID, state *matrixProfileState) {
	if c == nil || c.br == nil || state == nil {
		return
	}
	// Without double puppeting, messages sent from the owner's XMPP account
	// are mirrored through that account's own ghost, so its Matrix avatar is
	// the fallback representation of the owner's profile avatar.
	doublePuppet := c.doublePuppetIntent(ctx, mxid) != nil
	remove := state.ContentID == "" || len(state.Data) == 0
	for _, login := range c.br.GetAllCachedUserLogins() {
		if login == nil || login.User == nil || login.User.MXID != mxid {
			continue
		}
		client, ok := login.Client.(*XMPPClient)
		if !ok || client == nil || client.Engine == nil || client.purging.Load() {
			continue
		}
		if remove {
			if err := client.Engine.ClearOwnAvatar(ctx); err != nil {
				login.Log.Debug().Err(err).Msg("Failed to queue XMPP avatar removal")
			}
		} else if err := client.Engine.SetOwnAvatar(ctx, state.Data, state.MIMEType); err != nil {
			login.Log.Warn().Err(err).Msg("Failed to queue XMPP avatar update")
		}
		if !doublePuppet {
			c.queueContactAvatar(client, client.Account.Bare(), state.Data, state.MIMEType, remove)
		}
	}
}

// UpdateProfile implements the bridgev2 profile updating API used by the
// generic set-profile command and provisioning API. Matrix profile sync
// remains the automatic source; this is an explicit per-login override.
func (c *XMPPClient) UpdateProfile(ctx context.Context, params *bridgev2.ProfileUpdateParams) error {
	if c == nil || c.Engine == nil || c.Main == nil || c.Main.br == nil {
		return bridgev2.ErrNotLoggedIn
	}
	if params == nil || (params.Avatar == nil && params.Name == nil) {
		return bridgev2.RespError(mautrix.MInvalidParam.WithMessage("A name or avatar is required"))
	}
	if params.Name != nil {
		return bridgev2.RespError(mautrix.MUnrecognized.WithMessage("XMPP profile name updates are not supported; Matrix profile names stay authoritative"))
	}
	if params.Avatar == nil {
		return nil
	}
	if *params.Avatar == "" {
		if err := c.Engine.ClearOwnAvatar(ctx); err != nil {
			return bridgev2.WrapErrorInStatus(err)
		}
		return nil
	}
	data, err := c.Main.br.Bot.DownloadMedia(ctx, *params.Avatar, nil)
	if err != nil {
		return bridgev2.WrapErrorInStatus(err).WithMessage("failed to download Matrix avatar")
	}
	mimeType := http.DetectContentType(data)
	if err := xmppwire.ValidateAvatarImage(data, mimeType); err != nil {
		return bridgev2.RespError(mautrix.MBadJSON.WithMessage("avatar must be a PNG, JPEG, GIF or WebP image up to 1 MiB"))
	}
	if err := c.Engine.SetOwnAvatar(ctx, data, mimeType); err != nil {
		return bridgev2.WrapErrorInStatus(err)
	}
	return nil
}

// signalWake is a non-blocking wake helper shared by connector workers.
func signalWake(ch chan struct{}) {
	if ch == nil {
		return
	}
	select {
	case ch <- struct{}{}:
	default:
	}
}
