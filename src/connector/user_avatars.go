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
	"maunium.net/go/mautrix/bridgev2/database"
	bvmatrix "maunium.net/go/mautrix/bridgev2/matrix"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/engine"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/contacts"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/messaging"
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

// bridgeUserAvatar converts validated bytes into the bridgev2 avatar shape.
// An empty contentID means removal; non-empty content without retained bytes
// returns nil so callers can distinguish "not loaded" from "removed".
func bridgeUserAvatar(contentID string, data []byte) *bridgev2.Avatar {
	if contentID == "" {
		return &bridgev2.Avatar{Remove: true}
	}
	if len(data) == 0 {
		return nil
	}
	copied := append([]byte(nil), data...)
	return &bridgev2.Avatar{
		ID: networkid.AvatarID(contentID),
		Get: func(context.Context) ([]byte, error) {
			return append([]byte(nil), copied...), nil
		},
	}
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
	if len(update.data) > maxQueuedContactAvatarBytes {
		return
	}
	key := jid.Bare().String()
	c.contactAvatarMu.Lock()
	if c.contactAvatars == nil {
		c.contactAvatars = make(map[string]contactAvatarUpdate)
	}
	existing, replacing := c.contactAvatars[key]
	if replacing {
		c.contactAvatarBytes -= len(existing.data)
	}
	for (!replacing && len(c.contactAvatars) >= maxQueuedContactAvatarUpdates) ||
		c.contactAvatarBytes+len(update.data) > maxQueuedContactAvatarBytes {
		evicted := false
		for oldKey, oldUpdate := range c.contactAvatars {
			if oldKey == key {
				continue
			}
			delete(c.contactAvatars, oldKey)
			c.contactAvatarBytes -= len(oldUpdate.data)
			evicted = true
			break
		}
		if !evicted {
			break
		}
	}
	if c.contactAvatarBytes+len(update.data) <= maxQueuedContactAvatarBytes {
		c.contactAvatars[key] = update
		c.contactAvatarBytes += len(update.data)
	}
	if c.contactAvatarBytes < 0 {
		c.contactAvatarBytes = 0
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
		c.contactAvatarBytes -= len(update.data)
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
	var avatar *bridgev2.Avatar
	if update.remove {
		avatar = bridgeUserAvatar("", nil)
	} else {
		data := append([]byte(nil), update.data...)
		mime := update.mime
		if mime == "" {
			mime = http.DetectContentType(data)
		}
		if err := xmppwire.ValidateAvatarImage(data, mime); err != nil {
			c.br.Log.Warn().Err(err).Str("jid", update.jid.String()).Msg("Ignoring invalid XMPP user avatar")
			return
		}
		avatar = bridgeUserAvatar(avatarContentID(data), data)
	}
	ghostID := networkid.UserID(identity.UserID(update.jid))
	ghost, err := c.br.GetExistingGhostByID(ctx, ghostID)
	if err != nil {
		c.br.Log.Warn().Err(err).Str("jid", update.jid.String()).Msg("Failed to load ghost for XMPP avatar update")
		return
	}
	if ghost != nil {
		ghost.UpdateInfo(ctx, &bridgev2.UserInfo{Avatar: avatar})
	}
	// Even if the ghost row does not exist, an existing direct portal may still
	// need its room avatar updated from the engine cache/change.
	c.notifyDirectPortalAvatars(ctx, update.jid, avatar)
}

// notifyDirectPortalAvatars queues an explicit room avatar update for every
// existing direct portal of the changed XMPP JID. The avatar comes from the
// shared XMPP ghost, so all logins bridging this peer must update their rooms.
func (c *Connector) notifyDirectPortalAvatars(ctx context.Context, jid identity.JID, avatar *bridgev2.Avatar) {
	if c == nil || c.br == nil || jid.IsZero() || avatar == nil {
		return
	}
	chat := messaging.DirectChat(jid.Bare())
	for _, login := range c.br.GetAllCachedUserLogins() {
		if login == nil || login.User == nil {
			continue
		}
		client, ok := login.Client.(*XMPPClient)
		if !ok || client == nil || client.purging.Load() {
			continue
		}
		c.queueDirectPortalAvatarUpdate(ctx, client, chat, avatar, "contact_avatar_update")
	}
}

func (c *Connector) queueDirectPortalAvatarUpdate(
	ctx context.Context, client *XMPPClient, chat messaging.Chat, avatar *bridgev2.Avatar, action string,
) {
	if c == nil || c.br == nil || client == nil || client.UserLogin == nil || avatar == nil {
		return
	}
	key := portalKey(client.UserLogin.ID, chat)
	portal, err := c.br.DB.Portal.GetByKey(ctx, key)
	if err != nil || portal == nil || portal.MXID == "" ||
		(portal.RoomType != database.RoomTypeDM && portal.RoomType != "") {
		return
	}
	client.queueChatInfoChange(key, &bridgev2.ChatInfo{
		Avatar:       avatar,
		ExtraUpdates: c.directPortalExtraUpdates(true),
	}, action)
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
	AvatarURL        id.ContentURIString
	ContentID        string
	MIMEType         string
	Data             []byte
	Known            bool
	LastSynced       string
	LastSyncedKnown  bool
	DisplayName      string
	DisplayNameKnown bool
	Status           string
	StatusKnown      bool
}

type ownAvatarEvent struct {
	client   *XMPPClient
	data     []byte
	mimeType string
	remove   bool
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
	displayName := member.Displayname
	c.profileAvatarMu.Lock()
	state := c.matrixProfiles[mxid]
	if state != nil && state.Known && state.AvatarURL == avatarURL && state.LastSyncedKnown &&
		state.DisplayNameKnown && state.DisplayName == displayName {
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
		c.profileJobs = make(map[id.UserID]*ownAvatarEvent)
	}
	if _, queued := c.profileJobs[mxid]; !queued {
		c.profileJobs[mxid] = nil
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
		c.profileJobs = make(map[id.UserID]*ownAvatarEvent)
	}
	c.profileJobs[mxid] = evt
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
			mxid, event, ok := c.popProfileAvatarJob()
			if !ok {
				break
			}
			c.processProfileAvatarJob(ctx, mxid, event)
		}
	}
}

func (c *Connector) popProfileAvatarJob() (id.UserID, *ownAvatarEvent, bool) {
	c.profileAvatarMu.Lock()
	defer c.profileAvatarMu.Unlock()
	for mxid, event := range c.profileJobs {
		delete(c.profileJobs, mxid)
		return mxid, event, true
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
	avatar := bridgeUserAvatar(contentID, data)
	return avatar, avatar != nil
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

func (c *Connector) processProfileAvatarJob(ctx context.Context, mxid id.UserID, ownEvent *ownAvatarEvent) {
	if c == nil || c.br == nil {
		return
	}
	viewCtx := ctx
	if ownEvent != nil && ownEvent.client != nil {
		viewCtx = ownEvent.client.UserLogin.Log.WithContext(ctx)
	}
	state := c.snapshotProfileState(mxid)
	defer func() { c.saveProfileState(mxid, state) }()
	applyMatrix := func() { c.applyMatrixProfileAvatarToLogins(viewCtx, mxid, &state) }

	profileCtx, cancelProfile := context.WithTimeout(ctx, matrixAvatarUploadTimeout)
	presenceState, statusKnown := c.cachedMatrixPresenceKnown(mxid)
	if statusKnown {
		state.Status = presenceState.Status
		state.StatusKnown = true
		// Apply observed status text immediately; reading the profile/avatar
		// must not delay the independent presence-mode sync or description.
		c.applyMatrixProfileTextToLogins(viewCtx, mxid, &state)
	}
	profile, err := c.getMatrixUserProfile(profileCtx, mxid)
	cancelProfile()
	if err != nil {
		c.br.Log.Debug().Err(err).Stringer("user_id", mxid).Msg("Failed to read Matrix user profile for avatar sync")
		c.applyMatrixProfileTextToLogins(viewCtx, mxid, &state)
		if state.Known {
			applyMatrix()
		}
		return
	}
	displayName := profile.DisplayName
	state.DisplayName = contacts.NormalizeDisplayName(displayName)
	state.DisplayNameKnown = true
	c.applyMatrixProfileTextToLogins(viewCtx, mxid, &state)

	avatarURL := id.ContentURIString(profile.AvatarURL.String())
	switch {
	case avatarURL == "":
		state.AvatarURL = ""
		state.ContentID = ""
		state.MIMEType = ""
		state.Data = nil
		state.Known = true
	case !state.Known || state.AvatarURL != avatarURL || len(state.Data) == 0:
		downloadCtx, cancelDownload := context.WithTimeout(ctx, matrixAvatarUploadTimeout)
		data, downloadErr := c.br.Bot.DownloadMedia(downloadCtx, avatarURL, nil)
		cancelDownload()
		if downloadErr != nil {
			c.br.Log.Warn().Err(downloadErr).Stringer("user_id", mxid).Msg("Failed to download Matrix profile avatar")
			if state.Known {
				applyMatrix()
			}
			return
		}
		mimeType := http.DetectContentType(data)
		if validateErr := xmppwire.ValidateAvatarImage(data, mimeType); validateErr != nil {
			c.br.Log.Warn().Err(validateErr).Stringer("user_id", mxid).Msg("Ignoring invalid Matrix profile avatar")
			if state.Known {
				applyMatrix()
			}
			return
		}
		state.AvatarURL = avatarURL
		state.ContentID = avatarContentID(data)
		state.MIMEType = mimeType
		state.Data = append([]byte(nil), data...)
		state.Known = true
	}

	if ownEvent == nil {
		state.LastSynced = state.ContentID
		state.LastSyncedKnown = true
		applyMatrix()
		return
	}
	eventID := ""
	if !ownEvent.remove {
		if err := xmppwire.ValidateAvatarImage(ownEvent.data, ownEvent.mimeType); err != nil {
			applyMatrix()
			return
		}
		eventID = avatarContentID(ownEvent.data)
	}
	if state.Known && eventID == state.ContentID {
		state.LastSynced = state.ContentID
		state.LastSyncedKnown = true
		applyMatrix()
		return
	}
	if !state.LastSyncedKnown || state.ContentID != state.LastSynced {
		// Matrix changed since the last sync (or this is the initial
		// reconciliation), so the Matrix profile wins.
		state.LastSynced = state.ContentID
		state.LastSyncedKnown = true
		applyMatrix()
		return
	}
	dp := c.doublePuppetIntent(viewCtx, mxid)
	if dp == nil {
		// Without double puppeting the real Matrix profile cannot be modified;
		// keep Matrix authoritative and restore the XMPP side.
		applyMatrix()
		return
	}
	if ownEvent.remove {
		if err := dp.SetAvatarURL(viewCtx, ""); err != nil {
			c.br.Log.Warn().Err(err).Stringer("user_id", mxid).Msg("Failed to remove Matrix avatar from XMPP change")
			applyMatrix()
			return
		}
		state.AvatarURL = ""
		state.ContentID = ""
		state.MIMEType = ""
		state.Data = nil
		state.Known = true
	} else {
		data := append([]byte(nil), ownEvent.data...)
		mimeType := http.DetectContentType(data)
		uploadCtx, cancel := context.WithTimeout(viewCtx, matrixAvatarUploadTimeout)
		mxc, _, uploadErr := dp.UploadMedia(uploadCtx, "", data, "avatar"+avatarFileExtension(mimeType), mimeType)
		cancel()
		if uploadErr != nil {
			c.br.Log.Warn().Err(uploadErr).Stringer("user_id", mxid).Msg("Failed to upload XMPP avatar to Matrix")
			applyMatrix()
			return
		}
		if _, parseErr := id.ParseContentURI(string(mxc)); parseErr != nil || mxc == "" {
			c.br.Log.Warn().Err(parseErr).Stringer("user_id", mxid).Msg("Matrix upload returned an invalid avatar MXC URI")
			applyMatrix()
			return
		}
		if err := dp.SetAvatarURL(viewCtx, mxc); err != nil {
			c.br.Log.Warn().Err(err).Stringer("user_id", mxid).Msg("Failed to set Matrix avatar from XMPP change")
			applyMatrix()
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
	applyMatrix()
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

func (c *Connector) applyMatrixProfileTextToLogins(ctx context.Context, mxid id.UserID, state *matrixProfileState) {
	if c == nil || c.br == nil || state == nil {
		return
	}
	var nickname, status *string
	if state.DisplayNameKnown {
		value := state.DisplayName
		nickname = &value
	}
	if state.StatusKnown {
		value := state.Status
		status = &value
	}
	if nickname == nil && status == nil {
		return
	}
	for _, login := range c.br.GetAllCachedUserLogins() {
		if login == nil || login.User == nil || login.User.MXID != mxid {
			continue
		}
		client, ok := login.Client.(*XMPPClient)
		if !ok || client == nil || client.purging.Load() {
			continue
		}
		eng := client.getEngine()
		if eng == nil {
			continue
		}
		if err := eng.SetOwnProfile(ctx, nickname, status); err != nil {
			login.Log.Debug().Err(err).Msg("Failed to queue XMPP profile update")
		}
	}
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
		if !ok || client == nil || client.purging.Load() {
			continue
		}
		eng := client.getEngine()
		if eng == nil {
			continue
		}
		if remove {
			if err := eng.ClearOwnAvatar(ctx); err != nil {
				login.Log.Debug().Err(err).Msg("Failed to queue XMPP avatar removal")
			}
		} else if err := eng.SetOwnAvatar(ctx, state.Data, state.MIMEType); err != nil {
			login.Log.Warn().Err(err).Msg("Failed to queue XMPP avatar update")
		}
		if !doublePuppet {
			c.queueContactAvatar(client, client.Account.Bare(), state.Data, state.MIMEType, remove)
		}
		var ownAvatar *bridgev2.Avatar
		if remove {
			ownAvatar = bridgeUserAvatar("", nil)
		} else {
			ownAvatar = bridgeUserAvatar(state.ContentID, state.Data)
		}
		c.queueDirectPortalAvatarUpdate(ctx, client, messaging.DirectChat(client.Account), ownAvatar, "own_avatar_update")
	}
}

// UpdateProfile implements the bridgev2 profile updating API used by the
// generic set-profile command and provisioning API. Matrix profile sync
// remains the automatic source; this is an explicit per-login override.
func (c *XMPPClient) UpdateProfile(ctx context.Context, params *bridgev2.ProfileUpdateParams) error {
	if c == nil || c.Main == nil || c.Main.br == nil {
		return bridgev2.ErrNotLoggedIn
	}
	eng := c.getEngine()
	if eng == nil {
		return bridgev2.ErrNotLoggedIn
	}
	if params == nil || (params.Avatar == nil && params.Name == nil) {
		return bridgev2.RespError(mautrix.MInvalidParam.WithMessage("A name or avatar is required"))
	}
	if params.Name != nil {
		if err := eng.SetOwnProfile(ctx, params.Name, nil); err != nil {
			return bridgev2.WrapErrorInStatus(err)
		}
		if params.Avatar == nil {
			return nil
		}
	}
	if params.Avatar == nil {
		return nil
	}
	if *params.Avatar == "" {
		if err := eng.ClearOwnAvatar(ctx); err != nil {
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
	if err := eng.SetOwnAvatar(ctx, data, mimeType); err != nil {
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
