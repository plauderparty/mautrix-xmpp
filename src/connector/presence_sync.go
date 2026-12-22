package connector

import (
	"context"
	"errors"
	"sort"
	"sync"
	"time"

	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/bridgev2"
	bvmatrix "maunium.net/go/mautrix/bridgev2/matrix"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/presence"
)

const (
	userPresenceModePreference        = "presence_mode"
	defaultMatrixPresencePollInterval = 15 * time.Second
	presenceMatrixRequestTimeout      = 15 * time.Second
	rosterPresenceRetryBase           = time.Second
	rosterPresenceRetryMax            = 30 * time.Second
)

// rosterPresenceTarget is the Matrix-side presence derived from one or more
// XMPP accounts for the same direct-chat ghost.
type rosterPresenceTarget struct {
	Presence event.Presence
	Status   string
}

type rosterPresenceSource struct {
	Summary presence.Summary
	Seen    uint64
}

type rosterPresenceRetry struct {
	Failures int
	Next     time.Time
}

func rosterPresenceRetryDelay(failures int) time.Duration {
	delay := rosterPresenceRetryBase
	for i := 1; i < failures && delay < rosterPresenceRetryMax; i++ {
		delay *= 2
	}
	if delay > rosterPresenceRetryMax {
		return rosterPresenceRetryMax
	}
	return delay
}

// presenceMatrixReader/Writer are narrow seams implemented by the fake Matrix
// harness and, in production, by the concrete bridgev2 ASIntent wrapper.
type presenceMatrixReader interface {
	GetPresenceFor(ctx context.Context, userID id.UserID) (*mautrix.RespPresence, error)
}

type presenceMatrixWriter interface {
	SetPresenceFor(ctx context.Context, userID id.UserID, req mautrix.ReqPresence) error
}

type presenceModeCache struct {
	mu     sync.RWMutex
	values map[id.UserID]presence.Mode
}

func normalizePresenceMode(mode presence.Mode) presence.Mode {
	if mode == presence.ModeOnline || mode == presence.ModeAway {
		return mode
	}
	return presence.ModeAuto
}

func (c *Connector) presenceBaseOptions() presence.Options {
	if c == nil {
		return presence.Options{}
	}
	return presence.Options{
		Show:     c.Config.PresenceShow,
		Status:   c.Config.PresenceStatus,
		Priority: c.Config.PresencePriority,
	}
}

// presenceModeForMXID resolves the per-user automatic/manual presence mode.
// Database failures fall back to automatic without breaking message delivery.
func (c *Connector) presenceModeForMXID(ctx context.Context, mxid id.UserID) presence.Mode {
	if c == nil || mxid == "" {
		return presence.ModeAuto
	}
	c.presenceModes.mu.RLock()
	cached, ok := c.presenceModes.values[mxid]
	c.presenceModes.mu.RUnlock()
	if ok {
		return normalizePresenceMode(cached)
	}
	if c.Store == nil {
		return presence.ModeAuto
	}
	if ctx == nil {
		ctx = context.Background()
	}
	queryCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	value, found, err := c.Store.GetUserPreference(queryCtx, string(mxid), userPresenceModePreference)
	if err != nil {
		if c.br != nil {
			c.br.Log.Warn().Err(err).Stringer("user_id", mxid).Msg("Failed to load user presence mode")
		}
		return presence.ModeAuto
	}
	mode := presence.ModeAuto
	if found {
		if parsed, valid := presence.ParseMode(value); valid {
			mode = parsed
		}
	}
	c.presenceModes.mu.Lock()
	if c.presenceModes.values == nil {
		c.presenceModes.values = make(map[id.UserID]presence.Mode)
	}
	if current, exists := c.presenceModes.values[mxid]; exists {
		c.presenceModes.mu.Unlock()
		return normalizePresenceMode(current)
	}
	c.presenceModes.values[mxid] = mode
	c.presenceModes.mu.Unlock()
	return mode
}

func (c *Connector) setPresenceModeCache(mxid id.UserID, mode presence.Mode) {
	if c == nil || mxid == "" {
		return
	}
	c.presenceModes.mu.Lock()
	if c.presenceModes.values == nil {
		c.presenceModes.values = make(map[id.UserID]presence.Mode)
	}
	c.presenceModes.values[mxid] = normalizePresenceMode(mode)
	c.presenceModes.mu.Unlock()
}

func (c *Connector) presenceModeForUser(ctx context.Context, user *bridgev2.User) presence.Mode {
	if user == nil {
		return presence.ModeAuto
	}
	return c.presenceModeForMXID(ctx, user.MXID)
}

func (c *Connector) applyPresenceToClient(ctx context.Context, client *XMPPClient) {
	eng := client.getEngine()
	if eng == nil {
		return
	}
	mode := presence.ModeAuto
	state := presence.MatrixState{}
	if client.UserLogin != nil && client.UserLogin.User != nil {
		mode = c.presenceModeForUser(ctx, client.UserLogin.User)
		state = c.cachedMatrixPresence(client.UserLogin.User.MXID)
	}
	eng.SetOwnPresence(presence.OwnPresence(mode, state, c.presenceBaseOptions()))
}

func (c *Connector) applyMatrixPresenceToUser(ctx context.Context, user *bridgev2.User) {
	if c == nil || user == nil {
		return
	}
	mode := c.presenceModeForUser(ctx, user)
	state := c.cachedMatrixPresence(user.MXID)
	base := c.presenceBaseOptions()
	for _, client := range omemoClients(user) {
		if eng := client.getEngine(); eng != nil {
			eng.SetOwnPresence(presence.OwnPresence(mode, state, base))
		}
	}
}

func (c *Connector) cachedMatrixPresence(mxid id.UserID) presence.MatrixState {
	state, _ := c.cachedMatrixPresenceKnown(mxid)
	return state
}

func (c *Connector) cachedMatrixPresenceKnown(mxid id.UserID) (presence.MatrixState, bool) {
	if c == nil || mxid == "" {
		return presence.MatrixState{}, false
	}
	c.matrixPresenceMu.Lock()
	defer c.matrixPresenceMu.Unlock()
	state, ok := c.matrixPresence[mxid]
	return state, ok
}

func matrixStateFromPresence(raw string, status string) presence.MatrixState {
	return presence.MatrixState{
		Presence: presence.NormalizeMatrixPresence(raw),
		Status:   status,
	}
}

func matrixStateFromResponse(resp *mautrix.RespPresence) presence.MatrixState {
	if resp == nil {
		return presence.MatrixState{}
	}
	return matrixStateFromPresence(string(resp.Presence), resp.StatusMsg)
}

// registerMatrixPresenceObserver consumes ephemeral m.presence events when the
// homeserver/appservice registration pushes them. Polling below still provides
// the fallback for homeservers that do not deliver presence to appservices.
func (c *Connector) registerMatrixPresenceObserver() {
	if c == nil || c.br == nil {
		return
	}
	mc, ok := c.br.Matrix.(*bvmatrix.Connector)
	if !ok || mc.EventProcessor == nil {
		return
	}
	mc.EventProcessor.On(event.EphemeralEventPresence, c.handleMatrixPresenceEvent)
}

func (c *Connector) handleMatrixPresenceEvent(ctx context.Context, evt *event.Event) {
	if c == nil || c.br == nil || evt == nil || evt.Sender == "" {
		return
	}
	content := evt.Content.AsPresence()
	if content == nil {
		return
	}
	state := matrixStateFromPresence(string(content.Presence), content.StatusMessage)
	if state.Presence == presence.MatrixPresenceUnknown {
		return
	}
	user, err := c.br.GetExistingUserByMXID(ctx, evt.Sender)
	if err != nil || user == nil {
		return
	}
	c.setMatrixPresenceState(ctx, user, state)
}

func (c *Connector) setMatrixPresenceState(ctx context.Context, user *bridgev2.User, state presence.MatrixState) {
	if c == nil || user == nil {
		return
	}
	c.matrixPresenceMu.Lock()
	previous, existed := c.matrixPresence[user.MXID]
	if existed && previous == state {
		c.matrixPresenceMu.Unlock()
		return
	}
	c.matrixPresence[user.MXID] = state
	c.matrixPresenceMu.Unlock()
	c.applyMatrixPresenceToUser(ctx, user)
	c.queueMatrixProfileSync(user.MXID)
}

func unwrapManagementRoomBot(api bridgev2.MatrixAPI) bridgev2.MatrixAPI {
	for {
		wrapped, ok := api.(*managementRoomBot)
		if !ok || wrapped.MatrixAPI == nil {
			return api
		}
		api = wrapped.MatrixAPI
	}
}

func (c *Connector) getMatrixUserPresence(ctx context.Context, mxid id.UserID) (*mautrix.RespPresence, error) {
	if c == nil || c.br == nil || c.br.Bot == nil {
		return nil, errors.New("Matrix bot is not available")
	}
	bot := unwrapManagementRoomBot(c.br.Bot)
	if reader, ok := bot.(presenceMatrixReader); ok {
		return reader.GetPresenceFor(ctx, mxid)
	}
	if intent, ok := bot.(*bvmatrix.ASIntent); ok {
		return intent.Matrix().GetPresence(ctx, mxid)
	}
	return nil, errors.New("Matrix connector does not support reading presence")
}

func (c *Connector) setMatrixUserPresence(ctx context.Context, api bridgev2.MatrixAPI, userID id.UserID, req mautrix.ReqPresence) error {
	if api == nil {
		return errors.New("Matrix intent is not available")
	}
	if writer, ok := api.(presenceMatrixWriter); ok {
		return writer.SetPresenceFor(ctx, userID, req)
	}
	if intent, ok := api.(*bvmatrix.ASIntent); ok {
		matrixIntent := intent.Matrix()
		if err := matrixIntent.EnsureRegistered(ctx); err != nil {
			return err
		}
		return matrixIntent.SetPresence(ctx, req)
	}
	return errors.New("Matrix connector does not support setting presence")
}

func (c *Connector) wakeMatrixPresence() {
	if c == nil {
		return
	}
	select {
	case c.matrixPresenceWake <- struct{}{}:
	default:
	}
}

func (c *Connector) matrixPresenceLoop(ctx context.Context) {
	interval := c.matrixPresenceInterval
	if interval <= 0 {
		interval = defaultMatrixPresencePollInterval
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	c.refreshAllMatrixPresence(ctx)
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		case <-c.matrixPresenceWake:
		}
		c.refreshAllMatrixPresence(ctx)
	}
}

func (c *Connector) refreshAllMatrixPresence(ctx context.Context) {
	if c == nil || c.br == nil {
		return
	}
	users := make(map[id.UserID]*bridgev2.User)
	for _, login := range c.br.GetAllCachedUserLogins() {
		if login == nil || login.User == nil {
			continue
		}
		client, ok := login.Client.(*XMPPClient)
		if !ok || !client.connected.Load() {
			continue
		}
		users[login.User.MXID] = login.User
	}
	list := make([]*bridgev2.User, 0, len(users))
	for _, user := range users {
		list = append(list, user)
	}
	sort.Slice(list, func(i, j int) bool { return list[i].MXID < list[j].MXID })
	for _, user := range list {
		if ctx.Err() != nil {
			return
		}
		c.refreshMatrixPresenceForUser(ctx, user)
	}
}

func (c *Connector) refreshMatrixPresenceForUser(ctx context.Context, user *bridgev2.User) bool {
	if c == nil || c.br == nil || user == nil {
		return false
	}
	callCtx, cancel := context.WithTimeout(ctx, presenceMatrixRequestTimeout)
	defer cancel()
	roomID, err := c.matrixPresenceRoom(callCtx, user)
	if err != nil {
		c.br.Log.Debug().Err(err).Stringer("user_id", user.MXID).Msg("Failed to find a shared room for Matrix presence")
		return false
	}
	if roomID == "" {
		return false
	}
	resp, err := c.getMatrixUserPresence(callCtx, user.MXID)
	if err != nil {
		c.matrixPresenceMu.Lock()
		delete(c.matrixPresenceRooms, user.MXID)
		c.matrixPresenceMu.Unlock()
		c.br.Log.Debug().Err(err).Stringer("user_id", user.MXID).Stringer("room_id", roomID).Msg("Failed to read Matrix user presence")
		return false
	}
	state := matrixStateFromResponse(resp)
	if state.Presence == presence.MatrixPresenceUnknown {
		return false
	}
	c.setMatrixPresenceState(ctx, user, state)
	return true
}

func (c *Connector) matrixPresenceRoom(ctx context.Context, user *bridgev2.User) (id.RoomID, error) {
	if user == nil {
		return "", nil
	}
	c.matrixPresenceMu.Lock()
	cached := c.matrixPresenceRooms[user.MXID]
	c.matrixPresenceMu.Unlock()
	if cached != "" {
		return cached, nil
	}
	// The bridge-managed management room is the normal private room the bot
	// shares with the user, so prefer it before scanning joined rooms. If its
	// member list is known and shows the user left, fall through to scanning.
	if user.ManagementRoom != "" {
		known, joined := c.matrixRoomMembership(ctx, user.ManagementRoom, user.MXID)
		if !known || joined {
			return user.ManagementRoom, nil
		}
	}
	bot := unwrapManagementRoomBot(c.br.Bot)
	lister, ok := bot.(bridgev2.MatrixAPIWithRoomListing)
	if !ok {
		return "", nil
	}
	rooms, err := lister.GetJoinedRooms(ctx)
	if err != nil {
		return "", err
	}
	for _, roomID := range rooms {
		known, joined := c.matrixRoomMembership(ctx, roomID, user.MXID)
		if known && joined {
			c.matrixPresenceMu.Lock()
			c.matrixPresenceRooms[user.MXID] = roomID
			c.matrixPresenceMu.Unlock()
			return roomID, nil
		}
	}
	return "", nil
}

func (c *Connector) matrixRoomMembership(ctx context.Context, roomID id.RoomID, userID id.UserID) (known, joined bool) {
	if c == nil || c.br == nil || c.br.Matrix == nil || roomID == "" || userID == "" {
		return false, false
	}
	members, err := c.br.Matrix.GetMembers(ctx, roomID)
	if err == nil {
		if member := members[userID]; member != nil {
			return true, member.Membership == event.MembershipJoin
		}
	}
	member, err := c.br.Matrix.GetMemberInfo(ctx, roomID, userID)
	if err == nil && member != nil {
		return true, member.Membership == event.MembershipJoin
	}
	return false, false
}

// HandleRosterPresence implements engine.RosterPresenceSink. It only records
// the new source state and wakes the Matrix presence worker, so the XMPP
// receive loop is never blocked on Matrix I/O.
func (c *XMPPClient) HandleRosterPresence(_ context.Context, jid identity.JID, summary presence.Summary) error {
	if c == nil || c.Main == nil || jid.IsZero() {
		return nil
	}
	source := c.Account.Bare().String()
	if c.UserLogin != nil && c.UserLogin.ID != "" {
		source = string(c.UserLogin.ID)
	}
	c.Main.queueRosterPresence(source, jid.Bare(), summary)
	return nil
}

func (c *Connector) queueRosterPresence(source string, jid identity.JID, summary presence.Summary) {
	if c == nil || source == "" || jid.IsZero() {
		return
	}
	uid := identity.UserID(jid)
	if uid == "" {
		return
	}
	c.rosterPresenceMu.Lock()
	if c.rosterSources == nil {
		c.rosterSources = make(map[string]map[string]rosterPresenceSource)
	}
	if c.rosterDirty == nil {
		c.rosterDirty = make(map[string]struct{})
	}
	sources := c.rosterSources[uid]
	if !summary.Known {
		if sources == nil {
			c.rosterPresenceMu.Unlock()
			return
		}
		if _, ok := sources[source]; !ok {
			c.rosterPresenceMu.Unlock()
			return
		}
		delete(sources, source)
		if len(sources) == 0 {
			delete(c.rosterSources, uid)
		}
	} else {
		if sources == nil {
			sources = make(map[string]rosterPresenceSource)
			c.rosterSources[uid] = sources
		}
		if current, ok := sources[source]; ok && current.Summary == summary {
			c.rosterPresenceMu.Unlock()
			return
		}
		c.rosterPresenceSeq++
		sources[source] = rosterPresenceSource{Summary: summary, Seen: c.rosterPresenceSeq}
	}
	delete(c.rosterRetry, uid)
	c.rosterDirty[uid] = struct{}{}
	c.rosterPresenceMu.Unlock()
	if c.br != nil {
		c.br.Log.Debug().
			Str("ghost_id", uid).
			Str("source", source).
			Bool("online", summary.Online).
			Str("xmpp_show", summary.Show).
			Str("xmpp_status", summary.Status).
			Msg("Queued roster presence update")
	}
	select {
	case c.rosterPresenceWake <- struct{}{}:
	default:
	}
}

func (c *Connector) aggregateRosterPresence(uid string) rosterPresenceTarget {
	var chosen rosterPresenceSource
	for _, candidate := range c.rosterSources[uid] {
		if !candidate.Summary.Online {
			continue
		}
		if !chosen.Summary.Online || candidate.Seen > chosen.Seen {
			chosen = candidate
		}
	}
	if !chosen.Summary.Online {
		return rosterPresenceTarget{Presence: event.PresenceOffline}
	}
	update := presence.MatrixStateForSummary(chosen.Summary)
	return rosterPresenceTarget{Presence: event.Presence(update.Presence), Status: update.Status}
}

// nextRosterPresenceUpdate returns the next due ghost update. Updates whose
// backoff has not elapsed remain dirty and contribute to the wait duration so a
// permanently failing ghost cannot block or discard updates for other contacts.
func (c *Connector) nextRosterPresenceUpdate(now time.Time) (string, rosterPresenceTarget, time.Duration, bool) {
	c.rosterPresenceMu.Lock()
	defer c.rosterPresenceMu.Unlock()
	if c.rosterDesired == nil {
		c.rosterDesired = make(map[string]rosterPresenceTarget)
	}
	if c.rosterApplied == nil {
		c.rosterApplied = make(map[string]rosterPresenceTarget)
	}
	if c.rosterRetry == nil {
		c.rosterRetry = make(map[string]rosterPresenceRetry)
	}
	if len(c.rosterDirty) == 0 {
		return "", rosterPresenceTarget{}, 0, false
	}
	uids := make([]string, 0, len(c.rosterDirty))
	for uid := range c.rosterDirty {
		uids = append(uids, uid)
	}
	sort.Strings(uids)
	wait := time.Duration(0)
	haveWait := false
	for _, uid := range uids {
		if retry, ok := c.rosterRetry[uid]; ok && retry.Next.After(now) {
			remaining := retry.Next.Sub(now)
			if !haveWait || remaining < wait {
				wait = remaining
				haveWait = true
			}
			continue
		}
		delete(c.rosterDirty, uid)
		target := c.aggregateRosterPresence(uid)
		c.rosterDesired[uid] = target
		if applied, ok := c.rosterApplied[uid]; ok && applied == target {
			delete(c.rosterRetry, uid)
			continue
		}
		return uid, target, 0, true
	}
	return "", rosterPresenceTarget{}, wait, false
}

func (c *Connector) retryRosterPresenceUpdate(uid string, err error) {
	if c.br != nil {
		c.br.Log.Debug().Err(err).Str("ghost_id", uid).Msg("Failed to update Matrix ghost presence")
	}
	c.rosterPresenceMu.Lock()
	if c.rosterDirty == nil {
		c.rosterDirty = make(map[string]struct{})
	}
	if c.rosterRetry == nil {
		c.rosterRetry = make(map[string]rosterPresenceRetry)
	}
	if _, pending := c.rosterDirty[uid]; pending {
		// A newer source state arrived while this write was in flight; retry
		// immediately with the coalesced target instead of sleeping on the
		// stale failure.
		delete(c.rosterRetry, uid)
		c.rosterPresenceMu.Unlock()
		return
	}
	c.rosterDirty[uid] = struct{}{}
	retry := c.rosterRetry[uid]
	retry.Failures++
	delay := rosterPresenceRetryDelay
	if c.rosterPresenceDelay != nil {
		delay = c.rosterPresenceDelay
	}
	retry.Next = time.Now().Add(delay(retry.Failures))
	c.rosterRetry[uid] = retry
	c.rosterPresenceMu.Unlock()
}

func (c *Connector) markRosterPresenceApplied(uid string, target rosterPresenceTarget) {
	c.rosterPresenceMu.Lock()
	if current, ok := c.rosterDesired[uid]; ok && current == target {
		if c.rosterApplied == nil {
			c.rosterApplied = make(map[string]rosterPresenceTarget)
		}
		c.rosterApplied[uid] = target
	}
	delete(c.rosterRetry, uid)
	c.rosterPresenceMu.Unlock()
}

func (c *Connector) rosterPresenceLoop(ctx context.Context) {
	for {
		if ctx.Err() != nil {
			return
		}
		uid, target, wait, ok := c.nextRosterPresenceUpdate(time.Now())
		if !ok {
			if wait > 0 {
				timer := time.NewTimer(wait)
				select {
				case <-ctx.Done():
					timer.Stop()
					return
				case <-c.rosterPresenceWake:
					timer.Stop()
				case <-timer.C:
				}
			} else {
				select {
				case <-ctx.Done():
					return
				case <-c.rosterPresenceWake:
				}
			}
			continue
		}
		callCtx, cancel := context.WithTimeout(ctx, presenceMatrixRequestTimeout)
		err := c.applyGhostPresence(callCtx, uid, target)
		cancel()
		if err != nil {
			c.retryRosterPresenceUpdate(uid, err)
			continue
		}
		c.markRosterPresenceApplied(uid, target)
		if c.br != nil {
			c.br.Log.Debug().
				Str("ghost_id", uid).
				Str("presence", string(target.Presence)).
				Str("status_msg", target.Status).
				Msg("Updated Matrix ghost presence")
		}
	}
}

func (c *Connector) applyGhostPresence(ctx context.Context, uid string, target rosterPresenceTarget) error {
	if c == nil || c.br == nil {
		return errors.New("bridge is not available")
	}
	ghostID := networkid.UserID(uid)
	ghost, err := c.br.GetExistingGhostByID(ctx, ghostID)
	if err != nil {
		return err
	}
	if ghost == nil {
		// Presence is ephemeral and should never create ghost records on its own.
		return nil
	}
	intent := c.br.Matrix.GhostIntent(ghostID)
	req := mautrix.ReqPresence{Presence: target.Presence, StatusMsg: target.Status}
	return c.setMatrixUserPresence(ctx, intent, intent.GetMXID(), req)
}

// syncGhostPresence applies a contact's latest known presence after the bridge
// creates its ghost lazily (for example when a chat is started).
func (c *Connector) syncGhostPresence(ctx context.Context, uid string) {
	if c == nil || uid == "" {
		return
	}
	c.rosterPresenceMu.Lock()
	target, ok := c.rosterDesired[uid]
	c.rosterPresenceMu.Unlock()
	if !ok {
		return
	}
	callCtx, cancel := context.WithTimeout(ctx, presenceMatrixRequestTimeout)
	defer cancel()
	if err := c.applyGhostPresence(callCtx, uid, target); err != nil && c.br != nil {
		c.br.Log.Debug().Err(err).Str("ghost_id", uid).Msg("Failed to apply pending Matrix ghost presence")
	}
}

func (c *Connector) clearRosterPresenceForLogin(source string) {
	if c == nil || source == "" {
		return
	}
	c.rosterPresenceMu.Lock()
	if c.rosterDirty == nil {
		c.rosterDirty = make(map[string]struct{})
	}
	for uid, sources := range c.rosterSources {
		if _, ok := sources[source]; ok {
			delete(sources, source)
			if len(sources) == 0 {
				delete(c.rosterSources, uid)
			}
			delete(c.rosterRetry, uid)
			c.rosterDirty[uid] = struct{}{}
		}
	}
	c.rosterPresenceMu.Unlock()
	select {
	case c.rosterPresenceWake <- struct{}{}:
	default:
	}
}
