package connector

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/commands"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/connector/i18n"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/decisions"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/messaging"
)

type decisionOutcome int

const (
	decisionFailed decisionOutcome = iota
	decisionApplied
	decisionAlready
	decisionSuperseded
	decisionMissing
	decisionConflict
)

type decisionUpdate struct {
	Keep          bool
	NewPayload    json.RawMessage
	RetiredReason string
}

// decisionSelection is one answer to a prompt. All or Number selection
// approves the listed devices; Reject rejects the complete remaining list.
// Numbers are one-based positions in the prompt, sorted and deduplicated.
type decisionSelection struct {
	All     bool
	Reject  bool
	Numbers []int
}

// decisionHandler owns one kind of choice: how it gates conversations, how its
// snapshot is checked, how answers are applied and how prompts are worded.
type decisionHandler interface {
	Kind() string
	ScopesForChat(account string, chat messaging.Chat) []string
	Reconcile(ctx context.Context, user *bridgev2.User, req *decisions.Request) (decisionUpdate, error)
	ParseAnswer(ctx context.Context, user *bridgev2.User, req *decisions.Request, message string) (decisionSelection, bool)
	Apply(ctx context.Context, user *bridgev2.User, req *decisions.Request, selection decisionSelection) (decisionOutcome, error)
	Prompt(ctx context.Context, user *bridgev2.User, req *decisions.Request, inBotRoom, repeated bool) string
	Acknowledge(ctx context.Context, user *bridgev2.User, req *decisions.Request, selection decisionSelection, outcome decisionOutcome) string
}

// decisionFailureHandler is an optional extension for kinds that can derive a
// choice directly from a terminal operation failure.
type decisionFailureHandler interface {
	CaptureFailure(ctx context.Context, client *XMPPClient, chat messaging.Chat, cause error) []decisions.Request
}

type decisionManager struct {
	connector *Connector
	mu        sync.Mutex
	handlers  []decisionHandler
	byKind    map[string]decisionHandler
	recent    map[string]time.Time
}

func newDecisionManager(c *Connector) *decisionManager {
	m := &decisionManager{connector: c, byKind: make(map[string]decisionHandler)}
	m.register(&omemoDecisionHandler{connector: c})
	return m
}

func (m *decisionManager) register(handler decisionHandler) {
	m.handlers = append(m.handlers, handler)
	m.byKind[handler.Kind()] = handler
}

func (m *decisionManager) handler(kind string) decisionHandler {
	return m.byKind[kind]
}

func (m *decisionManager) store() decisions.Store {
	if m == nil || m.connector == nil || m.connector.Store == nil {
		return nil
	}
	return m.connector.Store
}

func decisionRequestID(owner, account, kind, scope, subject string) string {
	return identity.StableID("decision-request", owner, account, kind, scope, subject)
}

func (c *Connector) decisionPrefix() string {
	if c != nil && c.br != nil && c.br.Config != nil && c.br.Config.CommandPrefix != "" {
		return c.br.Config.CommandPrefix
	}
	return "!xmpp"
}

func (m *decisionManager) scopesForChat(account string, chat messaging.Chat) []string {
	var out []string
	for _, handler := range m.handlers {
		out = append(out, handler.ScopesForChat(account, chat)...)
	}
	return out
}

func (m *decisionManager) clientForAccount(user *bridgev2.User, account string) *XMPPClient {
	for _, client := range omemoClients(user) {
		if client.Account.Bare().String() == account && client.getEngine() != nil {
			return client
		}
	}
	return nil
}

func (m *decisionManager) roomHasOnlyOwner(ctx context.Context, roomID id.RoomID, owner id.UserID, allowedGhost id.UserID) bool {
	if roomID == "" || owner == "" || m.connector == nil || m.connector.br == nil || m.connector.br.Matrix == nil {
		return false
	}
	members, err := m.connector.br.Matrix.GetMembers(ctx, roomID)
	if err != nil || len(members) == 0 {
		return false
	}
	botMXID := m.connector.br.Bot.GetMXID()
	hasOwner, hasBot := false, false
	for mxid, member := range members {
		if member != nil && member.Membership != event.MembershipJoin && member.Membership != event.MembershipInvite {
			continue
		}
		switch mxid {
		case owner:
			hasOwner = true
		case botMXID:
			hasBot = true
		case allowedGhost:
			if allowedGhost != "" {
				continue
			}
			return false
		default:
			return false
		}
	}
	return hasOwner && hasBot
}

func (m *decisionManager) ghostForPeer(peer string) id.UserID {
	parsed, err := identity.ParseJID(peer)
	if err != nil || !parsed.IsBare() || m.connector == nil || m.connector.br == nil || m.connector.br.Matrix == nil {
		return ""
	}
	return m.connector.br.Matrix.FormatGhostMXID(networkid.UserID(identity.UserID(parsed)))
}

func (m *decisionManager) privateBotRoom(ctx context.Context, user *bridgev2.User) (id.RoomID, bool) {
	if user == nil || m.connector == nil || m.connector.br == nil {
		return "", false
	}
	roomID, err := user.GetManagementRoom(ctx)
	if err != nil || roomID == "" || !m.roomHasOnlyOwner(ctx, roomID, user.MXID, "") {
		return "", false
	}
	return roomID, true
}

func (m *decisionManager) destinationFor(ctx context.Context, user *bridgev2.User, chat messaging.Chat, portalRoom id.RoomID, directPeer string) id.RoomID {
	if chat.Kind == messaging.ChatDirect && directPeer == chat.Peer.Bare().String() &&
		portalRoom != "" && m.roomHasOnlyOwner(ctx, portalRoom, user.MXID, m.ghostForPeer(directPeer)) {
		return portalRoom
	}
	room, _ := m.privateBotRoom(ctx, user)
	return room
}

func (m *decisionManager) promptIsPubliclySafe(ctx context.Context, user *bridgev2.User, req *decisions.Request, roomID id.RoomID) bool {
	if user.ManagementRoom != "" && roomID == user.ManagementRoom {
		return m.roomHasOnlyOwner(ctx, roomID, user.MXID, "")
	}
	return m.roomHasOnlyOwner(ctx, roomID, user.MXID, m.ghostForPeer(req.DirectPeer))
}

func (m *decisionManager) sendMessage(ctx context.Context, roomID id.RoomID, body, txn string) (id.EventID, error) {
	content := decisionNoticeContent(body)
	var extra *bridgev2.MatrixSendExtra
	if txn != "" {
		extra = &bridgev2.MatrixSendExtra{TransactionID: txn}
	}
	resp, err := m.connector.br.Bot.SendMessage(ctx, roomID, event.EventMessage, &event.Content{Parsed: content}, extra)
	if err != nil || resp == nil {
		return "", err
	}
	return resp.EventID, nil
}

func (m *decisionManager) sendReply(ctx context.Context, roomID id.RoomID, body, sourceEventID string) error {
	txn := ""
	if sourceEventID != "" {
		txn = identity.StableID("decision-reply", string(roomID), sourceEventID)
	}
	_, err := m.sendMessage(ctx, roomID, body, txn)
	return err
}

// editPrompt replaces a decision prompt with its final or retirement text.
// The replacement is rendered with the same rich formatting as a fresh
// notice, and Edit relations keep the result attached to the message the user
// answered.
func (m *decisionManager) editPrompt(ctx context.Context, roomID id.RoomID, promptEventID, body, purpose string) error {
	if promptEventID == "" || roomID == "" {
		return errors.New("decision prompt has no Matrix event")
	}
	newContent := decisionNoticeContent(body)
	content := &event.MessageEventContent{
		MsgType: event.MsgNotice, Body: newContent.Body, Format: newContent.Format,
		FormattedBody: newContent.FormattedBody, NewContent: newContent,
		RelatesTo: &event.RelatesTo{Type: event.RelReplace, EventID: id.EventID(promptEventID)},
	}
	_, err := m.connector.br.Bot.SendMessage(ctx, roomID, event.EventMessage, &event.Content{Parsed: content},
		&bridgev2.MatrixSendExtra{TransactionID: identity.StableID("decision-edit-"+purpose, string(roomID), promptEventID)})
	if err != nil {
		m.connector.br.Log.Debug().Err(err).Str("room", string(roomID)).Str("purpose", purpose).Msg("Failed to edit a decision prompt")
	}
	return err
}

func (m *decisionManager) presentRoomLocked(ctx context.Context, user *bridgev2.User, roomID id.RoomID) (*decisions.Request, error) {
	store := m.store()
	if store == nil || user == nil || roomID == "" {
		return nil, nil
	}
	presented, err := store.PresentedDecisionRequestInRoom(ctx, string(user.MXID), string(roomID))
	if err != nil {
		return nil, err
	}
	if presented != nil {
		if m.promptIsPubliclySafe(ctx, user, presented, roomID) {
			return presented, nil
		}
		if user.ManagementRoom != "" && roomID == user.ManagementRoom {
			return nil, nil
		}
		dest, ok := m.privateBotRoom(ctx, user)
		if !ok {
			return nil, nil
		}
		if err := store.MoveDecisionRequest(ctx, presented.ID, string(dest)); err != nil {
			return nil, err
		}
		_ = m.editPrompt(ctx, roomID, presented.PromptEventID,
			m.connector.text(ctx, user, i18n.KeyDecisionRetiredMoved, nil), "moved")
		return m.presentRoomLocked(ctx, user, dest)
	}
	next, err := store.NextDecisionRequestForRoom(ctx, string(user.MXID), string(roomID))
	if err != nil || next == nil {
		return nil, err
	}
	inBotRoom := user.ManagementRoom != "" && roomID == user.ManagementRoom
	if !m.promptIsPubliclySafe(ctx, user, next, roomID) {
		if inBotRoom {
			return nil, nil
		}
		dest, ok := m.privateBotRoom(ctx, user)
		if !ok {
			return nil, nil
		}
		if err := store.MoveDecisionRequest(ctx, next.ID, string(dest)); err != nil {
			return nil, err
		}
		return m.presentRoomLocked(ctx, user, dest)
	}
	handler := m.handler(next.Kind)
	if handler == nil {
		return nil, fmt.Errorf("unknown decision kind %q", next.Kind)
	}
	body := handler.Prompt(ctx, user, next, inBotRoom, false)
	// Retries of the same presentation keep a stable transaction ID, while a
	// changed payload or destination uses a new one so Matrix cannot return a
	// previously delivered prompt.
	txID := "xmpp-decision-" + next.ID + "-" + identity.StableID(next.DestinationRoom, string(next.Payload))[:16]
	eventID, err := m.sendMessage(ctx, roomID, body, txID)
	if err != nil {
		if !inBotRoom {
			if dest, ok := m.privateBotRoom(ctx, user); ok {
				if moveErr := store.MoveDecisionRequest(ctx, next.ID, string(dest)); moveErr == nil {
					return m.presentRoomLocked(ctx, user, dest)
				}
			}
		}
		return nil, fmt.Errorf("send decision prompt: %w", err)
	}
	if err := store.MarkDecisionRequestPresented(ctx, next.ID, string(roomID), string(eventID)); err != nil {
		return nil, err
	}
	next.DestinationRoom = string(roomID)
	next.Presented = true
	next.PromptEventID = string(eventID)
	return next, nil
}

func (m *decisionManager) requestsForChatLocked(ctx context.Context, user *bridgev2.User, account string, chat messaging.Chat) ([]decisions.Request, error) {
	store := m.store()
	var out []decisions.Request
	for _, scope := range m.scopesForChat(account, chat) {
		reqs, err := store.ListDecisionRequestsForScope(ctx, string(user.MXID), scope)
		if err != nil {
			return nil, err
		}
		out = append(out, reqs...)
	}
	sort.SliceStable(out, func(i, j int) bool {
		if !out[i].CreatedAt.Equal(out[j].CreatedAt) {
			return out[i].CreatedAt.Before(out[j].CreatedAt)
		}
		return out[i].ID < out[j].ID
	})
	return out, nil
}

func (m *decisionManager) reconcileLocked(ctx context.Context, user *bridgev2.User, reqs []decisions.Request) ([]decisions.Request, bool, error) {
	store := m.store()
	keep := reqs[:0]
	replaced := false
	touched := make(map[id.RoomID]struct{})
	for _, req := range reqs {
		handler := m.handler(req.Kind)
		if handler == nil {
			keep = append(keep, req)
			continue
		}
		update, err := handler.Reconcile(ctx, user, &req)
		if err != nil {
			keep = append(keep, req)
			continue
		}
		if update.Keep && len(update.NewPayload) == 0 {
			keep = append(keep, req)
			continue
		}
		if len(update.NewPayload) == 0 {
			if err := store.DeleteDecisionRequest(ctx, req.ID); err != nil {
				return nil, false, err
			}
			room := id.RoomID(req.DestinationRoom)
			_ = m.editPrompt(ctx, room, req.PromptEventID, update.RetiredReason, "retire")
			continue
		}
		replacement := req
		replacement.Payload = update.NewPayload
		replacement.Presented = false
		replacement.PromptEventID = ""
		// Update the decision in place so a failed write cannot erase the
		// existing gate before its replacement is durable.
		if err := store.ReplaceDecisionRequest(ctx, replacement); err != nil {
			return nil, false, err
		}
		keep = append(keep, replacement)
		replaced = true
		room := id.RoomID(req.DestinationRoom)
		_ = m.editPrompt(ctx, room, req.PromptEventID, update.RetiredReason, "retire")
		// Present a replacement only if the user was already looking at this
		// prompt. A queued decision must not appear merely because another
		// decision was retired.
		if room != "" && req.Presented {
			touched[room] = struct{}{}
		}
	}
	for room := range touched {
		if _, err := m.presentRoomLocked(ctx, user, room); err != nil {
			m.connector.br.Log.Warn().Err(err).Str("room", string(room)).Msg("Failed to present updated decision")
		}
	}
	return keep, replaced, nil
}

func (m *decisionManager) clearScopesLocked(ctx context.Context, user *bridgev2.User, scopes []string, reasonKey i18n.Key) {
	store := m.store()
	for _, scope := range scopes {
		reqs, err := store.ListDecisionRequestsForScope(ctx, string(user.MXID), scope)
		if err != nil {
			continue
		}
		for _, req := range reqs {
			if err := store.DeleteDecisionRequest(ctx, req.ID); err != nil {
				continue
			}
			room := id.RoomID(req.DestinationRoom)
			_ = m.editPrompt(ctx, room, req.PromptEventID,
				m.connector.text(ctx, user, reasonKey, nil), "retire")
		}
	}
}

const decisionAnswerGrace = 60 * time.Second

func (m *decisionManager) noteAnswerLocked(owner id.UserID, room id.RoomID) {
	if m.recent == nil {
		m.recent = make(map[string]time.Time)
	}
	m.recent[string(owner)+"\x00"+string(room)] = time.Now()
}

func (m *decisionManager) consumeDuplicateAnswerLocked(owner id.UserID, room id.RoomID, body string, lang string) bool {
	if !decisionLooksLikeAnswerForLanguage(lang, body) {
		return false
	}
	key := string(owner) + "\x00" + string(room)
	at, ok := m.recent[key]
	if !ok {
		return false
	}
	delete(m.recent, key)
	return time.Since(at) <= decisionAnswerGrace
}

func (m *decisionManager) applyDecision(ctx context.Context, user *bridgev2.User, req *decisions.Request, selection decisionSelection) (decisionOutcome, error) {
	handler := m.handler(req.Kind)
	if handler == nil {
		return decisionFailed, fmt.Errorf("unknown decision kind %q", req.Kind)
	}
	return handler.Apply(ctx, user, req, selection)
}

func (m *decisionManager) resolveLocked(ctx context.Context, user *bridgev2.User, req *decisions.Request, roomID id.RoomID, selection decisionSelection) error {
	store := m.store()
	handler := m.handler(req.Kind)
	outcome, err := m.applyDecision(ctx, user, req, selection)
	if err != nil {
		return err
	}
	if outcome == decisionFailed {
		_ = m.sendReply(ctx, roomID, handler.Acknowledge(ctx, user, req, selection, outcome), "")
		return errors.New("could not apply decision")
	}
	if err := store.DeleteDecisionRequest(ctx, req.ID); err != nil {
		return err
	}
	m.noteAnswerLocked(user.MXID, roomID)
	acknowledgement := handler.Acknowledge(ctx, user, req, selection, outcome)
	if err := m.editPrompt(ctx, roomID, req.PromptEventID, acknowledgement, "resolved"); err != nil {
		// Editing can fail when the original event is unavailable. Still
		// deliver the final result instead of leaving the answer unexplained.
		if sendErr := m.sendReply(ctx, roomID, acknowledgement, ""); sendErr != nil {
			m.connector.br.Log.Warn().Err(sendErr).Msg("Failed to send decision acknowledgement")
		}
	}
	return nil
}

func decisionWord(lang string, key i18n.Key) string {
	word := strings.ToLower(strings.TrimSpace(i18n.Default().Render(lang, key, nil)))
	if word == "" {
		return strings.ToLower(strings.TrimSpace(i18n.Default().Render(string(i18n.English), key, nil)))
	}
	return word
}

// parseDecisionSelectionForLanguage accepts the localized all/no words,
// English fallback words, and a comma- or whitespace-separated list of
// one-based prompt numbers. A zero count skips the upper-bound check, which is
// used to recognize duplicate answers after their request has been deleted.
func parseDecisionSelectionForLanguage(lang, body string, count int) (decisionSelection, bool) {
	normalized := strings.ToLower(strings.TrimSpace(body))
	allWords := []string{"all", decisionWord(lang, i18n.KeyDecisionAnswerAll)}
	noWords := []string{"no", decisionWord(lang, i18n.KeyDecisionNo)}
	for _, word := range allWords {
		if word != "" && normalized == word {
			return decisionSelection{All: true}, true
		}
	}
	for _, word := range noWords {
		if word != "" && normalized == word {
			return decisionSelection{Reject: true}, true
		}
	}
	if normalized == "" {
		return decisionSelection{}, false
	}
	fields := strings.Fields(strings.ReplaceAll(normalized, ",", " "))
	seen := make(map[int]struct{}, len(fields))
	numbers := make([]int, 0, len(fields))
	for _, field := range fields {
		if field == "" {
			continue
		}
		for _, r := range field {
			if r < '0' || r > '9' {
				return decisionSelection{}, false
			}
		}
		number, err := strconv.Atoi(field)
		if err != nil || number < 1 || (count > 0 && number > count) {
			return decisionSelection{}, false
		}
		if _, duplicate := seen[number]; duplicate {
			continue
		}
		seen[number] = struct{}{}
		numbers = append(numbers, number)
	}
	if len(numbers) == 0 {
		return decisionSelection{}, false
	}
	sort.Ints(numbers)
	return decisionSelection{Numbers: numbers}, true
}

func decisionLooksLikeAnswerForLanguage(lang, body string) bool {
	_, valid := parseDecisionSelectionForLanguage(lang, body, 0)
	return valid
}

// decisionIsBridgeCommand distinguishes commands from ordinary reply text.
// bridgev2 strips the configured prefix before invoking the command processor,
// so the help catalog's command names and aliases are used as the fixed list.
func decisionIsBridgeCommand(message string) bool {
	return isKnownBridgeCommand(message)
}

func (m *decisionManager) handleBotMessage(ctx context.Context, roomID id.RoomID, eventID id.EventID, user *bridgev2.User, message string) bool {
	if m == nil || m.connector == nil || user == nil || roomID == "" {
		return false
	}
	if decisionIsBridgeCommand(message) || commands.LoadCommandState(user) != nil {
		return false
	}
	if user.ManagementRoom == "" || roomID != user.ManagementRoom {
		return false
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.roomHasOnlyOwner(ctx, roomID, user.MXID, "") {
		return false
	}
	store := m.store()
	prior, err := store.PresentedDecisionRequestInRoom(ctx, string(user.MXID), string(roomID))
	if err != nil {
		m.connector.br.Log.Warn().Err(err).Msg("Failed to inspect decision prompt in bot chat")
		return false
	}
	lang := m.connector.effectiveLanguageForUser(ctx, user)
	if prior == nil {
		// Never turn an unrelated bot-room message into a fresh prompt. Only a
		// send attempt in the affected conversation may present a queued one;
		// otherwise a repeated answer could approve a decision the user has
		// not seen yet.
		if m.consumeDuplicateAnswerLocked(user.MXID, roomID, message, lang) {
			_ = m.sendReply(ctx, roomID, m.connector.text(ctx, user, i18n.KeyDecisionDuplicateBot, nil), string(eventID))
			return true
		}
		return false
	}
	req := *prior
	remaining, replaced, reconcileErr := m.reconcileLocked(ctx, user, []decisions.Request{req})
	if reconcileErr != nil {
		m.connector.br.Log.Warn().Err(reconcileErr).Msg("Failed to reconcile decision prompt in bot chat")
		return true
	}
	if replaced {
		_ = m.sendReply(ctx, roomID, m.connector.text(ctx, user, i18n.KeyDecisionDetailsChangedBot, nil), "")
		return true
	}
	if len(remaining) == 0 {
		return true
	}
	req = remaining[0]
	handler := m.handler(req.Kind)
	if handler != nil {
		if selection, valid := handler.ParseAnswer(ctx, user, &req, message); valid {
			if err := m.resolveLocked(ctx, user, &req, roomID, selection); err != nil {
				m.connector.br.Log.Warn().Err(err).Msg("Failed to resolve decision from bot chat")
			}
			return true
		}
	}
	body := m.connector.text(ctx, user, i18n.KeyDecisionStillWaiting, nil)
	if handler != nil {
		body = handler.Prompt(ctx, user, &req, true, true)
	}
	if err := m.sendReply(ctx, roomID, body, string(eventID)); err != nil {
		m.connector.br.Log.Warn().Err(err).Msg("Failed to repeat decision prompt in bot chat")
	}
	return true
}

func decisionFailureError(message string) error {
	return bridgev2.RespError(mautrix.MForbidden.WithMessage("%s", message))
}

func (m *decisionManager) gatePortal(ctx context.Context, client *XMPPClient, portal *bridgev2.Portal, chat messaging.Chat, body, sourceEventID string) (bool, error) {
	if client == nil || portal == nil || portal.MXID == "" || chat.Kind != messaging.ChatDirect {
		return false, nil
	}
	owner := client.UserLogin.User
	m.mu.Lock()
	defer m.mu.Unlock()
	reqs, err := m.requestsForChatLocked(ctx, owner, client.Account.Bare().String(), chat)
	if err != nil {
		client.UserLogin.Log.Warn().Err(err).Msg("Failed to load pending decisions")
		return true, decisionFailureError(m.connector.text(ctx, owner, i18n.KeyDecisionReconcileFailedError, nil))
	}
	lang := m.connector.effectiveLanguageForUser(ctx, owner)
	if len(reqs) == 0 {
		if m.consumeDuplicateAnswerLocked(owner.MXID, portal.MXID, body, lang) {
			_ = m.sendReply(ctx, portal.MXID, m.connector.text(ctx, owner, i18n.KeyDecisionDuplicatePortal, nil), sourceEventID)
			return true, decisionFailureError(m.connector.text(ctx, owner, i18n.KeyDecisionDuplicatePortalError, nil))
		}
		return false, nil
	}
	prior, _ := m.store().PresentedDecisionRequestInRoom(ctx, string(owner.MXID), string(portal.MXID))
	remaining, replaced, err := m.reconcileLocked(ctx, owner, reqs)
	if err != nil {
		client.UserLogin.Log.Warn().Err(err).Msg("Failed to reconcile pending decisions")
		return true, decisionFailureError(m.connector.text(ctx, owner, i18n.KeyDecisionReconcileFailedError, nil))
	}
	if len(remaining) == 0 {
		if decisionLooksLikeAnswerForLanguage(lang, body) {
			_ = m.sendReply(ctx, portal.MXID,
				m.connector.text(ctx, owner, i18n.KeyDecisionResolvedElsewhere, nil), sourceEventID)
			return true, decisionFailureError(m.connector.text(ctx, owner, i18n.KeyDecisionResolvedElsewhereError, nil))
		}
		return false, nil
	}
	if replaced {
		_ = m.sendReply(ctx, portal.MXID, m.connector.text(ctx, owner, i18n.KeyDecisionDetailsChangedPortal, nil), sourceEventID)
		return true, decisionFailureError(m.connector.text(ctx, owner, i18n.KeyDecisionDetailsChangedError, nil))
	}
	promptRoom := portal.MXID
	if remaining[0].DestinationRoom != "" {
		promptRoom = id.RoomID(remaining[0].DestinationRoom)
	}
	req, presentErr := m.presentRoomLocked(ctx, owner, promptRoom)
	if presentErr != nil {
		client.UserLogin.Log.Warn().Err(presentErr).Msg("Failed to present decision in direct chat")
	}
	if req != nil && req.DestinationRoom == string(portal.MXID) && (prior == nil || req.ID != prior.ID) {
		return true, decisionFailureError(m.connector.text(ctx, owner, i18n.KeyDecisionNewPromptError, nil))
	}
	if req != nil && req.Presented && req.DestinationRoom == string(portal.MXID) {
		handler := m.handler(req.Kind)
		if handler != nil {
			if selection, valid := handler.ParseAnswer(ctx, owner, req, body); valid {
				if err := m.resolveLocked(ctx, owner, req, portal.MXID, selection); err != nil {
					client.UserLogin.Log.Warn().Err(err).Msg("Failed to resolve decision from direct chat")
					return true, decisionFailureError(m.connector.text(ctx, owner, i18n.KeyDecisionSaveFailedPortal, nil))
				}
				return true, decisionFailureError(m.connector.text(ctx, owner, i18n.KeyDecisionAnswerRecorded, nil))
			}
			_ = m.sendReply(ctx, portal.MXID, handler.Prompt(ctx, owner, req, false, true), sourceEventID)
		}
		return true, decisionFailureError(m.connector.text(ctx, owner, i18n.KeyDecisionReplyFirstError, nil))
	}
	_ = m.sendReply(ctx, portal.MXID,
		m.connector.text(ctx, owner, i18n.KeyDecisionPointerPortal, nil), sourceEventID)
	return true, decisionFailureError(m.connector.text(ctx, owner, i18n.KeyDecisionPointerError, nil))
}

func (m *decisionManager) captureFailure(ctx context.Context, client *XMPPClient, ev *messaging.Event, cause error) (id.RoomID, bool) {
	if ev == nil || client == nil || client.UserLogin == nil || client.UserLogin.User == nil {
		return "", false
	}
	var requests []decisions.Request
	for _, handler := range m.handlers {
		if failure, ok := handler.(decisionFailureHandler); ok {
			requests = append(requests, failure.CaptureFailure(ctx, client, ev.Chat, cause)...)
		}
	}
	if len(requests) == 0 {
		return "", false
	}
	owner := client.UserLogin.User
	portal, _ := m.connector.br.GetExistingPortalByKey(ctx, portalKey(client.UserLogin.ID, ev.Chat))
	var portalRoom id.RoomID
	if portal != nil {
		portalRoom = portal.MXID
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	store := m.store()
	var rooms []id.RoomID
	seenRoom := make(map[id.RoomID]struct{})
	addRoom := func(room id.RoomID) {
		if room == "" {
			return
		}
		if _, ok := seenRoom[room]; !ok {
			seenRoom[room] = struct{}{}
			rooms = append(rooms, room)
		}
	}
	for i := range requests {
		if requests[i].CreatedAt.IsZero() {
			requests[i].CreatedAt = time.Now().UTC().Add(time.Duration(i) * time.Microsecond)
		}
		dest := m.destinationFor(ctx, owner, ev.Chat, portalRoom, requests[i].DirectPeer)
		if dest == "" {
			continue
		}
		requests[i].DestinationRoom = string(dest)
		existing, err := store.ListDecisionRequestsForScope(ctx, requests[i].Owner, requests[i].Scope)
		if err != nil {
			client.UserLogin.Log.Warn().Err(err).Msg("Failed to inspect pending decision before capture")
			continue
		}
		var same *decisions.Request
		for j := range existing {
			if existing[j].ID == requests[i].ID {
				same = &existing[j]
				break
			}
		}
		if same != nil && len(existing) == 1 && string(same.Payload) == string(requests[i].Payload) {
			addRoom(id.RoomID(same.DestinationRoom))
			continue
		}
		if same != nil {
			if !same.CreatedAt.IsZero() {
				requests[i].CreatedAt = same.CreatedAt
			}
			if same.DestinationRoom != "" {
				requests[i].DestinationRoom = same.DestinationRoom
			}
		}
		var persistErr error
		if same != nil {
			persistErr = store.ReplaceDecisionRequest(ctx, requests[i])
		} else {
			persistErr = store.PutDecisionRequest(ctx, requests[i])
		}
		if persistErr == nil {
			for _, old := range existing {
				if old.ID == requests[i].ID {
					continue
				}
				if err := store.DeleteDecisionRequest(ctx, old.ID); err != nil {
					persistErr = err
					break
				}
			}
		}
		if persistErr != nil {
			client.UserLogin.Log.Warn().Err(persistErr).Msg("Failed to persist decision")
			continue
		}
		for _, old := range existing {
			if old.Presented && old.PromptEventID != "" {
				_ = m.editPrompt(ctx, id.RoomID(old.DestinationRoom), old.PromptEventID,
					m.connector.text(ctx, owner, i18n.KeyDecisionRetiredDetailsChanged, nil), "replace")
			}
		}
		addRoom(id.RoomID(requests[i].DestinationRoom))
	}
	for _, room := range rooms {
		req, err := m.presentRoomLocked(ctx, owner, room)
		if err != nil {
			client.UserLogin.Log.Warn().Err(err).Msg("Failed to present decision prompt")
		}
		if req != nil {
			return id.RoomID(req.DestinationRoom), true
		}
	}
	if len(rooms) > 0 {
		return rooms[0], false
	}
	return "", false
}

func (m *decisionManager) reconcileScopes(ctx context.Context, user *bridgev2.User, scopes []string) {
	if m == nil || user == nil || len(scopes) == 0 {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	store := m.store()
	var reqs []decisions.Request
	for _, scope := range scopes {
		list, err := store.ListDecisionRequestsForScope(ctx, string(user.MXID), scope)
		if err == nil {
			reqs = append(reqs, list...)
		}
	}
	if len(reqs) > 0 {
		_, _, _ = m.reconcileLocked(ctx, user, reqs)
	}
}

func (m *decisionManager) clearScopes(ctx context.Context, user *bridgev2.User, scopes []string, reason i18n.Key) {
	if m == nil || user == nil || len(scopes) == 0 {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.clearScopesLocked(ctx, user, scopes, reason)
}

func (m *decisionManager) clearAccount(ctx context.Context, user *bridgev2.User, account string) error {
	if m == nil || user == nil {
		return nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.store().DeleteDecisionRequestsForAccount(ctx, string(user.MXID), account)
}
