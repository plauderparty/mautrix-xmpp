package connector

import (
	"context"
	"crypto/sha1"
	"database/sql"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"go.mau.fi/util/dbutil"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/bridgeconfig"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/bridgev2/status"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	_ "modernc.org/sqlite"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/engine"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/presence"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/security"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/xmpp/conn"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/xmpp/wire"
)

// parallelTest bounds the number of bridge test harnesses running at once.
// Each harness owns a SQLite database and background workers, so unlimited
// parallelism can exhaust file descriptors even when CPU is available.
func parallelTest(t *testing.T) {
	t.Helper()
	t.Parallel()
	testSlots <- struct{}{}
	t.Cleanup(func() { <-testSlots })
}

var testSlots = make(chan struct{}, max(1, min(runtime.GOMAXPROCS(0), 8)))

type recordedMatrixEvent struct {
	RoomID   id.RoomID
	Sender   id.UserID
	Type     event.Type
	StateKey string
	Content  json.RawMessage
	TxnID    string
}

type recordedMatrixStatus struct {
	RoomID        id.RoomID
	SourceEventID id.EventID
	Status        event.MessageStatus
	Reason        event.MessageStatusReason
	Message       string
}

type fakeMatrix struct {
	mu   sync.Mutex
	next int

	events         []recordedMatrixEvent
	statuses       []recordedMatrixStatus
	uploads        map[string][]byte
	downloads      map[id.ContentURIString][]byte
	invites        []id.UserID
	deletedRooms   []id.RoomID
	failDeletes    int
	deleteAttempts int
	members        map[id.RoomID]map[id.UserID]*event.MemberEventContent
	state          map[id.RoomID]map[string]json.RawMessage
	createdRooms   []mautrix.ReqCreateRoom
	createRoomErr  error
	redactFailures int
	userIntentErr  error

	userPresence          map[id.UserID]*mautrix.RespPresence
	ghostPresence         map[id.UserID]mautrix.ReqPresence
	ghostPresenceErr      map[id.UserID]error
	ghostPresenceAttempts map[id.UserID]int
	joinedRooms           []id.RoomID

	profileConfigured bool
	avatarURLs        map[id.UserID]id.ContentURIString
	displayNames      map[id.UserID]string
	doublePuppet      bool
}

func newFakeMatrix() *fakeMatrix {
	return &fakeMatrix{
		uploads: make(map[string][]byte), downloads: make(map[id.ContentURIString][]byte),
		userPresence:          make(map[id.UserID]*mautrix.RespPresence),
		ghostPresence:         make(map[id.UserID]mautrix.ReqPresence),
		ghostPresenceErr:      make(map[id.UserID]error),
		ghostPresenceAttempts: make(map[id.UserID]int),
		avatarURLs:            make(map[id.UserID]id.ContentURIString),
		displayNames:          make(map[id.UserID]string),
		state:                 make(map[id.RoomID]map[string]json.RawMessage),
	}
}

func (m *fakeMatrix) enableProfiles(avatarURLs map[id.UserID]id.ContentURIString) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.profileConfigured = true
	for userID, avatarURL := range avatarURLs {
		m.avatarURLs[userID] = avatarURL
	}
}

func (m *fakeMatrix) setDoublePuppet(enabled bool) {
	m.mu.Lock()
	m.doublePuppet = enabled
	m.mu.Unlock()
}

func (m *fakeMatrix) avatarURL(userID id.UserID) id.ContentURIString {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.avatarURLs[userID]
}

func (m *fakeMatrix) setRedactFailures(count int) {
	m.mu.Lock()
	m.redactFailures = count
	m.mu.Unlock()
}

func (m *fakeMatrix) setUserIntentError(err error) {
	m.mu.Lock()
	m.userIntentErr = err
	m.mu.Unlock()
}

func (m *fakeMatrix) setUserPresence(userID id.UserID, presence event.Presence, status string) {
	m.mu.Lock()
	m.userPresence[userID] = &mautrix.RespPresence{Presence: presence, StatusMsg: status}
	m.mu.Unlock()
}

func (m *fakeMatrix) setGhostPresenceError(userID id.UserID, err error) {
	m.mu.Lock()
	if err == nil {
		delete(m.ghostPresenceErr, userID)
	} else {
		m.ghostPresenceErr[userID] = err
	}
	m.mu.Unlock()
}

func (m *fakeMatrix) ghostPresenceAttemptCount(userID id.UserID) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.ghostPresenceAttempts[userID]
}

func (m *fakeMatrix) snapshotGhostPresence() map[id.UserID]mautrix.ReqPresence {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make(map[id.UserID]mautrix.ReqPresence, len(m.ghostPresence))
	for userID, req := range m.ghostPresence {
		out[userID] = req
	}
	return out
}

func (m *fakeMatrix) Init(*bridgev2.Bridge)       {}
func (m *fakeMatrix) Start(context.Context) error { return nil }
func (m *fakeMatrix) PreStop()                    {}
func (m *fakeMatrix) Stop()                       {}

func (m *fakeMatrix) GetCapabilities() *bridgev2.MatrixCapabilities {
	return &bridgev2.MatrixCapabilities{}
}

func (m *fakeMatrix) FormatGhostMXID(userID networkid.UserID) id.UserID {
	if userID == "" {
		return ""
	}
	return id.UserID("@ghost_" + base64.RawURLEncoding.EncodeToString([]byte(userID)) + ":test")
}

func (m *fakeMatrix) ParseGhostMXID(userID id.UserID) (networkid.UserID, bool) {
	raw := string(userID)
	if !strings.HasPrefix(raw, "@ghost_") || !strings.HasSuffix(raw, ":test") {
		return "", false
	}
	decoded, err := base64.RawURLEncoding.DecodeString(strings.TrimSuffix(strings.TrimPrefix(raw, "@ghost_"), ":test"))
	if err != nil {
		return "", false
	}
	return networkid.UserID(decoded), true
}

func (m *fakeMatrix) GhostIntent(userID networkid.UserID) bridgev2.MatrixAPI {
	return &fakeIntent{matrix: m, mxid: m.FormatGhostMXID(userID)}
}

func (m *fakeMatrix) NewUserIntent(_ context.Context, userID id.UserID, token string) (bridgev2.MatrixAPI, string, error) {
	m.mu.Lock()
	userErr := m.userIntentErr
	dp := m.doublePuppet
	m.mu.Unlock()
	if userErr != nil {
		return nil, "", userErr
	}
	return &fakeIntent{matrix: m, mxid: userID, doublePuppet: dp}, token, nil
}

func (m *fakeMatrix) BotIntent() bridgev2.MatrixAPI {
	return &fakeIntent{matrix: m, mxid: id.UserID("@xmppbot:test")}
}

func (m *fakeMatrix) SendBridgeStatus(context.Context, *status.BridgeState) error { return nil }

func (m *fakeMatrix) SendMessageStatus(_ context.Context, status *bridgev2.MessageStatus, evt *bridgev2.MessageStatusEventInfo) {
	m.mu.Lock()
	defer m.mu.Unlock()
	rec := recordedMatrixStatus{Status: status.Status, Reason: status.ErrorReason, Message: status.Message}
	if evt != nil {
		rec.RoomID = evt.RoomID
		rec.SourceEventID = evt.SourceEventID
	}
	m.statuses = append(m.statuses, rec)
}

func (m *fakeMatrix) GenerateContentURI(_ context.Context, mediaID networkid.MediaID) (id.ContentURIString, error) {
	return id.ContentURIString("mxc://test/content/" + base64.RawURLEncoding.EncodeToString([]byte(mediaID))), nil
}

func (m *fakeMatrix) ParseContentURI(_ context.Context, uri id.ContentURIString) (networkid.MediaID, error) {
	const prefix = "mxc://test/content/"
	if !strings.HasPrefix(string(uri), prefix) {
		return networkid.MediaID(""), errors.New("unknown content URI")
	}
	decoded, err := base64.RawURLEncoding.DecodeString(strings.TrimPrefix(string(uri), prefix))
	return networkid.MediaID(decoded), err
}

func (m *fakeMatrix) GetPowerLevels(context.Context, id.RoomID) (*event.PowerLevelsEventContent, error) {
	return &event.PowerLevelsEventContent{UsersDefault: 0, EventsDefault: 0}, nil
}

func (m *fakeMatrix) GetMembers(_ context.Context, roomID id.RoomID) (map[id.UserID]*event.MemberEventContent, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make(map[id.UserID]*event.MemberEventContent)
	for userID, member := range m.members[roomID] {
		if member != nil {
			copied := *member
			out[userID] = &copied
		}
	}
	return out, nil
}

func (m *fakeMatrix) GetMemberInfo(_ context.Context, roomID id.RoomID, userID id.UserID) (*event.MemberEventContent, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if users := m.members[roomID]; users != nil {
		if member := users[userID]; member != nil {
			copy := *member
			return &copy, nil
		}
	}
	return nil, nil
}

func fakeStateKey(eventType event.Type, stateKey string) string {
	return eventType.Type + "\x00" + stateKey
}

func (m *fakeMatrix) putStateLocked(roomID id.RoomID, eventType event.Type, stateKey string, raw json.RawMessage) {
	if m.state == nil {
		m.state = make(map[id.RoomID]map[string]json.RawMessage)
	}
	if m.state[roomID] == nil {
		m.state[roomID] = make(map[string]json.RawMessage)
	}
	m.state[roomID][fakeStateKey(eventType, stateKey)] = append(json.RawMessage(nil), raw...)
}

func (m *fakeMatrix) GetStateEvent(_ context.Context, roomID id.RoomID, eventType event.Type, stateKey string) (*event.Event, error) {
	m.mu.Lock()
	raw, ok := m.state[roomID][fakeStateKey(eventType, stateKey)]
	raw = append(json.RawMessage(nil), raw...)
	m.mu.Unlock()
	if !ok {
		return nil, mautrix.MNotFound
	}
	key := stateKey
	evt := &event.Event{
		Type:     eventType,
		StateKey: &key,
		RoomID:   roomID,
		Content:  event.Content{VeryRaw: raw},
	}
	if _, known := event.TypeMap[eventType]; known {
		if err := evt.Content.ParseRaw(eventType); err != nil {
			return nil, err
		}
	}
	return evt, nil
}

func (m *fakeMatrix) BatchSend(context.Context, id.RoomID, *mautrix.ReqBeeperBatchSend, []*bridgev2.MatrixSendExtra) (*mautrix.RespBeeperBatchSend, error) {
	return nil, errors.New("batch send not supported")
}

func (m *fakeMatrix) GenerateDeterministicRoomID(key networkid.PortalKey) id.RoomID {
	return id.RoomID("!room_" + hashForTest(string(key.Receiver)+"\x00"+string(key.ID)) + ":test")
}

func (m *fakeMatrix) GenerateDeterministicEventID(roomID id.RoomID, key networkid.PortalKey, messageID networkid.MessageID, partID networkid.PartID) id.EventID {
	return id.EventID("$event_" + hashForTest(fmt.Sprintf("%s\x00%s\x00%s\x00%s\x00%s", roomID, key.Receiver, key.ID, messageID, partID)) + ":test")
}

func (m *fakeMatrix) GenerateReactionEventID(roomID id.RoomID, target *database.Message, sender networkid.UserID, emojiID networkid.EmojiID) id.EventID {
	return id.EventID("$reaction_" + hashForTest(fmt.Sprintf("%s\x00%s\x00%s\x00%s", roomID, target.ID, sender, emojiID)) + ":test")
}

func (m *fakeMatrix) ServerName() string { return "test" }

func (m *fakeMatrix) recordEvent(evt recordedMatrixEvent) {
	m.mu.Lock()
	m.events = append(m.events, evt)
	m.mu.Unlock()
}

func (m *fakeMatrix) snapshotEvents() []recordedMatrixEvent {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]recordedMatrixEvent(nil), m.events...)
}

func (m *fakeMatrix) snapshotCreatedRooms() []mautrix.ReqCreateRoom {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]mautrix.ReqCreateRoom(nil), m.createdRooms...)
}

func (m *fakeMatrix) snapshotInvites() []id.UserID {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]id.UserID(nil), m.invites...)
}

func (m *fakeMatrix) setCreateRoomError(err error) {
	m.mu.Lock()
	m.createRoomErr = err
	m.mu.Unlock()
}

func (m *fakeMatrix) snapshotStatuses() []recordedMatrixStatus {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]recordedMatrixStatus(nil), m.statuses...)
}

func (m *fakeMatrix) contentJSON(content *event.Content) json.RawMessage {
	if content == nil {
		return nil
	}
	raw, err := json.Marshal(content)
	if err != nil {
		raw, _ = json.Marshal(content.Raw)
	}
	return raw
}

type fakeIntent struct {
	matrix       *fakeMatrix
	mxid         id.UserID
	doublePuppet bool
}

func (i *fakeIntent) GetMXID() id.UserID   { return i.mxid }
func (i *fakeIntent) IsDoublePuppet() bool { return i.doublePuppet }

func (i *fakeIntent) GetProfileFor(_ context.Context, userID id.UserID) (*mautrix.RespUserProfile, error) {
	i.matrix.mu.Lock()
	defer i.matrix.mu.Unlock()
	if !i.matrix.profileConfigured {
		return nil, errors.New("profile not configured")
	}
	resp := &mautrix.RespUserProfile{DisplayName: i.matrix.displayNames[userID]}
	if raw := i.matrix.avatarURLs[userID]; raw != "" {
		parsed, err := id.ParseContentURI(string(raw))
		if err != nil {
			return nil, err
		}
		resp.AvatarURL = parsed
	}
	return resp, nil
}

func (i *fakeIntent) GetPresenceFor(_ context.Context, userID id.UserID) (*mautrix.RespPresence, error) {
	i.matrix.mu.Lock()
	defer i.matrix.mu.Unlock()
	resp := i.matrix.userPresence[userID]
	if resp == nil {
		return nil, errors.New("presence not configured")
	}
	copied := *resp
	return &copied, nil
}

func (i *fakeIntent) SetPresenceFor(_ context.Context, userID id.UserID, req mautrix.ReqPresence) error {
	i.matrix.mu.Lock()
	defer i.matrix.mu.Unlock()
	i.matrix.ghostPresenceAttempts[userID]++
	if err := i.matrix.ghostPresenceErr[userID]; err != nil {
		return err
	}
	i.matrix.ghostPresence[userID] = req
	return nil
}

func (i *fakeIntent) GetJoinedRooms(context.Context) ([]id.RoomID, error) {
	i.matrix.mu.Lock()
	defer i.matrix.mu.Unlock()
	return append([]id.RoomID(nil), i.matrix.joinedRooms...), nil
}

func (i *fakeIntent) nextEventID() id.EventID {
	i.matrix.mu.Lock()
	defer i.matrix.mu.Unlock()
	i.matrix.next++
	return id.EventID(fmt.Sprintf("$event%d:test", i.matrix.next))
}

func (i *fakeIntent) SendMessage(_ context.Context, roomID id.RoomID, eventType event.Type, content *event.Content, extra *bridgev2.MatrixSendExtra) (*mautrix.RespSendEvent, error) {
	if eventType == event.EventRedaction {
		i.matrix.mu.Lock()
		if i.matrix.redactFailures > 0 {
			i.matrix.redactFailures--
			i.matrix.mu.Unlock()
			return nil, errors.New("injected redaction failure")
		}
		i.matrix.mu.Unlock()
	}
	id := i.nextEventID()
	rec := recordedMatrixEvent{RoomID: roomID, Sender: i.mxid, Type: eventType, Content: i.matrix.contentJSON(content)}
	if extra != nil {
		rec.TxnID = extra.TransactionID
	}
	i.matrix.recordEvent(rec)
	return &mautrix.RespSendEvent{EventID: id}, nil
}

func (i *fakeIntent) SendState(_ context.Context, roomID id.RoomID, eventType event.Type, stateKey string, content *event.Content, _ time.Time) (*mautrix.RespSendEvent, error) {
	evtID := i.nextEventID()
	raw := i.matrix.contentJSON(content)
	i.matrix.recordEvent(recordedMatrixEvent{
		RoomID: roomID, Sender: i.mxid, Type: eventType, StateKey: stateKey, Content: raw,
	})
	i.matrix.mu.Lock()
	i.matrix.putStateLocked(roomID, eventType, stateKey, raw)
	if eventType == event.StateMember && stateKey != "" {
		var member event.MemberEventContent
		if content != nil {
			if parsed, ok := content.Parsed.(*event.MemberEventContent); ok && parsed != nil {
				member = *parsed
			} else if json.Unmarshal(raw, &member) != nil {
				member = event.MemberEventContent{}
			}
		}
		if i.matrix.members == nil {
			i.matrix.members = make(map[id.RoomID]map[id.UserID]*event.MemberEventContent)
		}
		if i.matrix.members[roomID] == nil {
			i.matrix.members[roomID] = make(map[id.UserID]*event.MemberEventContent)
		}
		i.matrix.members[roomID][id.UserID(stateKey)] = &member
	}
	i.matrix.mu.Unlock()
	return &mautrix.RespSendEvent{EventID: evtID}, nil
}

func (i *fakeIntent) MarkRead(context.Context, id.RoomID, id.EventID, time.Time) error { return nil }
func (i *fakeIntent) MarkUnread(context.Context, id.RoomID, bool) error                { return nil }
func (i *fakeIntent) MarkTyping(context.Context, id.RoomID, bridgev2.TypingType, time.Duration) error {
	return nil
}

func (i *fakeIntent) DownloadMedia(_ context.Context, uri id.ContentURIString, _ *event.EncryptedFileInfo) ([]byte, error) {
	i.matrix.mu.Lock()
	data, ok := i.matrix.downloads[uri]
	if !ok {
		data, ok = i.matrix.uploads[string(uri)]
	}
	i.matrix.mu.Unlock()
	if !ok {
		return nil, errors.New("download not found")
	}
	return append([]byte(nil), data...), nil
}

func (i *fakeIntent) DownloadMediaToFile(context.Context, id.ContentURIString, *event.EncryptedFileInfo, bool, func(*os.File) error) error {
	return errors.New("download not supported")
}

func (i *fakeIntent) UploadMedia(_ context.Context, _ id.RoomID, data []byte, fileName, _ string) (id.ContentURIString, *event.EncryptedFileInfo, error) {
	i.matrix.mu.Lock()
	i.matrix.next++
	uri := id.ContentURIString(fmt.Sprintf("mxc://test/upload%d", i.matrix.next))
	i.matrix.uploads[string(uri)] = append([]byte(nil), data...)
	i.matrix.mu.Unlock()
	return uri, nil, nil
}

func (i *fakeIntent) UploadMediaStream(context.Context, id.RoomID, int64, bool, bridgev2.FileStreamCallback) (id.ContentURIString, *event.EncryptedFileInfo, error) {
	return "", nil, errors.New("stream upload not supported")
}

func (i *fakeIntent) SetDisplayName(context.Context, string) error { return nil }
func (i *fakeIntent) SetAvatarURL(_ context.Context, uri id.ContentURIString) error {
	i.matrix.mu.Lock()
	i.matrix.avatarURLs[i.mxid] = uri
	i.matrix.mu.Unlock()
	return nil
}
func (i *fakeIntent) SetExtraProfileMeta(context.Context, any) error { return nil }
func (i *fakeIntent) SetProfile(context.Context, any) error          { return nil }
func (i *fakeIntent) DeleteRoom(_ context.Context, roomID id.RoomID, _ bool) error {
	i.matrix.mu.Lock()
	defer i.matrix.mu.Unlock()
	i.matrix.deleteAttempts++
	if i.matrix.failDeletes > 0 {
		i.matrix.failDeletes--
		return errors.New("injected room deletion failure")
	}
	i.matrix.deletedRooms = append(i.matrix.deletedRooms, roomID)
	return nil
}
func (i *fakeIntent) EnsureInvited(_ context.Context, roomID id.RoomID, userID id.UserID) error {
	i.matrix.mu.Lock()
	defer i.matrix.mu.Unlock()
	i.matrix.invites = append(i.matrix.invites, userID)
	if i.matrix.members == nil {
		i.matrix.members = make(map[id.RoomID]map[id.UserID]*event.MemberEventContent)
	}
	if i.matrix.members[roomID] == nil {
		i.matrix.members[roomID] = make(map[id.UserID]*event.MemberEventContent)
	}
	i.matrix.members[roomID][userID] = &event.MemberEventContent{Membership: event.MembershipInvite}
	return nil
}
func (i *fakeIntent) TagRoom(context.Context, id.RoomID, event.RoomTag, bool) error { return nil }
func (i *fakeIntent) MuteRoom(context.Context, id.RoomID, time.Time) error          { return nil }
func (i *fakeIntent) MarkAsDM(context.Context, id.RoomID, id.UserID) error          { return nil }
func (i *fakeIntent) MarkAsDone(context.Context, id.RoomID) error                   { return nil }

func (i *fakeIntent) CreateRoom(_ context.Context, req *mautrix.ReqCreateRoom) (id.RoomID, error) {
	i.matrix.mu.Lock()
	defer i.matrix.mu.Unlock()
	i.matrix.createdRooms = append(i.matrix.createdRooms, *req)
	if i.matrix.createRoomErr != nil {
		return "", i.matrix.createRoomErr
	}
	i.matrix.next++
	return id.RoomID(fmt.Sprintf("!created%d:test", i.matrix.next)), nil
}

func (i *fakeIntent) EnsureJoined(context.Context, id.RoomID, ...bridgev2.EnsureJoinedParams) error {
	return nil
}

func (i *fakeIntent) GetEvent(context.Context, id.RoomID, id.EventID) (*event.Event, error) {
	return nil, mautrix.MNotFound
}

func hashForTest(value string) string {
	sum := sha1.Sum([]byte(value))
	return hex.EncodeToString(sum[:12])
}

type noopCommands struct{}

func (noopCommands) Handle(context.Context, id.RoomID, id.EventID, *bridgev2.User, string, id.EventID) {
}

type testBridge struct {
	t         *testing.T
	bridge    *bridgev2.Bridge
	connector *Connector
	matrix    *fakeMatrix
	ctx       context.Context
}

func openBridgeTestDB(t *testing.T) *dbutil.Database {
	t.Helper()
	path := filepath.Join(t.TempDir(), "bridge.db")
	raw, err := sql.Open("sqlite", "file:"+path+"?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)")
	if err != nil {
		t.Fatal(err)
	}
	raw.SetMaxOpenConns(1)
	db, err := dbutil.NewWithDB(raw, "sqlite")
	if err != nil {
		_ = raw.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func newTestBridge(t *testing.T, modify func(*Config)) *testBridge {
	t.Helper()
	return newTestBridgeWithOptions(t, modify, nil)
}

func newTestBridgeWithOptions(t *testing.T, modify func(*Config), modifyBridge func(*bridgeconfig.BridgeConfig)) *testBridge {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	key, err := security.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	keyPath := filepath.Join(t.TempDir(), "xmpp.key")
	if err := os.WriteFile(keyPath, []byte(key), 0o600); err != nil {
		t.Fatal(err)
	}
	conn := &Connector{Config: Config{
		EncryptionKeyFile: keyPath,
		AllowRealJID:      true,
		AutoReceipts:      true,
		BackfillCount:     20,
		PendingTimeout:    Duration(2 * time.Second),
	}}
	if modify != nil {
		modify(&conn.Config)
	}
	m := newFakeMatrix()
	bridgeCfg := &bridgeconfig.BridgeConfig{CommandPrefix: "!xmpp", PortalEventBuffer: 0}
	if modifyBridge != nil {
		modifyBridge(bridgeCfg)
	}
	br := bridgev2.NewBridge(
		"test", openBridgeTestDB(t), zerolog.Nop(),
		bridgeCfg,
		m, conn, func(*bridgev2.Bridge) bridgev2.CommandProcessor { return noopCommands{} },
	)
	br.SetBackgroundCtx(ctx)
	if err := br.DB.Upgrade(ctx); err != nil {
		cancel()
		t.Fatalf("framework schema upgrade failed: %v", err)
	}
	// Retry behavior is exercised by the tests, but production backoff delays
	// are not part of what they verify. The delay calculations have dedicated
	// unit tests below. Install the seams before starting workers.
	conn.retryWait = func(ctx context.Context, _ time.Duration) error {
		if ctx != nil {
			return ctx.Err()
		}
		return nil
	}
	conn.cleanupDelay = func(int) time.Duration { return 0 }
	conn.rosterPresenceDelay = func(int) time.Duration { return time.Millisecond }
	if err := conn.Start(ctx); err != nil {
		cancel()
		t.Fatalf("connector Start failed: %v", err)
	}
	t.Cleanup(func() {
		cancel()
	})
	return &testBridge{t: t, bridge: br, connector: conn, matrix: m, ctx: ctx}
}

func (tb *testBridge) createLogin(mxid id.UserID, account string, password string, nick string) *XMPPClient {
	tb.t.Helper()
	user, err := tb.bridge.GetUserByMXID(tb.ctx, mxid)
	if err != nil {
		tb.t.Fatal(err)
	}
	jid, err := parseChatJID(account)
	if err != nil {
		tb.t.Fatal(err)
	}
	sealed, err := tb.connector.box.Seal([]byte(password), loginAAD(jid))
	if err != nil {
		tb.t.Fatal(err)
	}
	ul, err := user.NewLogin(tb.ctx, &database.UserLogin{
		ID:         networkid.UserLoginID(identity.AccountID(jid)),
		RemoteName: jid.String(),
		Metadata:   &UserLoginMetadata{Password: sealed, MUCNick: nick},
	}, nil)
	if err != nil {
		tb.t.Fatalf("NewLogin failed: %v", err)
	}
	client, ok := ul.Client.(*XMPPClient)
	if !ok {
		tb.t.Fatalf("login client = %T, want *XMPPClient", ul.Client)
	}
	return client
}

type testEngineDialer struct {
	mu   sync.Mutex
	conn *testEngineConnection
}

func (d *testEngineDialer) Dial(context.Context, identity.JID) (xmppconn.Connection, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.conn == nil || d.conn.isClosed() {
		return nil, errors.New("test connection is closed")
	}
	return d.conn, nil
}

type testEngineConnection struct {
	mu       sync.Mutex
	sent     []*xmppwire.Element
	inbound  chan *xmppwire.Element
	closed   chan struct{}
	closeOne sync.Once
	onSend   func(*xmppwire.Element)
}

func newTestEngineConnection() *testEngineConnection {
	return &testEngineConnection{closed: make(chan struct{}), inbound: make(chan *xmppwire.Element, 32)}
}

func (c *testEngineConnection) enqueue(el *xmppwire.Element) {
	select {
	case c.inbound <- el:
	case <-c.closed:
	}
}

func (c *testEngineConnection) setSendHook(hook func(*xmppwire.Element)) {
	c.mu.Lock()
	c.onSend = hook
	c.mu.Unlock()
}

func (c *testEngineConnection) Send(_ context.Context, stanza *xmppwire.Element) error {
	if c.isClosed() {
		return errors.New("connection is closed")
	}
	c.mu.Lock()
	c.sent = append(c.sent, stanza)
	hook := c.onSend
	c.mu.Unlock()
	if hook != nil {
		hook(stanza)
	}
	return nil
}

func (c *testEngineConnection) Next(ctx context.Context) (*xmppwire.Element, error) {
	select {
	case el := <-c.inbound:
		return el, nil
	case <-c.closed:
		return nil, io.EOF
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (c *testEngineConnection) Close() error {
	c.closeOne.Do(func() { close(c.closed) })
	return nil
}

func (c *testEngineConnection) isClosed() bool {
	select {
	case <-c.closed:
		return true
	default:
		return false
	}
}

func (c *testEngineConnection) snapshot() []*xmppwire.Element {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]*xmppwire.Element(nil), c.sent...)
}

func (tb *testBridge) replaceEngineWithTestConnection(client *XMPPClient) *testEngineConnection {
	tb.t.Helper()
	conn := newTestEngineConnection()
	client.setEngine(engine.New(engine.Config{
		Account: client.Account, AllowRealJID: tb.connector.Config.AllowRealJID,
		Presence: presence.Options{
			Show: tb.connector.Config.PresenceShow, Status: tb.connector.Config.PresenceStatus,
			Priority: tb.connector.Config.PresencePriority,
		},
		AutoReceipts: tb.connector.Config.AutoReceipts, OutboundTimeout: 2 * time.Second,
		MAMPageSize:      tb.connector.Config.BackfillCount,
		AllowHTTP:        tb.connector.Config.AllowHTTPAttachments,
		AllowPrivateHTTP: true,
		UploadService:    tb.connector.Config.UploadService,
	}, &testEngineDialer{conn: conn}, tb.connector.Store, client, zerolog.Nop()))
	tb.connector.applyPresenceToClient(tb.ctx, client)
	return conn
}
