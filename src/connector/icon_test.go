package connector

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"image/png"
	"net/http"
	"sync"
	"testing"

	"github.com/rs/zerolog"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

type fakeNetworkIconStore struct {
	value   string
	present bool
	sets    int
}

func (f *fakeNetworkIconStore) GetWithError(_ context.Context, _ database.Key) (string, error) {
	if !f.present {
		return "", sql.ErrNoRows
	}
	return f.value, nil
}

func (f *fakeNetworkIconStore) SetWithError(_ context.Context, _ database.Key, value string) error {
	f.value = value
	f.present = true
	f.sets++
	return nil
}

func (f *fakeNetworkIconStore) putRecord(t *testing.T, record networkIconRecord) {
	t.Helper()
	raw, err := json.Marshal(record)
	if err != nil {
		t.Fatal(err)
	}
	f.value = string(raw)
	f.present = true
}

type fakeNetworkIconUploader struct {
	calls    int
	result   id.ContentURIString
	err      error
	gotRoom  id.RoomID
	gotFile  string
	gotMIME  string
	gotBytes []byte
}

func (f *fakeNetworkIconUploader) UploadMedia(_ context.Context, roomID id.RoomID, data []byte, fileName, mimeType string) (id.ContentURIString, *event.EncryptedFileInfo, error) {
	f.calls++
	f.gotRoom = roomID
	f.gotFile = fileName
	f.gotMIME = mimeType
	f.gotBytes = append([]byte(nil), data...)
	if f.err != nil {
		return "", nil, f.err
	}
	return f.result, nil, nil
}

func newTestNetworkIconSyncer(store *fakeNetworkIconStore, uploader *fakeNetworkIconUploader, listSpaces func(context.Context) ([]id.RoomID, error), setSpaceAvatar func(context.Context, id.RoomID, id.ContentURIString) error) *networkIconSyncer {
	if listSpaces == nil {
		listSpaces = func(context.Context) ([]id.RoomID, error) { return nil, nil }
	}
	if setSpaceAvatar == nil {
		setSpaceAvatar = func(context.Context, id.RoomID, id.ContentURIString) error { return nil }
	}
	return &networkIconSyncer{
		kv:             store,
		uploader:       uploader,
		listSpaces:     listSpaces,
		setSpaceAvatar: setSpaceAvatar,
		log:            zerolog.Nop(),
	}
}

func decodeNetworkIconRecord(t *testing.T, store *fakeNetworkIconStore) networkIconRecord {
	t.Helper()
	if !store.present {
		t.Fatal("network icon cache was not written")
	}
	var record networkIconRecord
	if err := json.Unmarshal([]byte(store.value), &record); err != nil {
		t.Fatalf("invalid cached network icon record: %v", err)
	}
	return record
}

func TestNetworkIconEmbeddedAssetIsPNG(t *testing.T) {
	parallelTest(t)
	if len(networkIconPNG) == 0 {
		t.Fatal("embedded network icon is empty")
	}
	if mime := http.DetectContentType(networkIconPNG); mime != networkIconMIMEType {
		t.Fatalf("embedded network icon MIME = %q, want %q", mime, networkIconMIMEType)
	}
	img, err := png.Decode(bytes.NewReader(networkIconPNG))
	if err != nil {
		t.Fatalf("embedded network icon is not a valid PNG: %v", err)
	}
	bounds := img.Bounds()
	if bounds.Dx() == 0 || bounds.Dx() != bounds.Dy() {
		t.Fatalf("embedded network icon is %dx%d, want a non-empty square", bounds.Dx(), bounds.Dy())
	}
}

func TestNetworkIconUploadsOnceAndReconcilesOnEveryStartup(t *testing.T) {
	parallelTest(t)
	store := &fakeNetworkIconStore{}
	uploader := &fakeNetworkIconUploader{result: "mxc://example.org/icon1"}
	var setCalls int
	var setRoom id.RoomID
	var setIcon id.ContentURIString
	syncer := newTestNetworkIconSyncer(
		store,
		uploader,
		func(context.Context) ([]id.RoomID, error) {
			return []id.RoomID{"!space:example.org"}, nil
		},
		func(_ context.Context, roomID id.RoomID, icon id.ContentURIString) error {
			setCalls++
			setRoom = roomID
			setIcon = icon
			return nil
		},
	)

	icon := syncer.syncNetworkIcon(context.Background(), networkIconPNG)
	if icon != uploader.result {
		t.Fatalf("icon = %q, want %q", icon, uploader.result)
	}
	if uploader.calls != 1 {
		t.Fatalf("upload calls = %d, want 1", uploader.calls)
	}
	if uploader.gotRoom != "" {
		t.Fatalf("upload room = %q, want empty for unencrypted media", uploader.gotRoom)
	}
	if uploader.gotFile != "xmpp.png" || uploader.gotMIME != "image/png" {
		t.Fatalf("upload metadata = %q / %q", uploader.gotFile, uploader.gotMIME)
	}
	if !bytes.Equal(uploader.gotBytes, networkIconPNG) {
		t.Fatal("uploaded bytes differ from embedded icon")
	}
	if setCalls != 1 || setRoom != "!space:example.org" || setIcon != icon {
		t.Fatalf("space avatar updates = %d (%q -> %q)", setCalls, setRoom, setIcon)
	}
	record := decodeNetworkIconRecord(t, store)
	if record.SourceHash != hashNetworkIcon(networkIconPNG) || record.MXC != icon {
		t.Fatalf("unexpected cached record: %#v", record)
	}

	setsBefore := store.sets
	if again := syncer.syncNetworkIcon(context.Background(), networkIconPNG); again != icon {
		t.Fatalf("cached icon = %q, want %q", again, icon)
	}
	if uploader.calls != 1 {
		t.Fatalf("upload calls after cache hit = %d, want 1", uploader.calls)
	}
	if setCalls != 2 {
		t.Fatalf("space avatar updates on next startup = %d, want 2", setCalls)
	}
	if store.sets != setsBefore {
		t.Fatalf("cache writes on unchanged startup = %d, want 0", store.sets-setsBefore)
	}

	connector := &Connector{}
	connector.networkIcon.set(icon)
	if got := connector.GetName().NetworkIcon; got != icon {
		t.Fatalf("GetName().NetworkIcon = %q, want %q", got, icon)
	}
}

func TestNetworkIconReconcilesManagedBotAvatarOnEveryStartup(t *testing.T) {
	parallelTest(t)
	store := &fakeNetworkIconStore{}
	uploader := &fakeNetworkIconUploader{result: "mxc://example.org/icon1"}
	var setCalls int
	var setURI id.ContentURIString
	syncer := newTestNetworkIconSyncer(store, uploader, nil, nil)
	syncer.setBotAvatar = func(_ context.Context, icon id.ContentURIString) error {
		setCalls++
		setURI = icon
		return nil
	}

	icon := syncer.syncNetworkIcon(context.Background(), networkIconPNG)
	if icon != uploader.result {
		t.Fatalf("icon = %q, want %q", icon, uploader.result)
	}
	if setCalls != 1 || setURI != icon {
		t.Fatalf("bot avatar updates = %d (%q), want 1 with %q", setCalls, setURI, icon)
	}

	setsBefore := store.sets
	if again := syncer.syncNetworkIcon(context.Background(), networkIconPNG); again != icon {
		t.Fatalf("cached icon = %q, want %q", again, icon)
	}
	if uploader.calls != 1 || setCalls != 2 {
		t.Fatalf("next startup performed %d uploads and %d bot updates, want 1 and 2", uploader.calls, setCalls)
	}
	if store.sets != setsBefore {
		t.Fatalf("cache writes on unchanged startup = %d, want 0", store.sets-setsBefore)
	}
}

func TestNetworkIconRepairsOldSyncedMarkers(t *testing.T) {
	parallelTest(t)
	data := []byte("unchanged icon")
	store := &fakeNetworkIconStore{}
	raw, err := json.Marshal(map[string]any{
		"source_hash":    hashNetworkIcon(data),
		"mxc":            "mxc://example.org/cached",
		"spaces_synced":  true,
		"bot_avatar_mxc": "mxc://example.org/cached",
	})
	if err != nil {
		t.Fatal(err)
	}
	store.value = string(raw)
	store.present = true
	uploader := &fakeNetworkIconUploader{result: "mxc://example.org/new"}
	var botCalls int
	var botURI id.ContentURIString
	var spaceCalls int
	var spaceURI id.ContentURIString
	syncer := newTestNetworkIconSyncer(
		store,
		uploader,
		func(context.Context) ([]id.RoomID, error) {
			return []id.RoomID{"!space:example.org"}, nil
		},
		func(_ context.Context, _ id.RoomID, icon id.ContentURIString) error {
			spaceCalls++
			spaceURI = icon
			return nil
		},
	)
	syncer.setBotAvatar = func(_ context.Context, icon id.ContentURIString) error {
		botCalls++
		botURI = icon
		return nil
	}

	if icon := syncer.syncNetworkIcon(context.Background(), data); icon != "mxc://example.org/cached" {
		t.Fatalf("icon = %q, want cached URI", icon)
	}
	if uploader.calls != 0 {
		t.Fatalf("cache hit re-uploaded icon %d times", uploader.calls)
	}
	if botCalls != 1 || botURI != "mxc://example.org/cached" {
		t.Fatalf("bot avatar updates = %d (%q), want cached icon", botCalls, botURI)
	}
	if spaceCalls != 1 || spaceURI != "mxc://example.org/cached" {
		t.Fatalf("space avatar updates = %d (%q), want cached icon", spaceCalls, spaceURI)
	}
}

func TestNetworkIconUpdatesManagedBotAvatarWhenContentChanges(t *testing.T) {
	parallelTest(t)
	store := &fakeNetworkIconStore{}
	uploader := &fakeNetworkIconUploader{result: "mxc://example.org/icon1"}
	var setURIs []id.ContentURIString
	syncer := newTestNetworkIconSyncer(store, uploader, nil, nil)
	syncer.setBotAvatar = func(_ context.Context, icon id.ContentURIString) error {
		setURIs = append(setURIs, icon)
		return nil
	}

	syncer.syncNetworkIcon(context.Background(), []byte("version one"))
	uploader.result = "mxc://example.org/icon2"
	if icon := syncer.syncNetworkIcon(context.Background(), []byte("version two")); icon != uploader.result {
		t.Fatalf("updated icon = %q, want %q", icon, uploader.result)
	}
	if len(setURIs) != 2 || setURIs[0] != "mxc://example.org/icon1" || setURIs[1] != "mxc://example.org/icon2" {
		t.Fatalf("bot avatar updates = %v, want both icon versions", setURIs)
	}
}

func TestNetworkIconBotAvatarFailureRetriesWithoutReuploading(t *testing.T) {
	parallelTest(t)
	store := &fakeNetworkIconStore{}
	uploader := &fakeNetworkIconUploader{result: "mxc://example.org/icon"}
	setErr := errors.New("profile service unavailable")
	var setCalls int
	var spaceCalls int
	syncer := newTestNetworkIconSyncer(
		store,
		uploader,
		func(context.Context) ([]id.RoomID, error) { return []id.RoomID{"!space:example.org"}, nil },
		func(context.Context, id.RoomID, id.ContentURIString) error {
			spaceCalls++
			return nil
		},
	)
	syncer.setBotAvatar = func(context.Context, id.ContentURIString) error {
		setCalls++
		return setErr
	}

	syncer.syncNetworkIcon(context.Background(), []byte("icon"))
	if setCalls != 1 || spaceCalls != 1 {
		t.Fatalf("first sync bot updates=%d space updates=%d, want 1 and 1", setCalls, spaceCalls)
	}

	setErr = nil
	syncer.syncNetworkIcon(context.Background(), []byte("icon"))
	if setCalls != 2 || uploader.calls != 1 || spaceCalls != 2 {
		t.Fatalf("retry bot updates=%d uploads=%d space updates=%d, want 2, 1 and 2", setCalls, uploader.calls, spaceCalls)
	}
}

func TestNetworkIconDoesNotOverwriteExplicitBotAvatar(t *testing.T) {
	parallelTest(t)
	data := []byte("unchanged icon")
	store := &fakeNetworkIconStore{}
	store.putRecord(t, networkIconRecord{
		SourceHash: hashNetworkIcon(data),
		MXC:        "mxc://example.org/icon",
	})
	uploader := &fakeNetworkIconUploader{result: "mxc://example.org/new"}
	syncer := newTestNetworkIconSyncer(store, uploader, nil, nil)

	syncer.syncNetworkIcon(context.Background(), data)
	if uploader.calls != 0 {
		t.Fatalf("explicit avatar configuration re-uploaded icon %d times", uploader.calls)
	}

	var setURI id.ContentURIString
	syncer.setBotAvatar = func(_ context.Context, icon id.ContentURIString) error {
		setURI = icon
		return nil
	}
	syncer.syncNetworkIcon(context.Background(), data)
	if setURI != "mxc://example.org/icon" {
		t.Fatalf("returning to automatic avatar set %q, want %q", setURI, "mxc://example.org/icon")
	}
}

func TestNetworkIconReusesPrepopulatedCache(t *testing.T) {
	parallelTest(t)
	data := []byte("unchanged icon")
	store := &fakeNetworkIconStore{}
	store.putRecord(t, networkIconRecord{
		SourceHash: hashNetworkIcon(data),
		MXC:        "mxc://example.org/cached",
	})
	uploader := &fakeNetworkIconUploader{result: "mxc://example.org/new"}
	var setCalls int
	syncer := newTestNetworkIconSyncer(
		store,
		uploader,
		func(context.Context) ([]id.RoomID, error) {
			return []id.RoomID{"!space:example.org"}, nil
		},
		func(context.Context, id.RoomID, id.ContentURIString) error {
			setCalls++
			return nil
		},
	)
	if icon := syncer.syncNetworkIcon(context.Background(), data); icon != "mxc://example.org/cached" {
		t.Fatalf("icon = %q, want cached URI", icon)
	}
	if uploader.calls != 0 || setCalls != 1 {
		t.Fatalf("cache hit performed %d uploads and %d space updates, want 0 and 1", uploader.calls, setCalls)
	}
}

func TestNetworkIconReuploadsWhenContentChanges(t *testing.T) {
	parallelTest(t)
	data1 := []byte("icon version 1")
	data2 := []byte("icon version 2")
	store := &fakeNetworkIconStore{}
	uploader := &fakeNetworkIconUploader{result: "mxc://example.org/icon1"}
	var currentRooms []id.RoomID
	var setCalls []id.RoomID
	var setIcons []id.ContentURIString
	syncer := newTestNetworkIconSyncer(
		store,
		uploader,
		func(context.Context) ([]id.RoomID, error) { return currentRooms, nil },
		func(_ context.Context, roomID id.RoomID, icon id.ContentURIString) error {
			setCalls = append(setCalls, roomID)
			setIcons = append(setIcons, icon)
			return nil
		},
	)

	if icon := syncer.syncNetworkIcon(context.Background(), data1); icon != "mxc://example.org/icon1" {
		t.Fatalf("first icon = %q", icon)
	}

	uploader.result = "mxc://example.org/icon2"
	currentRooms = []id.RoomID{"!one:example.org", "!two:example.org"}
	setCalls = nil
	setIcons = nil
	if icon := syncer.syncNetworkIcon(context.Background(), data2); icon != "mxc://example.org/icon2" {
		t.Fatalf("second icon = %q", icon)
	}
	if uploader.calls != 2 {
		t.Fatalf("upload calls after change = %d, want 2", uploader.calls)
	}
	if len(setCalls) != 2 || setCalls[0] != "!one:example.org" || setCalls[1] != "!two:example.org" {
		t.Fatalf("updated rooms = %v, want both spaces", setCalls)
	}
	for i, icon := range setIcons {
		if icon != "mxc://example.org/icon2" {
			t.Fatalf("updated room %d icon = %q", i, icon)
		}
	}
	record := decodeNetworkIconRecord(t, store)
	if record.SourceHash != hashNetworkIcon(data2) || record.MXC != "mxc://example.org/icon2" {
		t.Fatalf("unexpected record after change: %#v", record)
	}

	setCalls = nil
	if icon := syncer.syncNetworkIcon(context.Background(), data2); icon != "mxc://example.org/icon2" {
		t.Fatalf("repeat icon = %q", icon)
	}
	if uploader.calls != 2 || len(setCalls) != 2 {
		t.Fatalf("repeat performed %d uploads and %d space updates", uploader.calls-1, len(setCalls))
	}
}

func TestNetworkIconUploadFailureIsNonFatal(t *testing.T) {
	parallelTest(t)
	t.Run("no cached icon", func(t *testing.T) {
		store := &fakeNetworkIconStore{}
		uploader := &fakeNetworkIconUploader{err: errors.New("homeserver unavailable")}
		var setCalls int
		syncer := newTestNetworkIconSyncer(
			store,
			uploader,
			nil,
			func(context.Context, id.RoomID, id.ContentURIString) error {
				setCalls++
				return nil
			},
		)
		if icon := syncer.syncNetworkIcon(context.Background(), []byte("x")); icon != "" {
			t.Fatalf("icon = %q, want empty", icon)
		}
		if uploader.calls != 1 || setCalls != 0 || store.present {
			t.Fatalf("upload calls=%d set calls=%d cache present=%v", uploader.calls, setCalls, store.present)
		}
	})

	t.Run("previous cached icon remains available", func(t *testing.T) {
		store := &fakeNetworkIconStore{}
		store.putRecord(t, networkIconRecord{
			SourceHash: hashNetworkIcon([]byte("old")),
			MXC:        "mxc://example.org/old",
		})
		rawBefore := store.value
		uploader := &fakeNetworkIconUploader{err: errors.New("homeserver unavailable")}
		var setCalls int
		var setIcon id.ContentURIString
		syncer := newTestNetworkIconSyncer(
			store,
			uploader,
			func(context.Context) ([]id.RoomID, error) {
				return []id.RoomID{"!space:example.org"}, nil
			},
			func(_ context.Context, _ id.RoomID, icon id.ContentURIString) error {
				setCalls++
				setIcon = icon
				return nil
			},
		)
		if icon := syncer.syncNetworkIcon(context.Background(), []byte("new")); icon != "mxc://example.org/old" {
			t.Fatalf("icon = %q, want cached fallback", icon)
		}
		if uploader.calls != 1 || setCalls != 1 || setIcon != "mxc://example.org/old" || store.value != rawBefore {
			t.Fatalf("upload calls=%d set calls=%d icon=%q cache changed=%v", uploader.calls, setCalls, setIcon, store.value != rawBefore)
		}
	})
}

func TestNetworkIconRejectsInvalidUploadURI(t *testing.T) {
	parallelTest(t)
	for _, result := range []id.ContentURIString{"", "https://example.org/icon.png", "mxc://example.org"} {
		t.Run(string(result), func(t *testing.T) {
			store := &fakeNetworkIconStore{}
			uploader := &fakeNetworkIconUploader{result: result}
			var setCalls int
			syncer := newTestNetworkIconSyncer(
				store,
				uploader,
				nil,
				func(context.Context, id.RoomID, id.ContentURIString) error {
					setCalls++
					return nil
				},
			)
			if icon := syncer.syncNetworkIcon(context.Background(), []byte("x")); icon != "" {
				t.Fatalf("icon = %q, want empty", icon)
			}
			if store.present || setCalls != 0 {
				t.Fatalf("invalid upload was cached or synced to spaces")
			}
		})
	}
}

func TestNetworkIconReplacesCorruptCache(t *testing.T) {
	parallelTest(t)
	store := &fakeNetworkIconStore{value: "not-json", present: true}
	uploader := &fakeNetworkIconUploader{result: "mxc://example.org/recovered"}
	syncer := newTestNetworkIconSyncer(store, uploader, nil, nil)
	if icon := syncer.syncNetworkIcon(context.Background(), []byte("x")); icon != "mxc://example.org/recovered" {
		t.Fatalf("icon = %q", icon)
	}
	if uploader.calls != 1 {
		t.Fatalf("upload calls = %d, want 1", uploader.calls)
	}
	record := decodeNetworkIconRecord(t, store)
	if record.MXC != "mxc://example.org/recovered" {
		t.Fatalf("unexpected recovered record: %#v", record)
	}
}

func TestNetworkIconSpaceSyncRetriesPartialFailure(t *testing.T) {
	parallelTest(t)
	store := &fakeNetworkIconStore{}
	uploader := &fakeNetworkIconUploader{result: "mxc://example.org/icon"}
	rooms := []id.RoomID{"!a:example.org", "!b:example.org"}
	failSecond := true
	setCounts := make(map[id.RoomID]int)
	syncer := newTestNetworkIconSyncer(
		store,
		uploader,
		func(context.Context) ([]id.RoomID, error) { return rooms, nil },
		func(_ context.Context, roomID id.RoomID, _ id.ContentURIString) error {
			setCounts[roomID]++
			if roomID == rooms[1] && failSecond {
				return errors.New("temporary homeserver error")
			}
			return nil
		},
	)

	if icon := syncer.syncNetworkIcon(context.Background(), []byte("x")); icon != "mxc://example.org/icon" {
		t.Fatalf("icon = %q", icon)
	}
	if setCounts[rooms[0]] != 1 || setCounts[rooms[1]] != 1 {
		t.Fatalf("first sync calls = %v", setCounts)
	}

	failSecond = false
	if icon := syncer.syncNetworkIcon(context.Background(), []byte("x")); icon != "mxc://example.org/icon" {
		t.Fatalf("retry icon = %q", icon)
	}
	if uploader.calls != 1 {
		t.Fatalf("retry re-uploaded icon: calls = %d", uploader.calls)
	}
	if setCounts[rooms[0]] != 2 || setCounts[rooms[1]] != 2 {
		t.Fatalf("retry sync calls = %v", setCounts)
	}
}

func TestNetworkIconSpaceListFailureRetries(t *testing.T) {
	parallelTest(t)
	store := &fakeNetworkIconStore{}
	uploader := &fakeNetworkIconUploader{result: "mxc://example.org/icon"}
	failList := true
	var setCalls int
	syncer := newTestNetworkIconSyncer(
		store,
		uploader,
		func(context.Context) ([]id.RoomID, error) {
			if failList {
				return nil, errors.New("database error")
			}
			return []id.RoomID{"!space:example.org"}, nil
		},
		func(context.Context, id.RoomID, id.ContentURIString) error {
			setCalls++
			return nil
		},
	)

	if icon := syncer.syncNetworkIcon(context.Background(), []byte("x")); icon != "mxc://example.org/icon" {
		t.Fatalf("icon = %q", icon)
	}
	if setCalls != 0 {
		t.Fatalf("space updates after list failure = %d", setCalls)
	}

	failList = false
	if icon := syncer.syncNetworkIcon(context.Background(), []byte("x")); icon != "mxc://example.org/icon" {
		t.Fatalf("retry icon = %q", icon)
	}
	if uploader.calls != 1 || setCalls != 1 {
		t.Fatalf("retry uploads=%d updates=%d, want 1 and 1", uploader.calls, setCalls)
	}
}

type fakeAvatarStateMatrix struct {
	*fakeMatrix
	event *event.Event
	err   error
}

func (m *fakeAvatarStateMatrix) GetStateEvent(context.Context, id.RoomID, event.Type, string) (*event.Event, error) {
	return m.event, m.err
}

func TestNetworkIconChecksCurrentSpaceAvatarBeforeUpdating(t *testing.T) {
	parallelTest(t)
	icon := id.ContentURIString("mxc://example.org/icon")
	raw, err := json.Marshal(event.RoomAvatarEventContent{URL: icon})
	if err != nil {
		t.Fatal(err)
	}
	matrix := &fakeAvatarStateMatrix{
		fakeMatrix: newFakeMatrix(),
		event: &event.Event{
			Type:     event.StateRoomAvatar,
			StateKey: new(""),
			Content:  event.Content{VeryRaw: raw},
		},
	}
	connector := &Connector{br: &bridgev2.Bridge{Matrix: matrix}}
	if !connector.roomHasNetworkIcon(context.Background(), "!space:example.org", icon) {
		t.Fatal("matching room avatar was not detected")
	}
	if connector.roomHasNetworkIcon(context.Background(), "!space:example.org", "mxc://example.org/other") {
		t.Fatal("different room avatar was treated as matching")
	}

	matrix.event = nil
	if connector.roomHasNetworkIcon(context.Background(), "!space:example.org", icon) {
		t.Fatal("missing room avatar was treated as matching")
	}

	matrix.event = &event.Event{
		Type:     event.StateRoomAvatar,
		StateKey: new(""),
		Content:  event.Content{VeryRaw: raw},
	}
	matrix.err = errors.New("state lookup failed")
	if connector.roomHasNetworkIcon(context.Background(), "!space:example.org", icon) {
		t.Fatal("failed room avatar lookup was treated as matching")
	}
}

func TestNetworkIconCacheConcurrentAccess(t *testing.T) {
	parallelTest(t)
	var connector Connector
	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 100 {
				_ = connector.GetName().NetworkIcon
			}
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := range 100 {
			if i%2 == 0 {
				connector.networkIcon.set("mxc://example.org/a")
			} else {
				connector.networkIcon.set("mxc://example.org/b")
			}
		}
	}()
	wg.Wait()
}
