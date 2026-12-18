package connector

import (
	"context"
	"crypto/sha256"
	"database/sql"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/rs/zerolog"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

//go:embed assets/xmpp.png
var networkIconPNG []byte

const (
	networkIconFileName = "xmpp.png"
	networkIconMIMEType = "image/png"
)

const networkIconKVKey database.Key = "xmpp_network_icon_v1"

type networkIconCache struct {
	mu  sync.RWMutex
	uri id.ContentURIString
}

func (c *networkIconCache) get() id.ContentURIString {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.uri
}

func (c *networkIconCache) set(uri id.ContentURIString) {
	c.mu.Lock()
	c.uri = uri
	c.mu.Unlock()
}

type networkIconRecord struct {
	SourceHash string              `json:"source_hash"`
	MXC        id.ContentURIString `json:"mxc"`
}

type networkIconUploader interface {
	UploadMedia(ctx context.Context, roomID id.RoomID, data []byte, fileName, mimeType string) (url id.ContentURIString, file *event.EncryptedFileInfo, err error)
}

type networkIconKV interface {
	GetWithError(ctx context.Context, key database.Key) (string, error)
	SetWithError(ctx context.Context, key database.Key, value string) error
}

type networkIconSyncer struct {
	kv         networkIconKV
	uploader   networkIconUploader
	listSpaces func(context.Context) ([]id.RoomID, error)
	// setBotAvatar is non-nil only when the bridge configuration delegates the
	// bot avatar to the network icon (an empty appservice.bot.avatar value).
	setBotAvatar   func(context.Context, id.ContentURIString) error
	setSpaceAvatar func(context.Context, id.RoomID, id.ContentURIString) error
	log            zerolog.Logger
}

func hashNetworkIcon(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func validNetworkIcon(uri id.ContentURIString) bool {
	if uri == "" {
		return false
	}
	_, err := uri.Parse()
	return err == nil
}

// syncNetworkIcon uploads the embedded icon when its content hash changes and
// returns the cached mxc URI otherwise. The icon is reconciled against the bot
// profile and personal spaces on every call: the database only caches the
// upload, not whether Matrix still has the avatar applied. This repairs profile
// or room state that was changed outside the bridge and spaces created after a
// previous startup.
func (s *networkIconSyncer) syncNetworkIcon(ctx context.Context, data []byte) id.ContentURIString {
	sourceHash := hashNetworkIcon(data)
	record := s.loadRecord(ctx)
	if record.SourceHash != sourceHash || !validNetworkIcon(record.MXC) {
		uploaded, err := s.upload(ctx, data)
		if err != nil {
			if !validNetworkIcon(record.MXC) {
				s.log.Warn().Err(err).Msg("Failed to upload network icon; spaces will have no icon")
				return ""
			}
			s.log.Warn().Err(err).Msg("Failed to upload network icon; keeping previous icon")
		} else {
			record = networkIconRecord{SourceHash: sourceHash, MXC: uploaded}
			s.log.Info().Str("mxc", string(uploaded)).Msg("Uploaded network icon")
			s.saveRecord(ctx, record)
		}
	}
	if !validNetworkIcon(record.MXC) {
		return ""
	}
	if s.setBotAvatar != nil {
		if err := s.setBotAvatar(ctx, record.MXC); err != nil {
			s.log.Warn().Err(err).Str("mxc", string(record.MXC)).Msg("Failed to update bridge bot avatar from network icon")
		} else {
			s.log.Info().Str("mxc", string(record.MXC)).Msg("Updated bridge bot avatar from network icon")
		}
	}
	s.syncSpaces(ctx, record.MXC)
	return record.MXC
}

func (s *networkIconSyncer) upload(ctx context.Context, data []byte) (id.ContentURIString, error) {
	if len(data) == 0 {
		return "", errors.New("embedded network icon is empty")
	}
	// A room ID of "" keeps the upload unencrypted, matching how bridgev2
	// uploads its own ghost avatars and allowing the URI to be used as room
	// state.
	uri, _, err := s.uploader.UploadMedia(ctx, "", data, networkIconFileName, networkIconMIMEType)
	if err != nil {
		return "", fmt.Errorf("upload network icon: %w", err)
	}
	if !validNetworkIcon(uri) {
		return "", fmt.Errorf("matrix upload returned invalid icon URI %q", uri)
	}
	return uri, nil
}

func (s *networkIconSyncer) loadRecord(ctx context.Context) networkIconRecord {
	raw, err := s.kv.GetWithError(ctx, networkIconKVKey)
	if errors.Is(err, sql.ErrNoRows) {
		return networkIconRecord{}
	}
	if err != nil {
		s.log.Warn().Err(err).Msg("Failed to load network icon cache")
		return networkIconRecord{}
	}
	var record networkIconRecord
	if err := json.Unmarshal([]byte(raw), &record); err != nil {
		s.log.Warn().Err(err).Msg("Ignoring invalid network icon cache")
		return networkIconRecord{}
	}
	return record
}

func (s *networkIconSyncer) saveRecord(ctx context.Context, record networkIconRecord) {
	raw, err := json.Marshal(record)
	if err != nil {
		s.log.Warn().Err(err).Msg("Failed to encode network icon cache")
		return
	}
	if err := s.kv.SetWithError(ctx, networkIconKVKey, string(raw)); err != nil {
		s.log.Warn().Err(err).Msg("Failed to save network icon cache")
	}
}

func (s *networkIconSyncer) syncSpaces(ctx context.Context, icon id.ContentURIString) {
	rooms, err := s.listSpaces(ctx)
	if err != nil {
		s.log.Warn().Err(err).Msg("Failed to list personal spaces for network icon update")
		return
	}
	for _, roomID := range rooms {
		if err := s.setSpaceAvatar(ctx, roomID, icon); err != nil {
			s.log.Warn().Err(err).Stringer("space_room_id", roomID).Msg("Failed to update network icon on personal space")
		}
	}
	if len(rooms) > 0 {
		s.log.Debug().Int("space_count", len(rooms)).Msg("Updated network icon on personal spaces")
	}
}

func (c *Connector) ensureNetworkIcon(ctx context.Context) {
	if c.br == nil || c.br.Bot == nil || c.br.DB == nil || c.br.DB.KV == nil {
		return
	}
	syncer := networkIconSyncer{
		kv:             c.br.DB.KV,
		uploader:       c.br.Bot,
		listSpaces:     c.listNetworkIconSpaces,
		setSpaceAvatar: c.setNetworkIconOnSpace,
		log:            c.br.Log.With().Str("component", "network_icon").Logger(),
	}
	if c.manageBotAvatar {
		syncer.setBotAvatar = c.br.Bot.SetAvatarURL
	}
	c.networkIcon.set(syncer.syncNetworkIcon(ctx, networkIconPNG))
}

func (c *Connector) listNetworkIconSpaces(ctx context.Context) ([]id.RoomID, error) {
	userIDs, err := c.br.DB.UserLogin.GetAllUserIDsWithLogins(ctx)
	if err != nil {
		return nil, fmt.Errorf("list users with logins: %w", err)
	}
	var rooms []id.RoomID
	for _, userID := range userIDs {
		logins, err := c.br.DB.UserLogin.GetAllForUser(ctx, userID)
		if err != nil {
			return nil, fmt.Errorf("list logins for %s: %w", userID, err)
		}
		for _, login := range logins {
			if login.SpaceRoom != "" {
				rooms = append(rooms, login.SpaceRoom)
			}
		}
	}
	return rooms, nil
}

func (c *Connector) roomHasNetworkIcon(ctx context.Context, roomID id.RoomID, icon id.ContentURIString) bool {
	getter, ok := c.br.Matrix.(bridgev2.MatrixConnectorWithArbitraryRoomState)
	if !ok {
		return false
	}
	evt, err := getter.GetStateEvent(ctx, roomID, event.StateRoomAvatar, "")
	if err != nil || evt == nil {
		return false
	}
	content, ok := evt.Content.Parsed.(*event.RoomAvatarEventContent)
	if !ok {
		if err := evt.Content.ParseRaw(event.StateRoomAvatar); err != nil {
			return false
		}
		content, ok = evt.Content.Parsed.(*event.RoomAvatarEventContent)
	}
	return ok && content.URL == icon
}

func (c *Connector) setNetworkIconOnSpace(ctx context.Context, roomID id.RoomID, icon id.ContentURIString) error {
	if c.br == nil || c.br.Bot == nil {
		return errors.New("bridge is not initialized")
	}
	if c.roomHasNetworkIcon(ctx, roomID, icon) {
		return nil
	}
	_, err := c.br.Bot.SendState(ctx, roomID, event.StateRoomAvatar, "", &event.Content{
		Parsed: &event.RoomAvatarEventContent{URL: icon},
	}, time.Now())
	return err
}

// applyNetworkIconToSpace ensures a newly created or newly loaded personal
// space uses the uploaded network icon. bridgev2 captures the network icon
// before this connector finishes uploading it, so room creation alone is not
// sufficient.
func (c *Connector) applyNetworkIconToSpace(ctx context.Context, roomID id.RoomID) error {
	icon := c.networkIcon.get()
	if roomID == "" || !validNetworkIcon(icon) {
		return nil
	}
	return c.setNetworkIconOnSpace(ctx, roomID, icon)
}
