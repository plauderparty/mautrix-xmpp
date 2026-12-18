package engine

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/xmppwire"
)

const (
	formRoomConfig = "http://jabber.org/protocol/muc#roomconfig"
	fieldRoomName  = "muc#roomconfig_roomname"
	fieldRoomDesc  = "muc#roomconfig_roomdesc"
	fieldPublic    = "muc#roomconfig_publicroom"
	fieldMembers   = "muc#roomconfig_membersonly"
	fieldModerated = "muc#roomconfig_moderatedroom"
	fieldInvites   = "muc#roomconfig_allowinvites"
	fieldWhois     = "muc#roomconfig_whois"
	fieldPersist   = "muc#roomconfig_persistentroom"
)

// RoomConfig describes the initial state of a newly created room. Only fields
// explicitly present in the server's form can be changed.
type RoomConfig struct {
	Name        string
	Description string
	Public      bool
	MembersOnly bool
	Moderated   bool
	AllowInvite bool
	WhoIs       string // "moderators" or "anyone"
}

// CreateMUC creates and configures a new room. It refuses to adopt an existing
// room and relies on the server's room-creation lock until configuration is
// committed. A failure never destroys a room that may already have occupants.
func (e *Engine) CreateMUC(ctx context.Context, room identity.JID, nick string, cfg RoomConfig) error {
	room = room.Bare()
	if room.IsZero() || room.Local == "" || nick == "" {
		return errors.New("MUC room and nick are required")
	}
	conn := e.connection()
	if conn == nil {
		return ErrNotConnected
	}
	if err := e.joinMUC(ctx, room, nick, ""); err != nil {
		return err
	}
	if !e.roomWasCreated(room) {
		_ = e.LeaveMUC(context.Background(), room)
		return errors.New("the room already existed; it was not adopted")
	}
	if err := e.configureNewRoom(ctx, room, cfg); err != nil {
		// Leaving preserves privacy; destroying the room could delete content
		// that arrived between creation and a failed configuration.
		_ = e.LeaveMUC(context.Background(), room)
		return err
	}
	return nil
}

func (e *Engine) configureNewRoom(ctx context.Context, room identity.JID, cfg RoomConfig) error {
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	form, err := e.getRoomConfigForm(ctx, room)
	if err != nil {
		return err
	}
	if form.Type != "form" || form.Field("FORM_TYPE") == nil || form.Value("FORM_TYPE") != formRoomConfig {
		return errors.New("room service returned an unexpected configuration form")
	}
	applyRoomConfig(form, cfg)
	if _, err := e.RequestIQ(ctx, xmppwire.BuildMUCOwnerSubmit(room.String(), randomID("muc-config"), form)); err != nil {
		return fmt.Errorf("submit room configuration: %w", err)
	}
	committed, err := e.getRoomConfigForm(ctx, room)
	if err != nil {
		return fmt.Errorf("verify room configuration: %w", err)
	}
	if !roomConfigMatches(committed, cfg) {
		return errors.New("room configuration did not match the requested privacy settings")
	}
	return nil
}

func (e *Engine) getRoomConfigForm(ctx context.Context, room identity.JID) (*xmppwire.DataForm, error) {
	resp, err := e.RequestIQ(ctx, xmppwire.BuildMUCOwnerGet(room.String(), randomID("muc-owner")))
	if err != nil {
		return nil, fmt.Errorf("request room configuration: %w", err)
	}
	query := resp.Child(xmppwire.NSMUCOwner, "query")
	if query == nil {
		return nil, errors.New("room configuration response has no owner query")
	}
	x := query.Child(xmppwire.NSDataForm, "x")
	form := xmppwire.ParseDataForm(x)
	if form == nil {
		return nil, errors.New("room configuration response has no data form")
	}
	return form, nil
}

func applyRoomConfig(form *xmppwire.DataForm, cfg RoomConfig) {
	if cfg.Name != "" {
		form.Set(fieldRoomName, cfg.Name)
	}
	if cfg.Description != "" {
		form.Set(fieldRoomDesc, cfg.Description)
	}
	form.Set(fieldPublic, bool01(cfg.Public))
	form.Set(fieldMembers, bool01(cfg.MembersOnly))
	form.Set(fieldModerated, bool01(cfg.Moderated))
	form.Set(fieldInvites, bool01(cfg.AllowInvite))
	form.Set(fieldPersist, "1")
	if cfg.WhoIs == "moderators" || cfg.WhoIs == "anyone" {
		form.Set(fieldWhois, cfg.WhoIs)
	}
}

func bool01(v bool) string {
	if v {
		return "1"
	}
	return "0"
}

func roomConfigMatches(form *xmppwire.DataForm, cfg RoomConfig) bool {
	checkBool := func(field string, want bool) bool {
		f := form.Field(field)
		if f == nil {
			// A service that does not expose a field cannot be asserted to
			// have applied it. Privacy conclusions require the field.
			return field != fieldPublic && field != fieldMembers
		}
		if len(f.Values) == 0 {
			return false
		}
		got, err := strconv.ParseBool(strings.TrimSpace(f.Values[0]))
		if err != nil {
			got = strings.TrimSpace(f.Values[0]) == "1"
		}
		return got == want
	}
	if !checkBool(fieldPublic, cfg.Public) || !checkBool(fieldMembers, cfg.MembersOnly) {
		return false
	}
	if cfg.WhoIs != "" && form.Field(fieldWhois) != nil && form.Value(fieldWhois) != cfg.WhoIs {
		return false
	}
	return true
}
