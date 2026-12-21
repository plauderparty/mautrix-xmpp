package connector

import (
	"context"
	"errors"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/rs/zerolog"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/bridgev2/simplevent"
	"maunium.net/go/mautrix/event"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/connector/i18n"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/engine"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/groups"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/messaging"
)

var (
	_ engine.GroupSink   = (*XMPPClient)(nil)
	_ engine.SubjectSink = (*XMPPClient)(nil)
	_ engine.NameSink    = (*XMPPClient)(nil)
)

func (c *XMPPClient) groupChatInfo(room identity.JID) *bridgev2.ChatInfo {
	name := room.Local
	var topic *string
	if c.Engine != nil {
		subject := c.Engine.Subject(room)
		if subject != "" {
			topic = &subject
		}
		if configured := c.Engine.RoomName(room); configured != "" {
			name = configured
		} else if subject != "" {
			name = subject
		}
	}
	info := &bridgev2.ChatInfo{
		Name: &name, Topic: topic,
		Members: &bridgev2.ChatMemberList{IsFull: true, MemberMap: bridgev2.ChatMemberMap{}},
	}
	if c.Engine != nil {
		for _, occ := range c.Engine.Occupants(room) {
			ghostID := occ.GhostID(room, c.Main.Config.AllowRealJID)
			if ghostID == identity.UserID(c.Account) || (occ.RealJID != nil && occ.RealJID.EqualBare(c.Account)) {
				continue
			}
			level := groups.PowerLevel(occ.Affiliation, occ.Role)
			displayName := occ.DisplayName(c.Main.Config.AllowRealJID)
			info.Members.MemberMap.Set(bridgev2.ChatMember{
				EventSender: bridgev2.EventSender{Sender: networkid.UserID(ghostID)},
				Membership:  event.MembershipJoin,
				PowerLevel:  &level,
				Nickname:    &displayName,
				UserInfo:    &bridgev2.UserInfo{Name: &displayName},
			})
		}
	}
	info.Members.MemberMap.Set(c.ownerChatMember())
	return info
}

// resolveMUC joins an existing room identified by "muc:room@service" and
// returns a portal description. Joining before returning ensures subsequent
// messages already have a live occupant context.
func (c *XMPPClient) resolveMUC(ctx context.Context, identifier string, createChat bool) (*bridgev2.ResolveIdentifierResponse, error) {
	raw := strings.TrimSpace(identifier)
	if len(raw) < len("muc:") || !strings.EqualFold(raw[:len("muc:")], "muc:") {
		return nil, errors.New("MUC identifier must use the muc: prefix")
	}
	room, err := identity.ParseJID(raw[len("muc:"):])
	if err != nil || room.Local == "" || !room.IsBare() {
		return nil, bridgev2.RespError(mautrix.MInvalidParam.WithMessage("%s", c.text(ctx, i18n.KeyGroupRoomAddress, nil)))
	}
	if c.Engine == nil || !c.loggedIn.Load() {
		return nil, bridgev2.ErrNotLoggedIn
	}
	joinCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	if err := c.Engine.JoinMUC(joinCtx, room, c.MUCNick); err != nil {
		return nil, bridgev2.WrapErrorInStatus(err).WithMessage(c.text(ctx, i18n.KeyGroupJoinFailed, nil))
	}
	chat := messaging.GroupChat(room)
	roomName := room.String()
	resp := &bridgev2.ResolveIdentifierResponse{UserInfo: &bridgev2.UserInfo{Name: &roomName}}
	if createChat {
		resp.Chat = &bridgev2.CreateChatResponse{
			PortalKey: portalKey(c.UserLogin.ID, chat), PortalInfo: c.groupChatInfo(room),
		}
	}
	return resp, nil
}

// HandleGroupPresence turns one occupant change into a Matrix membership and
// power-level update. It can create the portal when presence wins a race with
// the room-create response.
func (c *XMPPClient) HandleGroupPresence(ctx context.Context, presence *groups.Presence) error {
	if presence == nil || presence.Room.IsZero() || presence.Occupant.ID == "" {
		return nil
	}
	ghostID := presence.Occupant.GhostID(presence.Room, c.Main.Config.AllowRealJID)
	if ghostID == identity.UserID(c.Account) || (presence.Occupant.RealJID != nil && presence.Occupant.RealJID.EqualBare(c.Account)) {
		return nil
	}
	chat := messaging.GroupChat(presence.Room)
	key := portalKey(c.UserLogin.ID, chat)
	membership := event.MembershipJoin
	if presence.Action == groups.PresenceLeave {
		membership = event.MembershipLeave
	}
	if presence.Occupant.Affiliation == groups.AffiliationOutcast {
		membership = event.MembershipBan
	}
	level := groups.PowerLevel(presence.Occupant.Affiliation, presence.Occupant.Role)
	displayName := presence.Occupant.DisplayName(c.Main.Config.AllowRealJID)
	change := &bridgev2.ChatInfoChange{
		MemberChanges: &bridgev2.ChatMemberList{
			MemberMap: bridgev2.ChatMemberMap{}.Set(bridgev2.ChatMember{
				EventSender: bridgev2.EventSender{Sender: networkid.UserID(ghostID)},
				Membership:  membership,
				PowerLevel:  &level,
				Nickname:    &displayName,
				UserInfo:    &bridgev2.UserInfo{Name: &displayName},
			}),
		},
	}
	evt := &simplevent.ChatInfoChange{
		EventMeta: simplevent.EventMeta{
			Type: bridgev2.RemoteEventChatInfoChange, PortalKey: key, CreatePortal: true,
			Timestamp: time.Now().UTC(),
			Sender:    bridgev2.EventSender{Sender: networkid.UserID(ghostID)},
			LogContext: func(lc zerolog.Context) zerolog.Context {
				return lc.Str("xmpp_group_action", string(presence.Action)).Str("xmpp_occupant", presence.Occupant.ID)
			},
		},
		ChatInfoChange: change,
	}
	c.Main.br.QueueRemoteEvent(c.UserLogin, evt)
	return nil
}

// resolveNewMUC creates a room rather than joining an arbitrary address.
// Syntax: muc-new:room@service[?public=true&members=true&nick=Alice].
// The default is a persistent, members-only room with moderator-only JIDs.
func (c *XMPPClient) resolveNewMUC(ctx context.Context, identifier string, createChat bool) (*bridgev2.ResolveIdentifierResponse, error) {
	raw := strings.TrimSpace(identifier)
	const prefix = "muc-new:"
	if len(raw) <= len(prefix) || !strings.EqualFold(raw[:len(prefix)], prefix) {
		return nil, bridgev2.RespError(mautrix.MInvalidParam.WithMessage("%s", c.text(ctx, i18n.KeyGroupCreateAddress, nil)))
	}
	addr, query, _ := strings.Cut(raw[len(prefix):], "?")
	room, err := identity.ParseJID(strings.TrimSpace(addr))
	if err != nil || room.Local == "" || !room.IsBare() {
		return nil, bridgev2.RespError(mautrix.MInvalidParam.WithMessage("%s", c.text(ctx, i18n.KeyGroupCreateInvalid, nil)))
	}
	values, _ := url.ParseQuery(query)
	nick := c.MUCNick
	if requested := strings.TrimSpace(values.Get("nick")); requested != "" {
		nick, err = normalizeMUCNick(requested, c.Account)
		if err != nil {
			return nil, bridgev2.RespError(mautrix.MInvalidParam.WithMessage("%s", c.text(ctx, i18n.KeyGroupInvalidNick, nil)))
		}
	}
	cfg := engine.RoomConfig{
		Name: room.Local, Public: false, MembersOnly: true, Moderated: false,
		AllowInvite: true, WhoIs: "moderators",
	}
	if value := strings.TrimSpace(values.Get("public")); value != "" {
		public, err := strconv.ParseBool(value)
		if err != nil {
			return nil, bridgev2.RespError(mautrix.MBadJSON.WithMessage("%s", c.text(ctx, i18n.KeyGroupPublicBool, nil)))
		}
		cfg.Public = public
		if public {
			cfg.MembersOnly = false
		}
	}
	if value := strings.TrimSpace(values.Get("members")); value != "" {
		members, err := strconv.ParseBool(value)
		if err != nil {
			return nil, bridgev2.RespError(mautrix.MBadJSON.WithMessage("%s", c.text(ctx, i18n.KeyGroupMembersBool, nil)))
		}
		if !cfg.Public {
			cfg.MembersOnly = members
		}
	}
	if c.Engine == nil || !c.loggedIn.Load() {
		return nil, bridgev2.ErrNotLoggedIn
	}
	createCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	if err := c.Engine.CreateMUC(createCtx, room, nick, cfg); err != nil {
		return nil, bridgev2.WrapErrorInStatus(err).WithMessage(c.text(ctx, i18n.KeyGroupCreateFailed, nil))
	}
	chat := messaging.GroupChat(room)
	roomName := room.String()
	resp := &bridgev2.ResolveIdentifierResponse{UserInfo: &bridgev2.UserInfo{Name: &roomName}}
	if createChat {
		resp.Chat = &bridgev2.CreateChatResponse{PortalKey: portalKey(c.UserLogin.ID, chat), PortalInfo: c.groupChatInfo(room)}
	}
	return resp, nil
}

// HandleMUCSubject mirrors the room topic and uses it as the Matrix name only
// when no separate configured room name exists.
func (c *XMPPClient) HandleMUCSubject(ctx context.Context, room identity.JID, subject string) error {
	name := ""
	if c.Engine != nil {
		name = c.Engine.RoomName(room)
	}
	if name == "" {
		name = subject
		if name == "" {
			name = room.Local
		}
	}
	return c.queueGroupInfo(ctx, room, &name, &subject)
}

// HandleMUCRoomName updates the Matrix name while leaving the room JID and
// portal identity untouched.
func (c *XMPPClient) HandleMUCRoomName(ctx context.Context, room identity.JID, name string) error {
	return c.queueGroupInfo(ctx, room, &name, nil)
}

func (c *XMPPClient) queueGroupInfo(ctx context.Context, room identity.JID, name, topic *string) error {
	chat := messaging.GroupChat(room)
	key := portalKey(c.UserLogin.ID, chat)
	info := &bridgev2.ChatInfo{Name: name, Topic: topic}
	selfID := c.GetUserID()
	evt := &simplevent.ChatInfoChange{
		EventMeta: simplevent.EventMeta{
			// Match the direct presence/creation capability: metadata found
			// during the first join must be created even if its portal room
			// has not been materialized yet.
			Type: bridgev2.RemoteEventChatInfoChange, PortalKey: key, CreatePortal: true,
			Timestamp: time.Now().UTC(),
			Sender:    bridgev2.EventSender{Sender: selfID, SenderLogin: c.UserLogin.ID},
			LogContext: func(lc zerolog.Context) zerolog.Context {
				return lc.Str("xmpp_group_meta", "update")
			},
		},
		ChatInfoChange: &bridgev2.ChatInfoChange{ChatInfo: info},
	}
	c.Main.br.QueueRemoteEvent(c.UserLogin, evt)
	return nil
}
