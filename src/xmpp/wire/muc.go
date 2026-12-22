package xmppwire

import (
	"errors"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/groups"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
)

// MUCPresence is a decoded presence stanza from a multi-user chat room.
type MUCPresence struct {
	Room     identity.JID
	Nick     string
	Occupant groups.Occupant
	Type     string
	Self     bool
	Codes    []int
	Reason   string
}

// DecodeMUCPresence parses MUC occupant presence and join errors (XEP-0045
// §7.2.2 and §7.2.5–§7.2.11). It returns false for roster presence and other
// stanzas without MUC markers.
func DecodeMUCPresence(el *Element, allowRealJID bool) (*MUCPresence, bool, error) {
	if el == nil || el.Name.Local != "presence" {
		return nil, false, nil
	}
	x := el.Child(NSMUCUser, "x")
	presenceType := strings.ToLower(strings.TrimSpace(el.Attr("type")))
	if x == nil && presenceType == "error" {
		// Join errors use <x xmlns='http://jabber.org/protocol/muc'/> rather
		// than the muc#user namespace.
		x = el.Child(NSMUC, "x")
	}
	if x == nil {
		return nil, false, nil
	}
	from, err := identity.ParseJID(el.Attr("from"))
	if err != nil || from.Local == "" || from.Resource == "" {
		return nil, true, errors.New("MUC presence has an invalid sender")
	}
	out := &MUCPresence{
		Room: from.Bare(), Nick: from.Resource, Type: presenceType,
		Occupant: groups.Occupant{ID: from.Resource, Nick: from.Resource, Affiliation: groups.AffiliationNone, Role: groups.RoleNone},
	}
	for _, status := range x.ChildrenNamed(NSMUCUser, "status") {
		if code, err := strconv.Atoi(status.Attr("code")); err == nil {
			out.Codes = append(out.Codes, code)
			if code == 110 {
				out.Self = true
			}
		}
	}
	if item := x.Child(NSMUCUser, "item"); item != nil {
		if id := item.Attr("id"); id != "" {
			out.Occupant.ID = id
		}
		if nick := item.Attr("nick"); nick != "" {
			out.Occupant.Nick = nick
		}
		out.Occupant.Affiliation = groups.ParseAffiliation(item.Attr("affiliation"))

		out.Occupant.Role = groups.ParseRole(item.Attr("role"))
		out.Reason = item.Attr("reason")
		if allowRealJID && item.Attr("jid") != "" {
			real, err := identity.ParseJID(item.Attr("jid"))
			if err == nil {
				bare := real.Bare()
				out.Occupant.RealJID = &bare
			}
		}
	}
	out.Occupant.FallbackID = out.Occupant.ID
	out.Occupant.OccupantID = decodeOccupantID(el)
	if out.Type == "error" {
		errEl := el.Child(NSClient, "error")
		if errEl == nil {
			errEl = el.Child("", "error")
		}
		if errEl != nil {
			for _, child := range errEl.Children {
				if child.Name.Space == "urn:ietf:params:xml:ns:xmpp-stanzas" {
					out.Reason = child.Name.Local
					break
				}
			}
		}
		if out.Reason == "" {
			out.Reason = "room join failed"
		}
	}
	return out, true, nil
}

// DecodeMUCSubject extracts a groupchat room subject. The boolean is true
// only when the stanza represents a subject change, which distinguishes
// clearing the subject from a stanza without one. XEP-0045 §7.2.15/§8.1:
// a groupchat message with a body or thread carries ordinary traffic even if
// it also contains a subject, and the service may reflect subject changes
// from either the room JID or the occupant JID.
func DecodeMUCSubject(el *Element) (identity.JID, string, bool, error) {
	if el == nil || (el.Name.Local != "message" && el.Name.Local != "presence") {
		return identity.JID{}, "", false, nil
	}
	if el.Name.Local == "message" {
		if strings.ToLower(strings.TrimSpace(el.Attr("type"))) != "groupchat" {
			return identity.JID{}, "", false, nil
		}
		if len(contentChildren(el, "body")) > 0 || len(contentChildren(el, "thread")) > 0 {
			return identity.JID{}, "", false, nil
		}
	}
	subjects := contentChildren(el, "subject")
	if len(subjects) == 0 {
		return identity.JID{}, "", false, nil
	}
	subject := subjects[0]
	from, err := identity.ParseJID(el.Attr("from"))
	if err != nil || from.Local == "" {
		return identity.JID{}, "", true, errors.New("MUC subject has an invalid sender")
	}
	if el.Name.Local == "presence" && !from.IsBare() {
		return identity.JID{}, "", false, nil
	}
	if len(subject.Text) > 64<<10 {
		return identity.JID{}, "", true, errors.New("MUC subject is too large")
	}
	return from.Bare(), subject.Text, true, nil
}

func truncateUTF8(value string, maxBytes int) string {
	if len(value) <= maxBytes {
		return value
	}
	for maxBytes > 0 && !utf8.RuneStart(value[maxBytes]) {
		maxBytes--
	}
	return value[:maxBytes]
}

// MUCInvite is a mediated XEP-0045 §7.8 invitation to a room. The password is
// kept only until the bridge can encrypt it for storage and is never put in
// event text.
type MUCInvite struct {
	Room     identity.JID
	Inviter  identity.JID
	Reason   string
	Password string
	// Direct distinguishes XEP-0249 invitations from mediated XEP-0045 ones.
	Direct bool
}

// DecodeMUCInvite recognises an invitation addressed to the account. The room
// comes only from the authenticated message sender; it is never inferred from
// an unverified display name.
func DecodeMUCInvite(el *Element, account identity.JID) (*MUCInvite, bool, error) {
	if el == nil || el.Name.Local != "message" {
		return nil, false, nil
	}
	x := el.Child(NSMUCUser, "x")
	if x == nil {
		return nil, false, nil
	}
	invite := x.Child(NSMUCUser, "invite")
	if invite == nil {
		return nil, false, nil
	}
	from, err := identity.ParseJID(el.Attr("from"))
	if err != nil || from.Local == "" {
		return nil, true, errors.New("MUC invitation has an invalid sender")
	}
	room := from.Bare()
	if !from.IsBare() {
		return nil, true, errors.New("mediated MUC invitation must come from the room")
	}
	inviterRaw := invite.Attr("from")
	inviter, err := identity.ParseJID(inviterRaw)
	if err != nil || inviter.Local == "" {
		return nil, true, errors.New("MUC invitation has an invalid inviter")
	}
	out := &MUCInvite{Room: room, Inviter: inviter.Bare()}
	if toRaw := invite.Attr("to"); toRaw != "" {
		invitee, err := identity.ParseJID(toRaw)
		if err != nil || !invitee.Bare().EqualBare(account.Bare()) {
			return nil, true, errors.New("MUC invitation is addressed to another account")
		}
	}
	if reason := invite.Child(NSMUCUser, "reason"); reason != nil {
		out.Reason = strings.TrimSpace(reason.Text)
		out.Reason = truncateUTF8(out.Reason, 1024)
	}
	if password := x.Child(NSMUCUser, "password"); password != nil {
		out.Password = password.Text
		if len(out.Password) > 1024 {
			return nil, true, errors.New("MUC invitation password is too long")
		}
	}
	return out, true, nil
}

// DecodeDirectMUCInvite recognises a direct XEP-0249 room invitation. The
// inviter comes from the authenticated message sender, while the room JID and
// optional password/reason come from the jabber:x:conference payload. It never
// treats a room-typed message or a forwarded/carbon copy as a direct invite.
func DecodeDirectMUCInvite(el *Element, account identity.JID) (*MUCInvite, bool, error) {
	if el == nil || el.Name.Local != "message" {
		return nil, false, nil
	}
	x := el.Child(NSDirectInvite, "x")
	if x == nil {
		return nil, false, nil
	}
	msgType := strings.ToLower(strings.TrimSpace(el.Attr("type")))
	if msgType != "" && msgType != "normal" && msgType != "chat" {
		return nil, true, errors.New("direct MUC invitation has an unsupported message type")
	}
	from, err := identity.ParseJID(el.Attr("from"))
	if err != nil || from.Local == "" {
		return nil, true, errors.New("direct MUC invitation has an invalid sender")
	}
	if toRaw := el.Attr("to"); toRaw != "" {
		to, err := identity.ParseJID(toRaw)
		if err != nil || !to.Bare().EqualBare(account.Bare()) {
			return nil, true, errors.New("direct MUC invitation is addressed to another account")
		}
	}
	room, err := identity.ParseJID(x.Attr("jid"))
	if err != nil || room.Local == "" || !room.IsBare() {
		return nil, true, errors.New("direct MUC invitation has an invalid room")
	}
	out := &MUCInvite{
		Room:    room.Bare(),
		Inviter: from.Bare(),
		Reason:  truncateUTF8(strings.TrimSpace(x.Attr("reason")), 1024),
		Direct:  true,
	}
	if password := x.Attr("password"); password != "" {
		if len(password) > 1024 {
			return nil, true, errors.New("direct MUC invitation password is too long")
		}
		out.Password = password
	}
	return out, true, nil
}

// BuildMUCDecline declines a mediated invitation without joining the room.
func BuildMUCDecline(room, inviter, reason string) *Element {
	msg := New(NSClient, "message").SetAttr("to", room).SetAttr("type", "normal")
	x := New(NSMUCUser, "x")
	decline := New(NSMUCUser, "decline")
	if inviter != "" {
		decline.SetAttr("to", inviter)
	}
	if reason != "" {
		decline.Add(WithText(NSMUCUser, "reason", reason))
	}
	x.Add(decline)
	msg.Add(x)
	return msg
}

// DecodeRoomInfoName extracts the configured room name from a disco#info
// extended result. It is separate from the room subject (Matrix topic).
func DecodeRoomInfoName(iq *Element) (string, bool) {
	if iq == nil {
		return "", false
	}
	query := iq.Child(NSDiscoInfo, "query")
	if query == nil {
		return "", false
	}
	form := ParseDataForm(query.Child(NSDataForm, "x"))
	if form == nil {
		return "", false
	}
	field := form.Field("muc#roominfo_roomname")
	if field == nil || len(field.Values) == 0 {
		return "", false
	}
	name := strings.TrimSpace(field.Values[0])
	if name == "" || len(name) > 1024 {
		return "", false
	}
	return name, true
}
