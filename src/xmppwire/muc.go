package xmppwire

import (
	"errors"
	"strconv"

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

// DecodeMUCPresence returns false for presence unrelated to a MUC (for
// example ordinary roster presence) and for stanzas without a muc#user child.
func DecodeMUCPresence(el *Element, allowRealJID bool) (*MUCPresence, bool, error) {
	if el.Name.Local != "presence" {
		return nil, false, nil
	}
	x := el.Child(NSMUCUser, "x")
	if x == nil {
		return nil, false, nil
	}
	from, err := identity.ParseJID(el.Attr("from"))
	if err != nil || from.Local == "" || from.Resource == "" {
		return nil, true, errors.New("MUC presence has an invalid sender")
	}
	out := &MUCPresence{
		Room: from.Bare(), Nick: from.Resource, Type: el.Attr("type"),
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
	if out.Type == "error" {
		if errEl := el.Child(NSClient, "error"); errEl != nil {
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

// DecodeMUCSubject extracts a groupchat or MUC presence subject. The boolean is
// true only when a subject element is present, which distinguishes clearing
// the subject from a stanza without one.
func DecodeMUCSubject(el *Element) (identity.JID, string, bool, error) {
	if el.Name.Local != "message" && el.Name.Local != "presence" {
		return identity.JID{}, "", false, nil
	}
	var subject *Element
	for _, candidate := range el.ChildrenNamed("", "subject") {
		subject = candidate
		break
	}
	if subject == nil {
		for _, candidate := range el.ChildrenNamed(NSClient, "subject") {
			subject = candidate
			break
		}
	}
	if subject == nil {
		return identity.JID{}, "", false, nil
	}
	from, err := identity.ParseJID(el.Attr("from"))
	if err != nil || from.Local == "" {
		return identity.JID{}, "", true, errors.New("MUC subject has an invalid sender")
	}
	return from.Bare(), subject.Text, true, nil
}
