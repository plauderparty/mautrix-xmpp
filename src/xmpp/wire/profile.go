package xmppwire

import (
	"encoding/base64"
	"errors"
	"strings"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
)

// VCardProfile is the bounded profile text read from a XEP-0054 vCard.
type VCardProfile struct {
	Nickname    string
	Status      string
	HasNickname bool
	HasStatus   bool
}

func plainTextChild(parent *Element, local string) (string, bool) {
	if parent == nil {
		return "", false
	}
	child := parent.Child(NSVCard, local)
	if child == nil || len(child.Children) != 0 || len(child.Attrs) != 0 {
		return "", false
	}
	return child.Text, true
}

// DecodeVCardProfile reads nickname and description/status fields from a
// vCard-temp result. NOTE is the canonical description, while DESC is accepted
// as a fallback because some clients use it for the same profile text. Nested
// XML is never interpreted.
func DecodeVCardProfile(iq *Element) (*VCardProfile, error) {
	if iq == nil {
		return nil, errors.New("empty vCard response")
	}
	if strings.EqualFold(strings.TrimSpace(iq.Attr("type")), "error") {
		return nil, errors.New("vCard request failed")
	}
	vcard := iq.Child(NSVCard, "vCard")
	if vcard == nil {
		return nil, errors.New("response has no vCard")
	}
	out := &VCardProfile{}
	if value, ok := plainTextChild(vcard, "NICKNAME"); ok {
		out.HasNickname = true
		out.Nickname = value
	}
	if value, ok := plainTextChild(vcard, "NOTE"); ok {
		out.HasStatus = true
		out.Status = value
	} else if value, ok := plainTextChild(vcard, "DESC"); ok {
		out.HasStatus = true
		out.Status = value
	}
	return out, nil
}

// BuildVCardProfileSetPreserving updates nickname and/or status in an existing
// vCard while retaining the standard text fields already allowed by the avatar
// codec. No arbitrary remote XML is copied.
func BuildVCardProfileSetPreserving(jid, id string, existing *Element, nickname, status string, setNickname, setStatus bool) *Element {
	iq := New(NSClient, "iq").SetAttr("type", "set").SetAttr("id", id).SetAttr("to", jid)
	vcard := New(NSVCard, "vCard")
	if existing != nil {
		if old := existing.Child(NSVCard, "vCard"); old != nil {
			copyVCardChildrenFiltered(vcard, old, 0, setNickname, setStatus)
			if photo := old.Child(NSVCard, "PHOTO"); photo != nil {
				preserved := New(NSVCard, "PHOTO")
				for _, field := range []string{"TYPE", "BINVAL"} {
					value, ok := plainTextChild(photo, field)
					if !ok {
						continue
					}
					if field == "BINVAL" && len(value) > base64.StdEncoding.EncodedLen(MaxAvatarBytes)+1024 {
						continue
					}
					if field == "TYPE" && len(value) > 128 {
						continue
					}
					copied := New(NSVCard, field)
					copied.Text = value
					preserved.Add(copied)
				}
				if len(preserved.Children) > 0 {
					vcard.Add(preserved)
				}
			}
		}
	}
	if setNickname && nickname != "" {
		vcard.Add(WithText(NSVCard, "NICKNAME", nickname))
	}
	if setStatus && status != "" {
		vcard.Add(WithText(NSVCard, "NOTE", status))
	}
	iq.Add(vcard)
	return iq
}

func copyVCardChildrenFiltered(dst, src *Element, depth int, skipNickname, skipStatus bool) {
	if dst == nil || src == nil || depth > 8 {
		return
	}
	for _, child := range src.Children {
		if child.Name.Space != NSVCard || len(child.Attrs) > 0 {
			continue
		}
		if _, ok := preservedVCardElements[child.Name.Local]; !ok {
			continue
		}
		if (skipNickname && child.Name.Local == "NICKNAME") ||
			(skipStatus && (child.Name.Local == "NOTE" || child.Name.Local == "DESC")) {
			continue
		}
		copied := New(NSVCard, child.Name.Local)
		if len(child.Children) == 0 {
			copied.Text = child.Text
		} else {
			copyVCardChildren(copied, child, depth+1)
		}
		dst.Add(copied)
	}
}

// BuildUserNickPayload builds the XEP-0172 PEP item payload.
func BuildUserNickPayload(nickname string) *Element {
	return WithText(NSNick, "nick", nickname)
}

// DecodeUserNickPayload decodes a text-only XEP-0172 nick element.
func DecodeUserNickPayload(el *Element) (string, bool) {
	if el == nil || el.Name.Space != NSNick || el.Name.Local != "nick" || len(el.Children) != 0 || len(el.Attrs) != 0 {
		return "", false
	}
	return el.Text, true
}

// DecodeUserNickItem extracts the nickname from a PEP items result. found is
// false when the node has no item (cleared profile) and malformed payloads are
// reported as errors.
func DecodeUserNickItem(iq *Element) (nickname string, found bool, err error) {
	if iq == nil {
		return "", false, errors.New("empty nickname response")
	}
	if strings.EqualFold(strings.TrimSpace(iq.Attr("type")), "error") {
		return "", false, errors.New("nickname request failed")
	}
	pubsub := iq.Child(NSPubSub, "pubsub")
	if pubsub == nil {
		return "", false, errors.New("response has no pubsub element")
	}
	items := pubsub.Child(NSPubSub, "items")
	if items == nil || items.Attr("node") != NSNick {
		return "", false, errors.New("response has no nickname node")
	}
	item := items.Child(NSPubSub, "item")
	if item == nil {
		return "", false, nil
	}
	payloads := item.ChildrenNamed(NSNick, "nick")
	if len(payloads) != 1 {
		return "", false, errors.New("nickname item has an invalid payload")
	}
	value, ok := DecodeUserNickPayload(payloads[0])
	if !ok {
		return "", false, errors.New("nickname item has an invalid payload")
	}
	return value, true, nil
}

// UserNickPEPEvent is a XEP-0163 notification for the XEP-0172 nickname node.
type UserNickPEPEvent struct {
	From      identity.JID
	Nickname  string
	HasNick   bool
	Retracted bool
}

// DecodeUserNickPEPEvent detects a nickname PEP notification. Inline item data
// is used when present; callers may fetch the last published item when no
// payload was included.
func DecodeUserNickPEPEvent(el *Element) (*UserNickPEPEvent, bool) {
	if el == nil || el.Name.Local != "message" {
		return nil, false
	}
	eventEl := el.Child(NSPubSubEvent, "event")
	if eventEl == nil {
		return nil, false
	}
	var out *UserNickPEPEvent
	for _, items := range eventEl.ChildrenNamed(NSPubSubEvent, "items") {
		if items.Attr("node") != NSNick {
			continue
		}
		from, err := identity.ParseJID(el.Attr("from"))
		if err != nil {
			return nil, true
		}
		out = &UserNickPEPEvent{From: from.Bare()}
		for _, item := range items.ChildrenNamed(NSPubSubEvent, "item") {
			for _, payload := range item.ChildrenNamed(NSNick, "nick") {
				if value, ok := DecodeUserNickPayload(payload); ok {
					out.Nickname, out.HasNick = value, true
					return out, true
				}
			}
		}
		if items.Child(NSPubSubEvent, "retract") != nil {
			out.Retracted = true
		}
		return out, true
	}
	return nil, false
}
