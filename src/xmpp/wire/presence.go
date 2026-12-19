package xmppwire

import (
	"errors"
	"strconv"
	"strings"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/messaging"
)

// PresenceInfo is the bounded, presentation-relevant part of a roster
// presence stanza. Subscription and MUC presence are decoded elsewhere.
type PresenceInfo struct {
	From     identity.JID
	Type     string
	Show     string
	Status   string
	Priority int
}

// DecodePresence validates the sender and extracts XEP-0085-style availability
// fields from a presence stanza without making roster policy decisions.
func DecodePresence(el *Element) (*PresenceInfo, error) {
	if el == nil || el.Name.Local != "presence" {
		return nil, errors.New("not a presence stanza")
	}
	from, err := identity.ParseJID(el.Attr("from"))
	if err != nil {
		return nil, errors.New("presence has an invalid sender")
	}
	info := &PresenceInfo{From: from, Type: strings.ToLower(strings.TrimSpace(el.Attr("type")))}
	switch info.Type {
	case "", "available", "unavailable", "probe", "error", "subscribe", "subscribed", "unsubscribe", "unsubscribed":
	default:
		return nil, errors.New("presence has an unknown type")
	}
	showEl := el.Child(NSClient, "show")
	if showEl == nil {
		showEl = el.Child("", "show")
	}
	if showEl != nil {
		info.Show = strings.TrimSpace(showEl.Text)
	}
	statusEl := el.Child(NSClient, "status")
	if statusEl == nil {
		statusEl = el.Child("", "status")
	}
	if statusEl != nil {
		info.Status = statusEl.Text
	}
	priorityEl := el.Child(NSClient, "priority")
	if priorityEl == nil {
		priorityEl = el.Child("", "priority")
	}
	if priorityEl != nil {
		text := strings.TrimSpace(priorityEl.Text)
		if len(text) <= 4 {
			if parsed, parseErr := strconv.Atoi(text); parseErr == nil {
				info.Priority = parsed
			}
		}
	}
	return info, nil
}

// PresenceOptions configures the bridge account's own availability.
type PresenceOptions struct {
	Show     string
	Status   string
	Priority int
}

// BuildPresenceOptions sends initial or updated available presence with the
// optional show, status and nonzero priority fields.
func BuildPresenceOptions(opts PresenceOptions) *Element {
	presence := New(NSClient, "presence")
	if status := strings.TrimSpace(strings.ToValidUTF8(opts.Status, "\uFFFD")); status != "" {
		if len(status) > 512 {
			status = strings.ToValidUTF8(status[:512], "")
		}
		presence.Add(WithText(NSClient, "status", status))
	}
	switch show := strings.ToLower(strings.TrimSpace(opts.Show)); show {
	case "chat", "away", "xa", "dnd":
		presence.Add(WithText(NSClient, "show", show))
	}
	if opts.Priority < -128 {
		opts.Priority = -128
	} else if opts.Priority > 127 {
		opts.Priority = 127
	}
	if opts.Priority != 0 {
		presence.Add(WithText(NSClient, "priority", strconv.Itoa(opts.Priority)))
	}
	return presence
}

// BuildChatState builds a standalone XEP-0085 message for a conversation.
// target is required for occupant-scoped private MUC messages.
func BuildChatState(chat messaging.Chat, deliveryTarget identity.JID, composing bool, id string) (*Element, error) {
	if !chat.Valid() {
		return nil, errors.New("chat state has an invalid chat")
	}
	msg := New(NSClient, "message")
	if id != "" {
		msg.SetAttr("id", id)
	}
	switch chat.Kind {
	case messaging.ChatGroup:
		msg.SetAttr("to", chat.Peer.String())
		msg.SetAttr("type", "groupchat")
	case messaging.ChatPM:
		if deliveryTarget.IsZero() || !deliveryTarget.Bare().EqualBare(chat.Peer) || deliveryTarget.Resource == "" {
			return nil, errors.New("private chat state requires an occupant target")
		}
		msg.SetAttr("to", deliveryTarget.String())
		msg.SetAttr("type", "chat")
	case messaging.ChatDirect:
		msg.SetAttr("to", chat.Peer.String())
		msg.SetAttr("type", "chat")
	default:
		return nil, errors.New("unknown chat kind for chat state")
	}
	state := "active"
	if composing {
		state = "composing"
	}
	msg.Add(New(NSChatStates, state))
	return msg, nil
}

// BuildDiscoInfoResult answers one disco#info get for this client resource.
func BuildDiscoInfoResult(req *Element, features []string) *Element {
	out := BuildIQResult(req)
	query := New(NSDiscoInfo, "query")
	query.Add(New(NSDiscoInfo, "identity").SetAttr("category", "client").SetAttr("type", "pc").SetAttr("name", "mautrix-xmpp"))
	seen := make(map[string]struct{}, len(features))
	for _, feature := range features {
		if feature == "" {
			continue
		}
		if _, ok := seen[feature]; ok {
			continue
		}
		seen[feature] = struct{}{}
		query.Add(New(NSDiscoInfo, "feature").SetAttr("var", feature))
	}
	out.Add(query)
	return out
}
