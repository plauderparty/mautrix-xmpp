package xmppwire

import (
	"errors"
	"strconv"
	"strings"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/messaging"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/presence"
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

func presenceChild(el *Element, local string) *Element {
	if child := el.Child(NSClient, local); child != nil {
		return child
	}
	return el.Child("", local)
}

// DecodePresence validates the sender and extracts availability fields from a
// presence stanza without making roster policy decisions.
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
	case "", "unavailable", "probe", "error", "subscribe", "subscribed", "unsubscribe", "unsubscribed":
	default:
		return nil, errors.New("presence has an unknown type")
	}
	if show := presenceChild(el, "show"); show != nil {
		// Unknown show values keep the zero value (available) so one malformed
		// field cannot drop the status from the stanza or freeze stale state.
		switch raw := strings.ToLower(strings.TrimSpace(show.Text)); raw {
		case "away", "chat", "dnd", "xa":
			info.Show = raw
		}
	}
	if status := presenceChild(el, "status"); status != nil {
		info.Status = status.Text
	}
	if priority := presenceChild(el, "priority"); priority != nil {
		// Invalid or out-of-range priorities also fall back to zero.
		if parsed, err := strconv.Atoi(strings.TrimSpace(priority.Text)); err == nil && parsed >= -128 && parsed <= 127 {
			info.Priority = parsed
		}
	}
	return info, nil
}

// PresenceOptions configures the bridge account's own availability. It is an
// alias of the protocol-neutral presence options so the engine and transport
// share one normalized representation.
type PresenceOptions = presence.Options

// BuildPresenceOptions sends initial or updated available presence with the
// optional show, status and nonzero priority fields. It advertises XEP-0153
// support with an empty update element (no image has been selected yet) and
// the client's XEP-0115 entity capabilities.
func BuildPresenceOptions(opts PresenceOptions) *Element {
	out := buildPresenceFields(opts)
	AddVCardUpdatePresence(out, "", false)
	out.Add(ClientCapsElement())
	return out
}

// BuildPresenceOptionsWithAvatar sends own presence with the XEP-0153 vCard
// update hash. An empty photoHash advertises that no avatar is set; this is
// distinct from the empty update element sent before avatar state is known.
func BuildPresenceOptionsWithAvatar(opts PresenceOptions, photoHash string) *Element {
	out := buildPresenceFields(opts)
	AddVCardUpdatePresence(out, photoHash, true)
	out.Add(ClientCapsElement())
	return out
}

func buildPresenceFields(opts PresenceOptions) *Element {
	opts = presence.NormalizeOptions(opts)
	out := New(NSClient, "presence")
	if opts.Status != "" {
		out.Add(WithText(NSClient, "status", opts.Status))
	}
	if opts.Show != "" {
		out.Add(WithText(NSClient, "show", opts.Show))
	}
	if opts.Priority != 0 {
		out.Add(WithText(NSClient, "priority", strconv.Itoa(opts.Priority)))
	}
	return out
}

// AddUserNickPresence adds the optional XEP-0172 nickname extension to one
// outgoing presence stanza. The caller normalizes the bounded display text.
func AddUserNickPresence(out *Element, nickname string) *Element {
	if out != nil && nickname != "" {
		out.Add(WithText(NSNick, "nick", nickname))
	}
	return out
}

// BuildUnavailablePresence broadcasts that the account is going unavailable.
// Clients SHOULD send it before closing their presence session.
func BuildUnavailablePresence() *Element {
	return New(NSClient, "presence").SetAttr("type", "unavailable")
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
	return BuildDiscoInfoResultWithNode(req, features, "")
}

// BuildDiscoInfoResultWithNode answers a disco#info query for a specific
// XEP-0115 caps node. The response echoes the queried node as required by
// XEP-0030 §3.1.
func BuildDiscoInfoResultWithNode(req *Element, features []string, node string) *Element {
	out := BuildIQResult(req)
	query := New(NSDiscoInfo, "query")
	if node != "" {
		query.SetAttr("node", node)
	}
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
