// Package messaging contains the protocol-neutral message model and the rules
// that assign stable IDs and deduplication keys to XMPP events.
package messaging

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/formatting"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/media"
)

// Validation bounds for normalized events and stable identifiers.
const (
	MaxBodyBytes           = 64 << 10
	MaxIDBytes             = 1024
	MaxStanzaIDs           = 32
	MaxAttachments         = 1
	MaxReplyFallbackRanges = 8
)

// ChatKind identifies the addressing model of a conversation.
type ChatKind string

const (
	// ChatDirect is a one-to-one conversation with a bare JID.
	ChatDirect ChatKind = "direct"
	// ChatGroup is a MUC room.
	ChatGroup ChatKind = "group"
	// ChatPM is a private conversation with one occupancy of a MUC. Peer is
	// the room and OccupantID identifies the room-scoped participant.
	ChatPM ChatKind = "pm"
)

// EventKind identifies the normalized operation carried by an Event.
type EventKind string

// Normalized inbound and outbound event kinds. Rendering policy stays in the
// connector; validation and identifier rules stay here.
const (
	EventMessage    EventKind = "message"
	EventEdit       EventKind = "edit"
	EventRetraction EventKind = "retraction"
	EventReactions  EventKind = "reactions"
	EventReceipt    EventKind = "receipt"
	EventReadMarker EventKind = "read_marker"
	EventTyping     EventKind = "typing"
	EventSubject    EventKind = "subject"
	EventInvite     EventKind = "invite"
)

// Chat identifies a conversation within one XMPP account. Peer is a bare user
// JID for a direct chat and a bare room JID for a group chat.
type Chat struct {
	Kind       ChatKind     `json:"kind"`
	Peer       identity.JID `json:"peer"`
	OccupantID string       `json:"occupant_id,omitempty"`
}

// DirectChat constructs a canonical direct conversation.
func DirectChat(peer identity.JID) Chat {
	return Chat{Kind: ChatDirect, Peer: peer.Bare()}
}

// GroupChat constructs a canonical MUC conversation.
func GroupChat(room identity.JID) Chat {
	return Chat{Kind: ChatGroup, Peer: room.Bare()}
}

// Valid reports whether the conversation has the fields required by its kind.
func (c Chat) Valid() bool {
	if c.Peer.IsZero() || c.Peer.Local == "" || !c.Peer.IsBare() {
		return false
	}
	switch c.Kind {
	case ChatDirect, ChatGroup:
		return c.OccupantID == ""
	case ChatPM:
		return c.OccupantID != "" && len(c.OccupantID) <= 512
	default:
		return false
	}
}

// PrivateChat identifies a room-scoped private conversation with an occupant.
func PrivateChat(room identity.JID, occupantID string) Chat {
	return Chat{Kind: ChatPM, Peer: room.Bare(), OccupantID: occupantID}
}

// PortalID is stable for the lifetime of the chat and is never reused for a
// different kind of conversation.
func (c Chat) PortalID() string {
	switch c.Kind {
	case ChatGroup:
		return "muc:" + c.Peer.Bare().String()
	case ChatPM:
		return "pm:" + c.Peer.Bare().String() + "/" + url.PathEscape(c.OccupantID)
	default:
		return "dm:" + c.Peer.Bare().String()
	}
}

// StanzaID is one XEP-0359 stanza-id scoped to its issuing archive/service.
type StanzaID struct {
	By string `json:"by"`
	ID string `json:"id"`
}

// TextRange identifies a half-open range of Unicode code points in a message
// body. It mirrors the XEP-0428 body fallback region.
type TextRange struct {
	Start int `json:"start"`
	End   int `json:"end"`
}

// Event is the bounded, protocol-neutral representation passed between wire
// decoding, engine policy and Matrix conversion.
type Event struct {
	Kind    EventKind    `json:"kind"`
	Account identity.JID `json:"account"`
	Chat    Chat         `json:"chat"`

	// MatrixEventID is set only on outbound intents created from a Matrix
	// event. It lets a later failure status refer to the original event without
	// persisting any Matrix client data in the XMPP protocol.
	MatrixEventID string `json:"matrix_event_id,omitempty"`

	// RemoteID is optional on inbound events and is set by the runtime after
	// selecting a stable identifier. It is always set on outbound events.
	RemoteID string `json:"remote_id,omitempty"`

	// IDs are the identifiers carried by the stanza. The runtime records all
	// of them so that carbon and archive copies resolve to one event.
	RawID     string     `json:"raw_id,omitempty"`
	OriginID  string     `json:"origin_id,omitempty"`
	StanzaIDs []StanzaID `json:"stanza_ids,omitempty"`
	ArchiveID string     `json:"archive_id,omitempty"`

	Sender           identity.JID  `json:"sender,omitempty"`
	SenderResource   string        `json:"sender_resource,omitempty"`
	OccupantID       string        `json:"occupant_id,omitempty"`
	OccupantNick     string        `json:"occupant_nick,omitempty"`
	DisclosedRealJID *identity.JID `json:"disclosed_real_jid,omitempty"`
	Inviter          identity.JID  `json:"inviter,omitempty"`
	InviteReason     string        `json:"invite_reason,omitempty"`
	// InvitePassword is always sealed before the event is persisted.
	InvitePassword string `json:"invite_password,omitempty"`
	// InviteDirect marks a direct XEP-0249 invitation, which has no standard
	// XMPP decline stanza.
	InviteDirect bool `json:"invite_direct,omitempty"`
	// DeliveryTarget is resolved from the live MUC roster immediately before a
	// private message is built. It is not part of the portal identity.
	DeliveryTarget identity.JID `json:"delivery_target,omitempty"`

	Timestamp   time.Time            `json:"timestamp"`
	Body        string               `json:"body,omitempty"`
	Formatting  *formatting.Document `json:"formatting,omitempty"`
	Attachments []media.Attachment   `json:"attachments,omitempty"`

	ReplyTo string `json:"reply_to,omitempty"`
	// ReplyToJID is the optional XEP-0461 "to" author JID of the referenced
	// message. It is kept alongside ReplyTo so resolution can be scoped by
	// sender and replies can preserve the author address.
	ReplyToJID identity.JID `json:"reply_to_jid,omitempty"`
	// ReplyFallback marks plain-text body ranges that exist only as fallback
	// quote text for clients without reply support (XEP-0461/XEP-0428). They
	// are stripped only after the reply target has been resolved.
	ReplyFallback    []TextRange `json:"reply_fallback,omitempty"`
	Replaces         string      `json:"replaces,omitempty"`
	Retracts         string      `json:"retracts,omitempty"`
	ReactsTo         string      `json:"reacts_to,omitempty"`
	Reactions        []string    `json:"reactions,omitempty"`
	ReceiptFor       string      `json:"receipt_for,omitempty"`
	Markable         bool        `json:"markable,omitempty"`
	ReceiptRequested bool        `json:"receipt_requested,omitempty"`
	Typing           bool        `json:"typing,omitempty"`
	// CleartextInEncrypted marks a live unencrypted message received in an
	// OMEMO-required direct chat. It is a presentation marker only.
	CleartextInEncrypted bool `json:"cleartext_in_encrypted,omitempty"`
	// ReactionRemove distinguishes an outbound reaction removal from an add.
	// It is connector bookkeeping and not part of the XMPP wire model.
	ReactionRemove bool `json:"reaction_remove,omitempty"`

	// Unsupported names extensions the bridge could not represent. It allows
	// the Matrix side to show a placeholder instead of silently dropping them.
	Unsupported []string `json:"unsupported,omitempty"`
	IsCarbon    bool     `json:"is_carbon,omitempty"`
	IsMAM       bool     `json:"is_mam,omitempty"`
	// FromSelf marks a group message sent by the bridge account from another
	// XMPP client. It is derived by the runtime from presence state, never from
	// stanza attributes, and is persisted only in the bridge's inbound spool.
	FromSelf bool `json:"from_self,omitempty"`

	// AllowHTTPAttachments is a validation policy supplied at the trust
	// boundary (engine config). It is not trusted from decoded payloads.
	AllowHTTPAttachments bool `json:"-"`
}

func validateID(name, value string, allowEmpty bool) error {
	if value == "" {
		if allowEmpty {
			return nil
		}
		return fmt.Errorf("%s is empty", name)
	}
	if len(value) > MaxIDBytes || !utf8.ValidString(value) {
		return fmt.Errorf("%s is invalid or exceeds %d bytes", name, MaxIDBytes)
	}
	return nil
}

// Validate enforces bounds and kind-specific field invariants on an event.
func (e *Event) Validate() error {
	if !e.Chat.Valid() {
		return errors.New("invalid chat")
	}
	if e.Account.IsZero() || !e.Account.IsBare() {
		return errors.New("account must be a bare JID")
	}
	if len(e.Body) > MaxBodyBytes || !utf8.ValidString(e.Body) {
		return fmt.Errorf("body is invalid or exceeds %d bytes", MaxBodyBytes)
	}
	if err := validateID("raw id", e.RawID, true); err != nil {
		return err
	}
	if err := validateID("origin id", e.OriginID, true); err != nil {
		return err
	}
	if err := validateID("archive id", e.ArchiveID, true); err != nil {
		return err
	}
	if err := validateID("reply target", e.ReplyTo, true); err != nil {
		return err
	}
	if !e.ReplyToJID.IsZero() {
		if e.ReplyTo == "" {
			return errors.New("reply author requires a reply target")
		}
		if len(e.ReplyToJID.String()) > MaxIDBytes {
			return errors.New("reply target author is too long")
		}
		parsed, err := identity.ParseJID(e.ReplyToJID.String())
		if err != nil || parsed != e.ReplyToJID {
			return errors.New("invalid reply target author")
		}
	}
	if len(e.ReplyFallback) > MaxReplyFallbackRanges {
		return fmt.Errorf("too many reply fallback ranges")
	}
	if len(e.ReplyFallback) > 0 {
		if e.Kind != EventMessage || e.ReplyTo == "" {
			return errors.New("reply fallback requires a message reply target")
		}
		runeLen := utf8.RuneCountInString(e.Body)
		previousEnd := 0
		for _, r := range e.ReplyFallback {
			if r.Start < previousEnd || r.End <= r.Start || r.End > runeLen {
				return errors.New("invalid reply fallback range")
			}
			previousEnd = r.End
		}
	}
	if err := validateID("edit target", e.Replaces, true); err != nil {
		return err
	}
	if err := validateID("retraction target", e.Retracts, true); err != nil {
		return err
	}
	if err := validateID("reaction target", e.ReactsTo, true); err != nil {
		return err
	}
	if err := validateID("receipt target", e.ReceiptFor, true); err != nil {
		return err
	}
	if len(e.StanzaIDs) > MaxStanzaIDs {
		return fmt.Errorf("too many stanza IDs")
	}
	for _, sid := range e.StanzaIDs {
		if err := validateID("stanza id sender", sid.By, false); err != nil {
			return err
		}
		if err := validateID("stanza id", sid.ID, false); err != nil {
			return err
		}
	}
	if len(e.Attachments) > MaxAttachments {
		return fmt.Errorf("too many attachments")
	}
	if len(e.Unsupported) > 16 {
		return fmt.Errorf("too many unsupported-content markers")
	}
	for _, marker := range e.Unsupported {
		if marker == "" || len(marker) > 256 || !utf8.ValidString(marker) {
			return fmt.Errorf("invalid unsupported-content marker")
		}
	}
	if err := e.Formatting.Validate(); err != nil {
		return err
	}
	if (e.Chat.Kind == ChatGroup || e.Chat.Kind == ChatPM) && e.Kind != EventReceipt && e.Kind != EventInvite {
		if e.Chat.Kind == ChatPM && e.Chat.Peer.IsZero() {
			return errors.New("private message requires a room")
		}
		if e.OccupantID == "" && e.Sender.IsZero() && (e.Chat.Kind != ChatPM || e.Kind != EventMessage) {
			return errors.New("group event requires an occupant or sender")
		}
	}
	if e.Chat.Kind == ChatDirect && e.Sender.IsZero() && e.Kind != EventReceipt {
		return errors.New("direct event requires a sender")
	}
	for i := range e.Attachments {
		if err := e.Attachments[i].Validate(media.DefaultMaxFileSize, e.AllowHTTPAttachments); err != nil {
			return fmt.Errorf("attachment %d: %w", i, err)
		}
	}
	switch e.Kind {
	case EventMessage:
		if strings.TrimSpace(e.Body) == "" && len(e.Attachments) == 0 && len(e.Unsupported) == 0 {
			return errors.New("message has no body, attachments or unsupported-content marker")
		}
	case EventEdit:
		if e.Replaces == "" || e.Body == "" {
			return errors.New("edit requires target and new body")
		}
	case EventRetraction:
		if e.Retracts == "" {
			return errors.New("retraction requires a target")
		}
	case EventReactions:
		if e.ReactsTo == "" {
			return errors.New("reaction update requires a target")
		}
		if len(e.Reactions) > 100 {
			return errors.New("too many reactions")
		}
		for _, r := range e.Reactions {
			if r == "" || !utf8.ValidString(r) || utf8.RuneCountInString(r) > 64 {
				return errors.New("invalid reaction")
			}
		}
	case EventReceipt, EventReadMarker:
		if e.ReceiptFor == "" {
			return errors.New("receipt requires a target")
		}
	case EventTyping:
	case EventSubject:
		if e.Chat.Kind != ChatGroup {
			return errors.New("subject is only valid in a group chat")
		}
	case EventInvite:
		if e.Chat.Kind != ChatGroup || e.Inviter.IsZero() || !e.Inviter.IsBare() {
			return errors.New("invitation requires a room and an inviter")
		}
		if len(e.InviteReason) > 1024 || len(e.InvitePassword) > 4096 {
			return errors.New("invitation metadata is too long")
		}
	default:
		return fmt.Errorf("unknown event kind %q", e.Kind)
	}
	return nil
}

// WithoutReplyFallback returns a copy of the event with the XEP-0461/XEP-0428
// fallback quote removed from Body and matching leading formatting. Callers
// should use it only after the reply target has been resolved; if the target
// is unknown, the fallback quote is the only context available to the user.
func (e *Event) WithoutReplyFallback() Event {
	out := *e
	if len(e.ReplyFallback) == 0 {
		return out
	}
	runes := []rune(e.Body)
	prefixLen := 0
	// Only contiguous ranges starting at the beginning of the body can be
	// mapped onto the leading formatting blocks.
	for _, r := range e.ReplyFallback {
		if r.Start != prefixLen || r.End <= r.Start || r.End > len(runes) {
			break
		}
		prefixLen = r.End
	}
	var remaining strings.Builder
	remaining.Grow(len(e.Body))
	pos := 0
	for _, r := range e.ReplyFallback {
		if r.Start < pos || r.Start < 0 || r.End <= r.Start || r.End > len(runes) {
			continue
		}
		remaining.WriteString(string(runes[pos:r.Start]))
		pos = r.End
	}
	remaining.WriteString(string(runes[pos:]))
	body := remaining.String()
	if prefixLen > 0 {
		body = strings.TrimLeft(body, "\r\n")
		out.Formatting = formatting.StripPlainTextPrefix(e.Formatting, string(runes[:prefixLen]))
	}
	out.Body = body
	out.ReplyFallback = nil
	return out
}

// SenderKey identifies a sender inside a chat. It prefers the validated sender
// JID, falling back to the occupant identity in an anonymous MUC.
func (e *Event) SenderKey() string {
	if !e.Sender.IsZero() {
		key := e.Sender.Bare().String()
		if e.Chat.Kind == ChatDirect || e.OccupantID == "" {
			return key
		}
	}
	if e.OccupantID != "" {
		return e.Chat.Peer.String() + "/" + e.OccupantID
	}
	return e.Sender.Bare().String()
}

// DedupKeys returns namespaced identifiers for this event. A copy received
// through another path shares at least one key with the original.
//
// A raw stanza ID is used only when no stronger XEP-0359 or archive
// identifier exists, and is always scoped to sender and conversation. A bare
// ID is not globally unique and must never be used alone.
func (e *Event) DedupKeys() []string {
	scope := e.Account.Bare().String() + "\x00" + e.Chat.PortalID() + "\x00" + string(e.Kind) + "\x00"
	key := func(prefix string) string { return scope + prefix }

	out := make([]string, 0, len(e.StanzaIDs)+3)
	if e.OriginID != "" {
		out = append(out, key("origin:"+e.SenderKey()+":"+e.OriginID))
	}
	for _, sid := range e.StanzaIDs {
		if sid.ID != "" {
			out = append(out, key("stanza:"+sid.By+":"+sid.ID))
		}
	}
	if e.ArchiveID != "" {
		out = append(out, key("archive:"+e.ArchiveID))
	}
	if len(out) == 0 && e.RawID != "" {
		// RFC 6121 stanza IDs are not globally unique. Mix the authenticated
		// sender into the key so the raw ID can still deduplicate direct,
		// carbon and archive copies without cross-sender collisions.
		out = append(out, key("raw:"+e.SenderKey()+":"+e.RawID))
	}
	// With no stable identifier, content must not be used as a deduplication
	// key: two identical "ok" messages are legitimately distinct.
	return out
}

// PrimaryIDKey selects the stable key used as the Matrix message ID. The
// boolean is false when the event has no protocol identifier at all.
func (e *Event) PrimaryIDKey() (string, bool) {
	base := e.Account.Bare().String() + "\x00" + e.Chat.PortalID() + "\x00"
	if e.ArchiveID != "" {
		return base + "archive\x00" + e.ArchiveID, true
	}
	for _, sid := range e.StanzaIDs {
		if sid.ID != "" {
			return base + "stanza\x00" + sid.By + "\x00" + sid.ID, true
		}
	}
	if e.OriginID != "" {
		sender := e.SenderKey()
		return base + "origin\x00" + sender + "\x00" + e.OriginID, true
	}
	if e.RemoteID != "" {
		return base + "remote\x00" + e.RemoteID, true
	}
	return "", false
}

// FallbackIDKey produces an identifier only when the protocol supplied none.
// It is intentionally not suitable for cross-path deduplication.
func (e *Event) FallbackIDKey() string {
	h := sha256.New()
	fmt.Fprintf(h, "%s\x00%s\x00%s\x00%d\x00%s\x00%s", e.Account.Bare(), e.Chat.PortalID(), e.SenderKey(), e.Timestamp.UnixMilli(), e.Kind, e.Body)
	// Include the complete normalized event so attachment-only or formatting-
	// only messages in the same millisecond do not collapse into one fallback
	// ID. JSON encoding of this plain struct is deterministic.
	if raw, err := json.Marshal(e); err == nil {
		_, _ = h.Write(raw)
	}
	for _, sid := range e.DedupKeys() {
		_, _ = h.Write([]byte(sid))
	}
	return "fallback\x00" + hex.EncodeToString(h.Sum(nil))
}
