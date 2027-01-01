package xmppwire

import (
	"bytes"
	"encoding/xml"
	"errors"
	"fmt"
	"net/url"
	"path"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/capabilities"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/formatting"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/media"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/messaging"
)

var ErrNotMessage = errors.New("stanza is not a user message")

// MessageInfo is the routing metadata needed before a stanza can be decoded:
// the conversation determines group policy, and the runtime may not know it
// from XML alone (a carbon sent copy has the bridge account as From).
type MessageInfo struct {
	From       identity.JID
	To         identity.JID
	Type       string
	MAM        bool
	MAMQueryID string
	// ChatState is the outer XEP-0085 state, independent of message content.
	ChatState string
	// OccupantID is the XEP-0421 identifier carried by a room or occupant
	// stanza. It is trustworthy only when the room advertised the feature;
	// callers must still gate its use on room capability evidence.
	OccupantID string
}

// MAMContext authorizes exactly one in-flight archive query. A MAM result is
// accepted only when its queryid and sender match this context.
type MAMContext struct {
	QueryID string
	Archive identity.JID
}

// InspectMessage validates any carbon/MAM envelope and returns the inner
// routing attributes without applying conversation policy.
func InspectMessage(root *Element, opts DecodeOptions) (*MessageInfo, error) {
	env, err := unwrapMessage(root, opts)
	if err != nil {
		return nil, err
	}
	from, err := identity.ParseJID(env.inner.Attr("from"))
	if err != nil {
		return nil, fmt.Errorf("invalid message sender: %w", err)
	}
	msgType := normalizeMessageType(env.inner.Attr("type"))
	info := &MessageInfo{
		From: from, Type: msgType, MAM: env.mam, MAMQueryID: env.queryID,
		ChatState: chatState(env.inner), OccupantID: decodeOccupantID(env.inner),
	}
	if hasEncryptedContent(env.inner) {
		// Chat state outside an encrypted envelope is unauthenticated and must
		// not be allowed to drive Matrix typing behavior.
		info.ChatState = ""
	}
	if to := env.inner.Attr("to"); to != "" {
		info.To, err = identity.ParseJID(to)
		if err != nil {
			return nil, fmt.Errorf("invalid message recipient: %w", err)
		}
	}
	return info, nil
}

// MAMResultQueryID returns the queryid from a direct MAM result wrapper
// without validating the envelope. It is used only to look up the active query
// before the full validation in DecodeMessage/InspectMessage.
func MAMResultQueryID(root *Element) (string, bool) {
	if root == nil || root.Name.Local != "message" {
		return "", false
	}
	for _, child := range root.Children {
		if child.Name.Local == "result" && child.Name.Space == NSMAM {
			return child.Attr("queryid"), true
		}
	}
	return "", false
}

// DecodeOptions supplies the routing context the XML itself cannot establish:
// which account received the stanza, which conversation it belongs to, and
// which privacy policy applies to disclosed MUC JIDs.
type DecodeOptions struct {
	Account   identity.JID
	Chat      messaging.Chat
	AllowHTTP bool
	Now       time.Time
	// Decrypted is set only after authenticated OMEMO content has been
	// decrypted. XEP-0454 aesgcm:// URLs are fetched only in this context.
	Decrypted bool
	// TrustOccupantID authorizes the room-attached XEP-0421 identifier for a
	// groupchat sender. It must only be set after the room advertised
	// occupancy identifiers; unsupported rooms may reflect forged elements.
	TrustOccupantID bool
	// MAM, when non-nil, authorizes a single archive result for QueryID from
	// Archive. MAM results without matching authorization are rejected.
	MAM *MAMContext
}

type unwrapped struct {
	inner     *Element
	carbon    bool
	mam       bool
	archiveID string
	queryID   string
	delay     time.Time
}

// unwrapMessage validates and removes one carbon or MAM wrapper from a stanza.
// Wrapper identity is never taken from untrusted content: carbons must come
// from the account itself and archive results must match an authorized query.
func unwrapMessage(root *Element, opts DecodeOptions) (unwrapped, error) {
	out := unwrapped{inner: root}
	if root == nil || root.Name.Local != "message" {
		return out, ErrNotMessage
	}
	if delay := root.Child(NSDelay, "delay"); delay != nil {
		out.delay = parseDelay(delay)
	}

	var wrapper *Element
	var kind string
	wrappers := 0
	for _, child := range root.Children {
		switch {
		case child.Name.Space == NSCarbons && (child.Name.Local == "received" || child.Name.Local == "sent"):
			wrappers++
			wrapper, kind = child, "carbon"
		case child.Name.Space == NSMAM && child.Name.Local == "result":
			wrappers++
			wrapper, kind = child, "mam"
		case child.Name.Space == NSMAM && child.Name.Local == "fin":
			return out, errors.New("MAM fin outside an IQ result")
		}
	}
	if wrappers > 1 {
		return out, errors.New("message contains multiple forwarding wrappers")
	}
	if wrapper == nil {
		return out, nil
	}

	if kind == "carbon" {
		if err := validateCarbonEnvelope(root, opts.Account); err != nil {
			return out, err
		}
		out.carbon = true
	} else {
		if err := validateMAMEnvelope(root, wrapper, opts); err != nil {
			return out, err
		}
		out.mam = true
		out.archiveID = wrapper.Attr("id")
		out.queryID = wrapper.Attr("queryid")
	}

	forwarded := wrapper.Child(NSForward, "forwarded")
	if forwarded == nil {
		return out, errors.New("carbon/MAM wrapper has no forwarded element")
	}
	if delay := forwarded.Child(NSDelay, "delay"); delay != nil {
		if parsed := parseDelay(delay); !parsed.IsZero() {
			out.delay = parsed
		}
	}
	// Prefer the stanza namespace explicitly. A crafted no-namespace message
	// must not override a valid jabber:client payload in the same wrapper.
	inner := forwarded.Child(NSClient, "message")
	if inner == nil {
		inner = forwarded.Child("", "message")
	}
	if inner == nil {
		return out, errors.New("forwarded wrapper has no message")
	}
	out.inner = inner
	return out, nil
}

// normalizeMessageType applies RFC 6121 §5.2.2's default when the type is
// omitted. The bridge locally treats unrecognized values as normal instead of
// dropping potentially user-authored content; that tolerance is not mandated
// by the RFC.
func normalizeMessageType(msgType string) string {
	switch msgType {
	case "normal", "chat", "groupchat", "headline", "error":
		return msgType
	default:
		return "normal"
	}
}

func validateCarbonEnvelope(root *Element, account identity.JID) error {
	if account.IsZero() {
		return errors.New("carbon message has no account context")
	}
	from, err := identity.ParseJID(root.Attr("from"))
	if err != nil || !from.IsBare() || !from.EqualBare(account.Bare()) {
		return errors.New("carbon message sender is not the account")
	}
	if rawTo := root.Attr("to"); rawTo != "" {
		to, err := identity.ParseJID(rawTo)
		if err != nil || !to.Bare().EqualBare(account.Bare()) {
			return errors.New("carbon message recipient is not the account")
		}
	}
	return nil
}

func validateMAMEnvelope(root, result *Element, opts DecodeOptions) error {
	ctx := opts.MAM
	if ctx == nil {
		return errors.New("unsolicited MAM result")
	}
	if ctx.QueryID == "" || result.Attr("queryid") != ctx.QueryID {
		return errors.New("MAM result does not match an active query")
	}
	if result.Attr("id") == "" {
		return errors.New("MAM result has no archive id")
	}
	archive := ctx.Archive.Bare()
	if archive.IsZero() || archive.Local == "" {
		return errors.New("MAM query has no archive address")
	}
	rawFrom := root.Attr("from")
	if rawFrom == "" {
		if !archive.EqualBare(opts.Account.Bare()) {
			return errors.New("MAM result is missing its archive sender")
		}
	} else {
		from, err := identity.ParseJID(rawFrom)
		if err != nil || !from.IsBare() || !from.EqualBare(archive) {
			return errors.New("MAM result sender does not match the queried archive")
		}
	}
	if rawTo := root.Attr("to"); rawTo != "" {
		to, err := identity.ParseJID(rawTo)
		if err != nil || !to.Bare().EqualBare(opts.Account.Bare()) {
			return errors.New("MAM result recipient is not the account")
		}
	}
	return nil
}

func parseDelay(delay *Element) time.Time {
	stamp := delay.Attr("stamp")
	if stamp == "" {
		return time.Time{}
	}
	// XEP-0082 timestamps are a profile of XSD dateTime. Go's RFC3339 parser
	// accepts the subset servers use in practice, including fractional seconds.
	t, err := time.Parse(time.RFC3339Nano, stamp)
	if err != nil {
		return time.Time{}
	}
	return t.UTC()
}

// contentChildren returns content elements in the stanza namespace first.
// Falling back to an empty namespace keeps constructed test trees usable
// without letting an attacker shadow a real jabber:client body.
func contentChildren(el *Element, local string) []*Element {
	out := el.ChildrenNamed(NSClient, local)
	if len(out) == 0 {
		out = el.ChildrenNamed("", local)
	}
	return out
}

func stylingDisabled(el *Element) bool {
	if el == nil {
		return false
	}
	// Any marker expresses the sender's intent not to style the body. Style
	// it only when no marker is present.
	return len(el.ChildrenNamed(NSStyling, "unstyled")) > 0
}

func bodyOf(el *Element) string {
	var fallback string
	for _, child := range contentChildren(el, "body") {
		if len(child.Attrs) == 0 {
			return child.Text
		}
		if fallback == "" {
			fallback = child.Text
		}
	}
	return fallback
}

// DecodeMessage converts a message or a MAM/carbon wrapper containing one into
// the normalized model. It does not touch storage or the network.
func DecodeMessage(root *Element, opts DecodeOptions) (*messaging.Event, error) {
	env, err := unwrapMessage(root, opts)
	if err != nil {
		return nil, err
	}
	event, err := decodeMessageBase(env, opts)
	if err != nil {
		return nil, err
	}
	return decodeMessageContent(env.inner, event, opts)
}

// decodeMessageBase extracts routing and identity metadata without reading
// content. Encrypted messages use it before decryption, so sender identity and
// deduplication identifiers never depend on decrypted content.
func decodeMessageBase(env unwrapped, opts DecodeOptions) (*messaging.Event, error) {
	inner := env.inner
	msgType := normalizeMessageType(inner.Attr("type"))
	if opts.Chat.Kind == messaging.ChatGroup {
		if msgType != "groupchat" {
			return nil, fmt.Errorf("%w: group chat message has type %q", ErrNotMessage, msgType)
		}
	} else if msgType == "groupchat" {
		return nil, fmt.Errorf("%w: groupchat message outside a room", ErrNotMessage)
	}
	if opts.Chat.Kind == messaging.ChatPM && msgType != "chat" && msgType != "normal" {
		return nil, fmt.Errorf("%w: private MUC message has type %q", ErrNotMessage, msgType)
	}
	from, err := identity.ParseJID(inner.Attr("from"))
	if err != nil {
		return nil, fmt.Errorf("invalid message sender: %w", err)
	}
	event := &messaging.Event{
		Account:   opts.Account,
		Chat:      opts.Chat,
		Timestamp: opts.Now,
		IsCarbon:  env.carbon,
		IsMAM:     env.mam,
		ArchiveID: env.archiveID,
	}
	if !env.delay.IsZero() {
		event.Timestamp = env.delay
	}
	if event.Timestamp.IsZero() {
		event.Timestamp = time.Now().UTC()
	}
	if opts.Chat.Kind == messaging.ChatGroup || opts.Chat.Kind == messaging.ChatPM {
		if !from.Bare().EqualBare(opts.Chat.Peer) || from.Resource == "" {
			return nil, fmt.Errorf("group message from %s does not belong to room %s", from, opts.Chat.Peer)
		}
		// The authenticated room/nick address identifies the occupant. A
		// room-attached XEP-0421 identifier is used only when the runtime has
		// verified that the room advertises the feature; senders could
		// otherwise forge an extension element in rooms that merely reflect
		// unknown children. Roster data is still applied after decoding.
		event.OccupantID = from.Resource
		event.OccupantNick = from.Resource
		if opts.Chat.Kind == messaging.ChatPM {
			event.OccupantID = opts.Chat.OccupantID
		} else if opts.TrustOccupantID {
			if id := decodeOccupantID(inner); id != "" {
				event.OccupantID = id
			}
		}
	} else {
		event.Sender = from.Bare()
		event.SenderResource = from.Resource
	}

	event.RawID = boundedID(inner.Attr("id"))
	event.Markable = inner.Child(NSMarkers, "markable") != nil
	event.ReceiptRequested = inner.Child(NSReceipts, "request") != nil
	originIDs := inner.ChildrenNamed(NSStanzaID, "origin-id")
	if len(originIDs) > 1 {
		return nil, errors.New("message has multiple origin-id elements")
	}
	if len(originIDs) == 1 {
		origin := originIDs[0]
		if len(origin.Children) > 0 || strings.TrimSpace(origin.Text) != "" {
			return nil, errors.New("origin-id must not contain content")
		}
		if id := boundedID(origin.Attr("id")); id == "" {
			return nil, errors.New("origin-id has no id")
		} else {
			event.OriginID = id
		}
	}
	seenStanzaBy := make(map[string]struct{})
	for _, sid := range inner.ChildrenNamed(NSStanzaID, "stanza-id") {
		if len(event.StanzaIDs) >= messaging.MaxStanzaIDs {
			break
		}
		by, id := sid.Attr("by"), sid.Attr("id")
		if by == "" || id == "" || len(by) > messaging.MaxIDBytes || len(id) > messaging.MaxIDBytes {
			continue
		}
		if len(sid.Children) > 0 || strings.TrimSpace(sid.Text) != "" {
			continue
		}
		// XEP-0359 §3: stanza IDs are authoritative only when issued by the
		// archive that owns this conversation. Ignore IDs supplied by arbitrary
		// senders and duplicate entries for one archive.
		parsedBy, trusted := trustedStanzaIDSender(by, opts)
		if !trusted {
			continue
		}
		if _, duplicate := seenStanzaBy[parsedBy.String()]; duplicate {
			return nil, errors.New("message has duplicate stanza-id for one archive")
		}
		seenStanzaBy[parsedBy.String()] = struct{}{}
		event.StanzaIDs = append(event.StanzaIDs, messaging.StanzaID{By: parsedBy.String(), ID: id})
	}
	return event, nil
}

func boundedID(value string) string {
	if len(value) > messaging.MaxIDBytes {
		return ""
	}
	return value
}

// decodeOccupantID extracts one well-formed XEP-0421 occupant-id. Duplicate,
// empty, oversized, whitespace-padded or content-bearing elements are ignored
// so malformed metadata never becomes an identity.
func decodeOccupantID(el *Element) string {
	if el == nil {
		return ""
	}
	items := el.ChildrenNamed(NSOccupantID, "occupant-id")
	if len(items) != 1 {
		return ""
	}
	item := items[0]
	if len(item.Children) > 0 || strings.TrimSpace(item.Text) != "" {
		return ""
	}
	id := item.Attr("id")
	if id == "" || len(id) > 128 || strings.TrimSpace(id) != id {
		return ""
	}
	for _, r := range id {
		if unicode.IsControl(r) {
			return ""
		}
	}
	return id
}

func trustedStanzaIDSender(raw string, opts DecodeOptions) (identity.JID, bool) {
	by, err := identity.ParseJID(raw)
	if err != nil || !by.IsBare() {
		return identity.JID{}, false
	}
	account := opts.Account.Bare()
	switch opts.Chat.Kind {
	case messaging.ChatGroup:
		return by, by.EqualBare(opts.Chat.Peer.Bare())
	case messaging.ChatPM:
		return by, by.EqualBare(account) || by.EqualBare(opts.Chat.Peer.Bare())
	default:
		return by, by.EqualBare(account)
	}
}

// decodeMessageContent fills content fields from an unwrapped message. The
// element may be a synthetic message containing decrypted SCE content.
func decodeMessageContent(inner *Element, event *messaging.Event, opts DecodeOptions) (*messaging.Event, error) {
	encrypted := hasEncryptedContent(inner)
	// Markable and receipt-request hints are outer stanza metadata and remain
	// valid even when the body is encrypted. Reply metadata inside encrypted
	// stanzas is parsed only from authenticated decrypted content; legacy
	// outer-stanza reply compatibility is applied separately after decrypting
	// the body via DecodeOuterReply.
	event.Markable = event.Markable || inner.Child(NSMarkers, "markable") != nil
	event.ReceiptRequested = event.ReceiptRequested || inner.Child(NSReceipts, "request") != nil
	if !encrypted {
		event.ReplyTo, event.ReplyToJID = decodeReplyReference(inner)
	}

	body := bodyOf(inner)

	// Determine the event kind before considering fallback body text. A
	// fallback body is intentionally human-readable, not a new message.
	switch {
	case encrypted:
		event.Kind = messaging.EventMessage
		event.Unsupported = append(event.Unsupported, encryptedName(inner))
		event.Body = ""
	case retractionTarget(inner) != "":
		event.Kind = messaging.EventRetraction
		event.Retracts = boundedID(retractionTarget(inner))
	case correctionTarget(inner) != "":
		event.Kind = messaging.EventEdit
		event.Replaces = boundedID(correctionTarget(inner))
		event.Body = body
	case inner.Child(NSReactions, "reactions") != nil:
		reactions := inner.Child(NSReactions, "reactions")
		event.Kind = messaging.EventReactions
		event.ReactsTo = boundedID(reactions.Attr("id"))
		for _, r := range reactions.ChildrenNamed(NSReactions, "reaction") {
			if text := strings.TrimSpace(r.Text); text != "" {
				event.Reactions = append(event.Reactions, text)
			}
		}
	case inner.Child(NSReceipts, "received") != nil && body == "":
		event.Kind = messaging.EventReceipt
		event.ReceiptFor = boundedID(inner.Child(NSReceipts, "received").Attr("id"))
	case inner.Child(NSMarkers, "displayed") != nil && body == "":
		event.Kind = messaging.EventReadMarker
		event.ReceiptFor = boundedID(inner.Child(NSMarkers, "displayed").Attr("id"))
	case chatState(inner) != "" && body == "" && inner.Child(NSOOB, "x") == nil && inner.Child(NSFileShare, "file-sharing") == nil:
		event.Kind = messaging.EventTyping
		event.Typing = chatState(inner) == "composing"
	default:
		event.Kind = messaging.EventMessage
		event.Body = body
	}
	if !encrypted && (event.Kind == messaging.EventMessage || event.Kind == messaging.EventEdit) {
		if doc := decodeXHTML(inner); doc != nil {
			event.Formatting = doc
		} else if body != "" && !stylingDisabled(inner) {
			// XEP-0393 is the modern body syntax. XHTML-IM remains richer
			// when both are present, so styling is parsed only as a fallback.
			// Parse failures keep the complete plain body and never reject
			// an otherwise valid message.
			if doc, err := formatting.ParseStyling(body); err == nil {
				event.Formatting = doc
			}
		}
	}
	if !encrypted && event.Kind == messaging.EventMessage && event.ReplyTo != "" {
		event.ReplyFallback = replyFallbackRanges(inner, body)
	}

	if encrypted {
		event.Attachments = nil
	} else {
		var attachments []media.Attachment
		for _, oob := range inner.ChildrenNamed(NSOOB, "x") {
			urlEl := oob.Child(NSOOB, "url")
			if urlEl == nil {
				continue
			}
			rawURL := strings.TrimSpace(urlEl.Text)
			if rawURL == "" {
				continue
			}
			explicitName := media.SafeFilename(oob.Attr("filename"))
			parsed, parseErr := url.Parse(rawURL)
			if parseErr == nil && strings.EqualFold(parsed.Scheme, "aesgcm") {
				if !opts.Decrypted {
					event.Unsupported = append(event.Unsupported, "encrypted-attachment-without-omemo")
					continue
				}
				httpURL, enc, aesErr := media.ParseAESGCMURL(rawURL)
				if aesErr != nil {
					event.Unsupported = append(event.Unsupported, "unsafe-attachment")
					continue
				}
				att := media.Attachment{
					URL:        httpURL,
					Filename:   attachmentFilename(httpURL, explicitName),
					Encryption: enc,
				}
				if err := att.Validate(media.DefaultMaxFileSize, opts.AllowHTTP); err != nil {
					event.Unsupported = append(event.Unsupported, "unsafe-attachment")
					continue
				}
				attachments = appendUniqueAttachment(attachments, att)
				continue
			}
			att := media.Attachment{
				URL:      rawURL,
				Filename: attachmentFilename(rawURL, explicitName),
			}
			if err := att.Validate(media.DefaultMaxFileSize, opts.AllowHTTP); err != nil {
				event.Unsupported = append(event.Unsupported, "unsafe-attachment")
				continue
			}
			attachments = appendUniqueAttachment(attachments, att)
		}
		bodyConsumed := false
		if event.Kind == messaging.EventMessage && body != "" && opts.Decrypted {
			if httpURL, enc, ok := media.ParseAESGCMBody(body); ok {
				att := media.Attachment{
					URL:        httpURL,
					Filename:   attachmentFilename(httpURL, ""),
					Encryption: enc,
				}
				if err := att.Validate(media.DefaultMaxFileSize, opts.AllowHTTP); err != nil {
					event.Unsupported = append(event.Unsupported, "unsafe-attachment")
				} else {
					attachments = appendUniqueAttachment(attachments, att)
					bodyConsumed = true
				}
			}
		}
		if event.Kind == messaging.EventMessage && body != "" && !bodyConsumed {
			trimmed := strings.TrimSpace(body)
			for _, att := range attachments {
				if att.Encryption == nil && att.URL == trimmed {
					bodyConsumed = true
					break
				}
			}
		}
		if bodyConsumed {
			event.Body = ""
			event.Formatting = nil
			event.ReplyFallback = nil
		}
		event.Attachments = attachments
	}
	if inner.Child(NSFileShare, "file-sharing") != nil {
		event.Unsupported = append(event.Unsupported, "xep-0447-file-sharing")
	}
	if len(event.Unsupported) > 0 && event.Kind == messaging.EventMessage {
		event.Unsupported = dedupeStrings(event.Unsupported)
	}
	if event.Kind == messaging.EventMessage && event.Body == "" && len(event.Attachments) == 0 && len(event.Unsupported) == 0 {
		// System-only messages and MUC subjects have no user content.
		return nil, ErrNotMessage
	}
	if err := event.Validate(); err != nil {
		return nil, err
	}
	return event, nil
}

func decodeReplyReference(inner *Element) (string, identity.JID) {
	if inner == nil {
		return "", identity.JID{}
	}
	reply := inner.Child(NSReply, "reply")
	if reply == nil {
		return "", identity.JID{}
	}
	id := boundedID(reply.Attr("id"))
	if id == "" {
		return "", identity.JID{}
	}
	var to identity.JID
	if rawTo := reply.Attr("to"); rawTo != "" && len(rawTo) <= messaging.MaxIDBytes {
		if parsed, err := identity.ParseJID(rawTo); err == nil {
			to = parsed
		}
	}
	return id, to
}

// OuterReply is XEP-0461 reply metadata carried outside an encrypted payload.
// Legacy OMEMO 0.3 encrypts only the body, so clients place reply metadata in
// the outer stanza. The metadata is not authenticated; callers must prefer
// reply metadata decrypted from an authenticated OMEMO 2 SCE payload.
type OuterReply struct {
	ID       string
	To       identity.JID
	Fallback []messaging.TextRange
}

// DecodeOuterReply extracts XEP-0461 reply metadata and XEP-0428 fallback
// regions from the outer stanza of an encrypted message. body is the
// decrypted plaintext body, used to bind fallback code-point ranges.
func DecodeOuterReply(inner *Element, body string) *OuterReply {
	id, to := decodeReplyReference(inner)
	if id == "" {
		return nil
	}
	return &OuterReply{
		ID:       id,
		To:       to,
		Fallback: replyFallbackRanges(inner, body),
	}
}

// DecodeOuterCorrection extracts XEP-0308 correction target metadata carried
// outside an encrypted payload. Legacy OMEMO encrypts only the body, so
// clients that send corrections there place <replace/> in the outer stanza.
// The metadata is not authenticated; callers must prefer correction metadata
// decrypted from an authenticated OMEMO 2 SCE payload.
func DecodeOuterCorrection(inner *Element) string {
	if inner == nil || retractionTarget(inner) != "" {
		return ""
	}
	return boundedID(correctionTarget(inner))
}

// replyFallbackRanges extracts the XEP-0428 compatibility fallback regions
// for an XEP-0461 reply. If a client did not send an explicit fallback marker,
// a conservative leading "> " quote block is recognized as the common legacy
// fallback style. Ranges are Unicode code point offsets, matching XEP-0428's
// XEP-0426 character counting.
func replyFallbackRanges(inner *Element, body string) []messaging.TextRange {
	runes := []rune(body)
	if len(runes) == 0 {
		return nil
	}
	var ranges []messaging.TextRange
	for _, fallback := range inner.ChildrenNamed(NSFallback, "fallback") {
		if forSpec := fallback.Attr("for"); forSpec != "" && forSpec != NSReply {
			continue
		}
		if len(fallback.Children) == 0 {
			ranges = append(ranges, messaging.TextRange{Start: 0, End: len(runes)})
			continue
		}
		bodies := fallback.ChildrenNamed(NSFallback, "body")
		if len(bodies) == 0 {
			// A fallback that only marks <subject/> does not describe a body
			// region; eliminating the body would lose user content.
			continue
		}
		for _, bodyPart := range bodies {
			if len(bodyPart.Children) > 0 || strings.TrimSpace(bodyPart.Text) != "" {
				continue
			}
			start, end := 0, len(runes)
			if raw, ok := attrPresent(bodyPart, "start"); ok {
				parsed, err := strconv.ParseUint(raw, 10, 31)
				if err != nil {
					continue
				}
				start = int(parsed)
			}
			if raw, ok := attrPresent(bodyPart, "end"); ok {
				parsed, err := strconv.ParseUint(raw, 10, 31)
				if err != nil {
					continue
				}
				end = int(parsed)
			}
			if end > len(runes) || start >= end {
				continue
			}
			ranges = append(ranges, messaging.TextRange{Start: start, End: end})
		}
	}
	if len(ranges) > 0 {
		return normalizeFallbackRanges(ranges, len(runes))
	}
	return leadingQuoteFallbackRanges(runes)
}

func attrPresent(el *Element, local string) (string, bool) {
	for _, attr := range el.Attrs {
		if attr.Name.Space == "" && attr.Name.Local == local {
			return attr.Value, true
		}
	}
	return "", false
}

func normalizeFallbackRanges(ranges []messaging.TextRange, bodyLen int) []messaging.TextRange {
	sort.Slice(ranges, func(i, j int) bool {
		if ranges[i].Start != ranges[j].Start {
			return ranges[i].Start < ranges[j].Start
		}
		return ranges[i].End < ranges[j].End
	})
	out := make([]messaging.TextRange, 0, len(ranges))
	for _, r := range ranges {
		if r.Start < 0 || r.End <= r.Start || r.End > bodyLen {
			continue
		}
		if len(out) > 0 && r.Start <= out[len(out)-1].End {
			if r.End > out[len(out)-1].End {
				out[len(out)-1].End = r.End
			}
			continue
		}
		out = append(out, r)
		if len(out) == messaging.MaxReplyFallbackRanges {
			break
		}
	}
	return out
}

func leadingQuoteFallbackRanges(runes []rune) []messaging.TextRange {
	pos := 0
	found := false
	blankUsed := false
	for pos < len(runes) {
		lineStart := pos
		for pos < len(runes) && runes[pos] != '\n' {
			pos++
		}
		lineEnd := pos
		if lineEnd > lineStart && runes[lineEnd-1] == '\r' {
			lineEnd--
		}
		next := pos
		if next < len(runes) && runes[next] == '\n' {
			next++
		}
		line := string(runes[lineStart:lineEnd])
		if strings.HasPrefix(line, "> ") || line == ">" {
			found = true
			blankUsed = false
			pos = next
			continue
		}
		if found && !blankUsed && strings.TrimSpace(line) == "" {
			blankUsed = true
			pos = next
			continue
		}
		pos = lineStart
		break
	}
	if !found || pos == 0 || strings.TrimSpace(string(runes[pos:])) == "" {
		return nil
	}
	return []messaging.TextRange{{Start: 0, End: pos}}
}

func childAttr(el *Element, space, child, attr string) string {
	c := el.Child(space, child)
	if c == nil {
		return ""
	}
	return c.Attr(attr)
}

func attachmentFilename(rawURL, explicit string) string {
	if name := media.SafeFilename(explicit); name != "" {
		return name
	}
	u, err := url.Parse(rawURL)
	if err != nil || u.Path == "" {
		return ""
	}
	base := path.Base(u.Path)
	if base == "." || base == "/" {
		return ""
	}
	return media.SafeFilename(base)
}

func sameAttachmentEncryption(a, b *media.AttachmentEncryption) bool {
	if a == nil || b == nil {
		return a == b
	}
	return a.Scheme == b.Scheme && bytes.Equal(a.Key, b.Key) && bytes.Equal(a.IV, b.IV)
}

func appendUniqueAttachment(attachments []media.Attachment, att media.Attachment) []media.Attachment {
	for i := range attachments {
		if attachments[i].URL == att.URL && sameAttachmentEncryption(attachments[i].Encryption, att.Encryption) {
			if attachments[i].Filename == "" {
				attachments[i].Filename = att.Filename
			}
			return attachments
		}
	}
	return append(attachments, att)
}

func retractionTarget(el *Element) string {
	for _, space := range []string{NSRetract1, NSRetract0} {
		if target := childAttr(el, space, "retract", "id"); target != "" {
			return target
		}
	}
	return ""
}

func correctionTarget(el *Element) string {
	return childAttr(el, NSCorrection, "replace", "id")
}

func chatState(el *Element) string {
	for _, state := range []string{"composing", "paused", "active", "inactive", "gone"} {
		if el.Child(NSChatStates, state) != nil {
			return state
		}
	}
	return ""
}

func hasEncryptedContent(el *Element) bool {
	for _, child := range el.Children {
		if child.Name.Local == "encrypted" {
			return true
		}
	}
	return false
}

func encryptedName(el *Element) string {
	for _, child := range el.Children {
		if child.Name.Local == "encrypted" {
			if child.Name.Space == "" {
				return "encrypted:unknown-namespace"
			}
			if len(child.Name.Space) > 256 {
				return "encrypted:unknown-namespace"
			}
			return "encrypted:" + child.Name.Space
		}
	}
	return "encrypted:unknown-namespace"
}

// decodeXHTML extracts the XHTML-IM body as a bounded sanitized document. The
// ordinary body remains authoritative for clients that do not render markup.
func decodeXHTML(msg *Element) *formatting.Document {
	htmlPart := msg.Child(NSXHTMLIM, "html")
	if htmlPart == nil {
		return nil
	}
	body := htmlPart.Child(NSXHTML, "body")
	if body == nil {
		return nil
	}
	var buf bytes.Buffer
	for _, part := range body.Parts {
		if part.Element != nil {
			writeXHTMLPart(&buf, part.Element, 0)
		} else if part.Text != "" {
			_ = xml.EscapeText(&buf, []byte(part.Text))
		}
	}
	if buf.Len() == 0 || buf.Len() > formatting.MaxSourceBytes {
		return nil
	}
	doc, err := formatting.Parse("<body>" + buf.String() + "</body>")
	if err != nil {
		return nil
	}
	return doc
}

func writeXHTMLPart(buf *bytes.Buffer, el *Element, depth int) {
	if depth > formatting.MaxDepth || buf.Len() > formatting.MaxSourceBytes {
		return
	}
	name := strings.ToLower(el.Name.Local)
	if name == "body" || el.Name.Space != NSXHTML {
		// Unknown namespaces are unwrapped; their text can still be shown.
		writeXHTMLParts(buf, el.Parts, el.Text, depth)
		return
	}
	buf.WriteByte('<')
	buf.WriteString(name)
	if name == "a" {
		if href := el.Attr("href"); href != "" {
			buf.WriteString(` href="`)
			_ = xml.EscapeText(buf, []byte(href))
			buf.WriteByte('"')
		}
	}
	buf.WriteByte('>')
	writeXHTMLParts(buf, el.Parts, el.Text, depth)
	buf.WriteString("</")
	buf.WriteString(name)
	buf.WriteByte('>')
}

func writeXHTMLParts(buf *bytes.Buffer, parts []Part, fallback string, depth int) {
	if len(parts) == 0 {
		_ = xml.EscapeText(buf, []byte(fallback))
		return
	}
	for _, part := range parts {
		if part.Element != nil {
			writeXHTMLPart(buf, part.Element, depth+1)
		} else {
			_ = xml.EscapeText(buf, []byte(part.Text))
		}
	}
}

func dedupeStrings(in []string) []string {
	seen := make(map[string]struct{}, len(in))
	out := in[:0]
	for _, s := range in {
		if _, ok := seen[s]; ok {
			continue
		}
		seen[s] = struct{}{}
		out = append(out, s)
	}
	return out
}

// MAMFin describes the end of a MAM page.
type MAMFin struct {
	QueryID  string
	Complete bool
	First    string
	Last     string
	Count    int
}

func DecodeMAMFin(el *Element) (*MAMFin, bool) {
	fin := el.Child(NSMAM, "fin")
	if fin == nil {
		return nil, false
	}
	out := &MAMFin{QueryID: fin.Attr("queryid"), Complete: fin.Attr("complete") == "true"}
	if set := fin.Child(NSMAMRSM, "set"); set != nil {
		if first := set.Child(NSMAMRSM, "first"); first != nil {
			out.First = first.Text
		}
		if last := set.Child(NSMAMRSM, "last"); last != nil {
			out.Last = last.Text
		}
		if count := set.Child(NSMAMRSM, "count"); count != nil {
			_, _ = fmt.Sscanf(strings.TrimSpace(count.Text), "%d", &out.Count)
		}
	}
	return out, true
}

// DecodeDiscoFeatures returns the feature variables from a disco#info IQ
// result. Unknown and duplicate entries are ignored, and the set is bounded.
func DecodeDiscoFeatures(iq *Element) []capabilities.Feature {
	if iq == nil {
		return nil
	}
	query := iq.Child(NSDiscoInfo, "query")
	if query == nil {
		return nil
	}
	seen := make(map[capabilities.Feature]struct{})
	out := make([]capabilities.Feature, 0, 16)
	for _, feature := range query.ChildrenNamed(NSDiscoInfo, "feature") {
		value := capabilities.Feature(strings.TrimSpace(feature.Attr("var")))
		if value == "" || len(value) > 256 || len(out) >= 256 {
			continue
		}
		if _, ok := seen[value]; ok {
			continue
		}
		seen[value] = struct{}{}
		out = append(out, value)
	}
	return out
}
