package xmppwire

import (
	"encoding/xml"
	"errors"
	"fmt"
	"strings"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/formatting"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/media"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/messaging"
)

// BuildMessage converts a validated outbound event into a message stanza.
// Chat routing is derived from the event; the caller supplies no raw XML.
func BuildMessage(event *messaging.Event) (*Element, error) {
	if event == nil {
		return nil, errors.New("nil message")
	}
	if err := event.Validate(); err != nil {
		return nil, err
	}
	if event.OriginID == "" {
		return nil, errors.New("outbound event requires an origin ID")
	}
	msg, err := buildMessageEnvelope(event)
	if err != nil {
		return nil, err
	}
	if err := buildMessageContent(msg, event, false); err != nil {
		return nil, err
	}
	return msg, nil
}

// BuildMessageBody returns the XMPP message body for an outbound event.
// Attachments use their download URL as the body so clients such as Gajim,
// which require body text to render a message, can display them. Encrypted
// attachments yield an aesgcm:// URL only when allowEncrypted is true; the
// plaintext builder must never leak the key fragment.
func BuildMessageBody(event *messaging.Event, allowEncrypted bool) (string, error) {
	if event == nil {
		return "", errors.New("nil message")
	}
	if err := event.Validate(); err != nil {
		return "", err
	}
	return messageBody(event, allowEncrypted)
}

func messageBody(event *messaging.Event, allowEncrypted bool) (string, error) {
	if event.Kind != messaging.EventMessage {
		return event.Body, nil
	}
	if len(event.Attachments) == 0 {
		return event.Body, nil
	}
	if len(event.Attachments) > 1 {
		return "", errors.New("OOB carries one attachment per XMPP message")
	}
	att := event.Attachments[0]
	if att.Encrypted() {
		if !allowEncrypted {
			return "", errors.New("encrypted attachment requires OMEMO")
		}
		return media.FormatAESGCMURL(att.URL, att.Encryption.IV, att.Encryption.Key)
	}
	return att.URL, nil
}

func buildMessageEnvelope(event *messaging.Event) (*Element, error) {
	msg := New(NSClient, "message")
	switch event.Chat.Kind {
	case messaging.ChatPM:
		if event.DeliveryTarget.IsZero() || !event.DeliveryTarget.Bare().EqualBare(event.Chat.Peer) || event.DeliveryTarget.Resource == "" {
			return nil, errors.New("private message requires a current room occupant target")
		}
		msg.SetAttr("to", event.DeliveryTarget.String())
		msg.SetAttr("type", "chat")
	case messaging.ChatGroup:
		msg.SetAttr("to", event.Chat.Peer.String())
		msg.SetAttr("type", "groupchat")
	default:
		msg.SetAttr("to", event.Chat.Peer.String())
		msg.SetAttr("type", "chat")
	}
	stanzaID := event.OriginID
	if stanzaID == "" {
		stanzaID = event.RemoteID
	}
	msg.SetAttr("id", stanzaID)
	msg.Add(New(NSStanzaID, "origin-id").SetAttr("id", event.OriginID))
	if event.Kind == messaging.EventMessage {
		// Receipt and chat-marker hints are stanza-level metadata and must be
		// visible before decryption so OMEMO legacy and OMEMO 2 peers with
		// different content inspection order still request/send receipts.
		if event.Markable {
			msg.Add(New(NSMarkers, "markable"))
		}
		if event.ReceiptRequested {
			msg.Add(New(NSReceipts, "request"))
		}
	}
	return msg, nil
}

// addReplyElement adds XEP-0461 reply metadata to an already-built message.
// It is shared by plaintext and legacy OMEMO builders so both use the same
// author handling. No empty <fallback/> is emitted: per XEP-0428 that would
// mark the entire body as fallback and hide real content from clients.
func addReplyElement(msg *Element, event *messaging.Event) {
	if msg == nil || event == nil || event.ReplyTo == "" {
		return
	}
	reply := New(NSReply, "reply").SetAttr("id", event.ReplyTo)
	// XEP-0461's "to" names the author of the referenced message. The
	// connector supplies that address; in an anonymous MUC it may be omitted
	// rather than leaking the room or a hidden JID.
	if !event.ReplyToJID.IsZero() {
		reply.SetAttr("to", event.ReplyToJID.String())
	}
	msg.Add(reply)
}

func buildMessageContent(msg *Element, event *messaging.Event, allowEncrypted bool) error {
	switch event.Kind {
	case messaging.EventMessage:
		body, err := messageBody(event, allowEncrypted)
		if err != nil {
			return err
		}
		addMessageBody(msg, body, event.Formatting, len(event.Attachments) == 0)
		addReplyElement(msg, event)
		if len(event.Attachments) > 1 {
			return errors.New("OOB carries one attachment per XMPP message")
		}
		for _, att := range event.Attachments {
			attURL, err := att.ContentURL(allowEncrypted)
			if err != nil {
				return err
			}
			oob := New(NSOOB, "x").SetAttr("filename", att.Filename)
			oob.Add(WithText(NSOOB, "url", attURL))
			msg.Add(oob)
		}
	case messaging.EventEdit:
		if event.Body == "" {
			return errors.New("edit requires a body")
		}
		addMessageBody(msg, event.Body, event.Formatting, true)
		msg.Add(New(NSCorrection, "replace").SetAttr("id", event.Replaces))
		msg.Add(New(NSFallback, "fallback").SetAttr("for", NSCorrection))
	case messaging.EventRetraction:
		msg.Add(New(NSRetract1, "retract").SetAttr("id", event.Retracts))
		msg.Add(New(NSFallback, "fallback").SetAttr("for", NSRetract1))
		// Fallback text for clients that do not understand retractions.
		msg.Add(WithText(NSClient, "body", "This message was retracted."))
	case messaging.EventReactions:
		reactions := New(NSReactions, "reactions").SetAttr("id", event.ReactsTo)
		for _, r := range event.Reactions {
			reactions.Add(WithText(NSReactions, "reaction", r))
		}
		msg.Add(reactions)
		msg.Add(New(NSFallback, "fallback").SetAttr("for", NSReactions))
	case messaging.EventReceipt:
		msg.Add(New(NSReceipts, "received").SetAttr("id", event.ReceiptFor))
	case messaging.EventReadMarker:
		msg.Add(New(NSMarkers, "displayed").SetAttr("id", event.ReceiptFor))
	case messaging.EventSubject:
		msg.Add(WithText(NSClient, "subject", event.Body))
	default:
		return fmt.Errorf("unsupported outbound event kind %q", event.Kind)
	}
	return nil
}

// BuildMessageContent returns the content children for an event inside a
// synthetic jabber:client message element. OMEMO 2 wraps these in an SCE
// envelope instead of sending them in clear text.
func BuildMessageContent(event *messaging.Event) (*Element, error) {
	if event == nil {
		return nil, errors.New("nil message")
	}
	if err := event.Validate(); err != nil {
		return nil, err
	}
	msg := New(NSClient, "message")
	if err := buildMessageContent(msg, event, true); err != nil {
		return nil, err
	}
	return msg, nil
}

// addMessageBody emits the plain body plus the richest compatible formatting
// representations. When the formatting document can be represented exactly
// as XEP-0393 styling, the body itself carries those directives. Otherwise
// the body remains plain and an explicit <unstyled/> marker prevents styling
// clients from interpreting literal punctuation. XHTML-IM is retained for
// clients that support only the older rich-message format.
func addMessageBody(msg *Element, body string, doc *formatting.Document, allowStyling bool) {
	styled := false
	if allowStyling && doc != nil {
		if candidate, ok := formatting.RenderStyling(doc); ok {
			body = candidate
			styled = true
		}
	}
	if body != "" {
		msg.Add(WithText(NSClient, "body", body))
	}
	addXHTML(msg, doc)
	if body != "" && !styled {
		msg.Add(New(NSStyling, "unstyled"))
	}
}

// addXHTML adds an XHTML-IM representation next to the complete plain body.
// Parsing the generated fragment back into elements means the builder never
// re-emits an input tree and leaves XML escaping to the encoder.
func addXHTML(msg *Element, doc *formatting.Document) {
	if doc == nil || len(doc.Blocks) == 0 {
		return
	}
	fragment := formatting.RenderXHTML(doc)
	if fragment == "" {
		return
	}
	dec := xml.NewDecoder(strings.NewReader("<body xmlns='" + NSXHTML + "'>" + fragment + "</body>"))
	tok, err := dec.Token()
	if err != nil {
		return
	}
	start, ok := tok.(xml.StartElement)
	if !ok {
		return
	}
	body, err := ParseElement(dec, start)
	if err != nil || body == nil {
		return
	}
	htmlEl := New(NSXHTMLIM, "html").Add(body)
	msg.Add(htmlEl)
}

// BuildMAMQueryPage supports both directions. before == nil means no RSM
// before element. A pointer to an empty string requests the last page; a
// pointer to an ID requests the page before that item. after is exclusive.
func BuildMAMQueryPage(queryID, to, with string, before *string, after string, max int) *Element {
	iq := New(NSClient, "iq").SetAttr("type", "set").SetAttr("id", queryID)
	if to != "" {
		iq.SetAttr("to", to)
	}
	query := New(NSMAM, "query").SetAttr("queryid", queryID)
	if with != "" {
		form := New(NSDataForm, "x").SetAttr("type", "submit")
		form.Add(New(NSDataForm, "field").SetAttr("var", "FORM_TYPE").SetAttr("type", "hidden").
			Add(WithText(NSDataForm, "value", NSMAM)))
		form.Add(New(NSDataForm, "field").SetAttr("var", "with").Add(WithText(NSDataForm, "value", with)))
		query.Add(form)
	}
	if max > 0 || after != "" || before != nil {
		set := New(NSMAMRSM, "set")
		if max > 0 {
			set.Add(WithText(NSMAMRSM, "max", fmt.Sprintf("%d", max)))
		}
		if before != nil {
			set.Add(WithText(NSMAMRSM, "before", *before))
		}
		if after != "" {
			set.Add(WithText(NSMAMRSM, "after", after))
		}
		query.Add(set)
	}
	iq.Add(query)
	return iq
}

// BuildDiscoItems requests the items exposed by an XMPP entity.
func BuildDiscoItems(to, id string) *Element {
	iq := New(NSClient, "iq").SetAttr("type", "get").SetAttr("id", id)
	if to != "" {
		iq.SetAttr("to", to)
	}
	iq.Add(New(NSDiscoItems, "query"))
	return iq
}

// BuildDiscoInfo requests the features of an XMPP entity.
func BuildDiscoInfo(to, id string) *Element {
	iq := New(NSClient, "iq").SetAttr("type", "get").SetAttr("id", id)
	if to != "" {
		iq.SetAttr("to", to)
	}
	iq.Add(New(NSDiscoInfo, "query"))
	return iq
}

// BuildUploadSlot requests an XEP-0363 upload slot.
func BuildUploadSlot(to, id, filename, contentType string, size int64) *Element {
	iq := New(NSClient, "iq").SetAttr("type", "get").SetAttr("id", id).SetAttr("to", to)
	iq.Add(New(NSHTTPUpload, "request").
		SetAttr("filename", filename).
		SetAttr("size", fmt.Sprintf("%d", size)).
		SetAttr("content-type", contentType))
	return iq
}

// BuildCarbonsEnable requests carbons for all resources of the account.
func BuildCarbonsEnable(id string) *Element {
	iq := New(NSClient, "iq").SetAttr("type", "set").SetAttr("id", id)
	iq.Add(New(NSCarbons, "enable"))
	return iq
}

// BuildMUCJoin sends the presence that joins a room under a nick.
func BuildMUCJoin(room, nick string, historyMax int) *Element {
	return BuildMUCJoinWithPassword(room, nick, historyMax, "")
}

// BuildMUCJoinWithPassword joins a password-protected room. The password is
// sent only in the join presence and is never added to the subscription store.
func BuildMUCJoinWithPassword(room, nick string, historyMax int, password string) *Element {
	presence := New(NSClient, "presence")
	presence.SetAttr("to", room+"/"+nick)
	x := New(NSMUC, "x")
	if password != "" {
		x.Add(WithText(NSMUC, "password", password))
	}
	if historyMax >= 0 {
		// XEP-0045 §7.2.14: maxchars='0' means "no history". Emit only the
		// maxstanzas limit so positive values do not suppress the requested
		// history.
		history := New(NSMUC, "history")
		if historyMax == 0 {
			history.SetAttr("maxstanzas", "0")
		} else {
			history.SetAttr("maxstanzas", fmt.Sprintf("%d", historyMax))
		}
		x.Add(history)
	}
	presence.Add(x)
	return presence
}

// BuildMUCLeave sends unavailable presence to leave a room.
func BuildMUCLeave(room, nick string) *Element {
	presence := New(NSClient, "presence").SetAttr("to", room+"/"+nick).SetAttr("type", "unavailable")
	return presence
}

// BuildReceipt acknowledges a received message. The target is the original
// sender's full JID and raw stanza ID, not a bridge or archive ID.
func BuildReceipt(to, rawStanzaID string) *Element {
	msg := New(NSClient, "message").SetAttr("to", to).SetAttr("type", "chat")
	msg.Add(New(NSReceipts, "received").SetAttr("id", rawStanzaID))
	return msg
}

// BuildPingResult answers a server ping. IQ responses must preserve the ID and
// reverse the sender/receiver attributes.
func BuildIQResult(iq *Element) *Element {
	out := New(NSClient, "iq").SetAttr("type", "result")
	if id := iq.Attr("id"); id != "" {
		out.SetAttr("id", id)
	}
	reverseAddressing(out, iq)
	return out
}

func reverseAddressing(out, req *Element) {
	if to := req.Attr("from"); to != "" {
		out.SetAttr("to", to)
	}
	if from := req.Attr("to"); from != "" {
		out.SetAttr("from", from)
	}
}

// BuildIQError answers an IQ get without forwarding it to the engine's request
// table. The transport uses it to keep all written stanzas visible to stream
// management accounting.
func BuildIQError(req *Element, errType, condition string) *Element {
	iq := New(NSClient, "iq").SetAttr("type", "error")
	if id := req.Attr("id"); id != "" {
		iq.SetAttr("id", id)
	}
	reverseAddressing(iq, req)
	errEl := New(NSClient, "error").SetAttr("type", errType)
	errEl.Add(New("urn:ietf:params:xml:ns:xmpp-stanzas", condition))
	iq.Add(errEl)
	// RFC 6120 §8.3.1 rule 6 permits including the original request payload
	// in an error for diagnostics; correlation itself relies on the IQ id.
	for _, child := range req.Children {
		iq.Add(child)
	}
	return iq
}
