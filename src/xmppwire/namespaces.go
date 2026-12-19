package xmppwire

import "encoding/xml"

// XML namespaces used by the bridge and the XEPs it understands.
const (
	NSClient           = "jabber:client"
	NSPing             = "urn:xmpp:ping"
	NSStanzaID         = "urn:xmpp:sid:0"
	NSDelay            = "urn:xmpp:delay"
	NSReceipts         = "urn:xmpp:receipts"
	NSMarkers          = "urn:xmpp:chat-markers:0"
	NSChatStates       = "http://jabber.org/protocol/chatstates"
	NSReactions        = "urn:xmpp:reactions:0"
	NSCorrection       = "urn:xmpp:message-correct:0"
	NSReply            = "urn:xmpp:reply:0"
	NSFallback         = "urn:xmpp:fallback:0"
	NSRetract1         = "urn:xmpp:message-retract:1"
	NSRetract0         = "urn:xmpp:message-retract:0"
	NSCarbons          = "urn:xmpp:carbons:2"
	NSBlocking         = "urn:xmpp:blocking"
	NSForward          = "urn:xmpp:forward:0"
	NSMAM              = "urn:xmpp:mam:2"
	NSMAMRSM           = "http://jabber.org/protocol/rsm"
	NSMUC              = "http://jabber.org/protocol/muc"
	NSMUCUser          = "http://jabber.org/protocol/muc#user"
	NSDiscoInfo        = "http://jabber.org/protocol/disco#info"
	NSDiscoItems       = "http://jabber.org/protocol/disco#items"
	NSVCard            = "vcard-temp"
	NSDataForm         = "jabber:x:data"
	NSOOB              = "jabber:x:oob"
	NSFileShare        = "urn:xmpp:sfs:0"
	NSHTTPUpload       = "urn:xmpp:http:upload:0"
	NSStreamManagement = "urn:xmpp:sm:3"
	NSXHTMLIM          = "http://jabber.org/protocol/xhtml-im"
	NSXHTML            = "http://www.w3.org/1999/xhtml"
	NSPubSub           = "http://jabber.org/protocol/pubsub"
	NSPubSubEvent      = "http://jabber.org/protocol/pubsub#event"
	NSPubSubOwner      = "http://jabber.org/protocol/pubsub#owner"
	NSHints            = "urn:xmpp:hints"
	NSOMEMO2           = "urn:xmpp:omemo:2"
	NSSCE              = "urn:xmpp:sce:1"
	NSLegacyOMEMO      = "eu.siacs.conversations.axolotl"
)

func New(space, local string) *Element {
	return &Element{Name: xml.Name{Space: space, Local: local}}
}

func WithText(space, local, text string) *Element {
	el := New(space, local)
	el.Text = text
	return el
}

func (e *Element) SetAttr(local, value string) *Element {
	e.Attrs = append(e.Attrs, xml.Attr{Name: xml.Name{Local: local}, Value: value})
	return e
}

func (e *Element) Add(children ...*Element) *Element {
	e.Children = append(e.Children, children...)
	return e
}
