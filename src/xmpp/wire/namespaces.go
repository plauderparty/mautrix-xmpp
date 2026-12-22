package xmppwire

import "encoding/xml"

// XML namespaces defined by the XMPP RFCs and XEPs implemented by the bridge.
// Keeping the owning specification next to each URI makes protocol audits and
// namespace-version transitions unambiguous.
const (
	NSClient             = "jabber:client"                           // RFC 6120 stanza namespace
	NSPing               = "urn:xmpp:ping"                           // XEP-0199
	NSStanzaID           = "urn:xmpp:sid:0"                          // XEP-0359
	NSDelay              = "urn:xmpp:delay"                          // XEP-0203
	NSReceipts           = "urn:xmpp:receipts"                       // XEP-0184
	NSMarkers            = "urn:xmpp:chat-markers:0"                 // XEP-0333
	NSChatStates         = "http://jabber.org/protocol/chatstates"   // XEP-0085
	NSReactions          = "urn:xmpp:reactions:0"                    // XEP-0444
	NSCorrection         = "urn:xmpp:message-correct:0"              // XEP-0308
	NSReply              = "urn:xmpp:reply:0"                        // XEP-0461
	NSFallback           = "urn:xmpp:fallback:0"                     // XEP-0428
	NSRetract1           = "urn:xmpp:message-retract:1"              // XEP-0424
	NSRetract0           = "urn:xmpp:message-retract:0"              // XEP-0424 (legacy)
	NSCarbons            = "urn:xmpp:carbons:2"                      // XEP-0280
	NSForward            = "urn:xmpp:forward:0"                      // XEP-0297
	NSMAM                = "urn:xmpp:mam:2"                          // XEP-0313
	NSMAMRSM             = "http://jabber.org/protocol/rsm"          // XEP-0059
	NSMUC                = "http://jabber.org/protocol/muc"          // XEP-0045
	NSMUCUser            = "http://jabber.org/protocol/muc#user"     // XEP-0045
	NSDirectInvite       = "jabber:x:conference"                     // XEP-0249
	NSDiscoInfo          = "http://jabber.org/protocol/disco#info"   // XEP-0030
	NSDiscoItems         = "http://jabber.org/protocol/disco#items"  // XEP-0030
	NSVCard              = "vcard-temp"                              // XEP-0054
	NSVCardUpdate        = "vcard-temp:x:update"                     // XEP-0153
	NSNick               = "http://jabber.org/protocol/nick"         // XEP-0172
	NSUserAvatarData     = "urn:xmpp:avatar:data"                    // XEP-0084
	NSUserAvatarMetadata = "urn:xmpp:avatar:metadata"                // XEP-0084
	NSCaps               = "http://jabber.org/protocol/caps"         // XEP-0115
	NSDataForm           = "jabber:x:data"                           // XEP-0004
	NSOOB                = "jabber:x:oob"                            // XEP-0066
	NSFileShare          = "urn:xmpp:sfs:0"                          // XEP-0447 (detected only)
	NSHTTPUpload         = "urn:xmpp:http:upload:0"                  // XEP-0363
	NSStreamManagement   = "urn:xmpp:sm:3"                           // XEP-0198
	NSXHTMLIM            = "http://jabber.org/protocol/xhtml-im"     // XEP-0071
	NSXHTML              = "http://www.w3.org/1999/xhtml"            // XEP-0071
	NSStyling            = "urn:xmpp:styling:0"                      // XEP-0393
	NSOccupantID         = "urn:xmpp:occupant-id:0"                  // XEP-0421
	NSPubSub             = "http://jabber.org/protocol/pubsub"       // XEP-0060
	NSPubSubEvent        = "http://jabber.org/protocol/pubsub#event" // XEP-0060
	NSPubSubOwner        = "http://jabber.org/protocol/pubsub#owner" // XEP-0060
	NSHints              = "urn:xmpp:hints"                          // XEP-0334
	NSOMEMO2             = "urn:xmpp:omemo:2"                        // XEP-0384
	NSSCE                = "urn:xmpp:sce:1"                          // XEP-0420
	NSLegacyOMEMO        = "eu.siacs.conversations.axolotl"          // legacy OMEMO 0.3
)

// New creates an empty element in the given namespace and local-name.
func New(space, local string) *Element {
	return &Element{Name: xml.Name{Space: space, Local: local}}
}

// WithText creates an element with initial text content.
func WithText(space, local, text string) *Element {
	el := New(space, local)
	el.Text = text
	return el
}

// SetAttr appends an unqualified XML attribute and returns the element for
// chaining.
func (e *Element) SetAttr(local, value string) *Element {
	e.Attrs = append(e.Attrs, xml.Attr{Name: xml.Name{Local: local}, Value: value})
	return e
}

// Add appends child elements and returns the receiver for chaining. Parsed
// elements carry mixed-content Parts, so keep both views synchronized.
func (e *Element) Add(children ...*Element) *Element {
	e.Children = append(e.Children, children...)
	if len(e.Parts) > 0 {
		for _, child := range children {
			e.Parts = append(e.Parts, Part{Element: child})
		}
	}
	return e
}
