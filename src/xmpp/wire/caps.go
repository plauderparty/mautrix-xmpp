package xmppwire

import (
	"crypto/sha1"
	"encoding/base64"
	"sort"
)

const (
	// CapsNode identifies this client for XEP-0115 entity capabilities.
	CapsNode = "https://github.com/mautrix-xmpp/mautrix-xmpp"
)

// clientDiscoFeatures is the complete feature set of this client resource.
// Capability advertisement and disco#info responses share this list so a
// remote entity can validate the XEP-0115 verification string.
var clientDiscoFeatures = []string{
	NSDiscoInfo,
	NSCaps,
	NSChatStates,
	NSReceipts,
	NSMarkers,
	NSReply,
	NSCorrection,
	NSRetract1,
	NSReactions,
	NSStanzaID,
	NSOOB,
	NSStyling,
	NSMUC,
	NSPing,
	NSUserAvatarMetadata + "+notify",
	NSNick + "+notify",
}

// ClientDiscoFeatures returns a copy of the client feature list.
func ClientDiscoFeatures() []string {
	return append([]string(nil), clientDiscoFeatures...)
}

// CapsVerification computes the XEP-0115 SHA-1 verification string for a
// single identity ("client/pc//mautrix-xmpp") and the given features.
func CapsVerification(features []string) string {
	items := append([]string(nil), features...)
	sort.Strings(items)
	h := sha1.New()
	_, _ = h.Write([]byte("client/pc//mautrix-xmpp<"))
	for _, feature := range items {
		if feature == "" {
			continue
		}
		_, _ = h.Write([]byte(feature))
		_, _ = h.Write([]byte{'<'})
	}
	return base64.StdEncoding.EncodeToString(h.Sum(nil))
}

var cachedClientCapsVer = CapsVerification(clientDiscoFeatures)

// ClientCaps returns the XEP-0115 node and verification string of this client.
func ClientCaps() (node, ver string) {
	return CapsNode, cachedClientCapsVer
}

// ClientCapsNode returns the full node#ver value for disco#info queries.
func ClientCapsNode() string {
	node, ver := ClientCaps()
	return node + "#" + ver
}

// ClientCapsElement builds the XEP-0115 <c/> child for presence stanzas.
func ClientCapsElement() *Element {
	node, ver := ClientCaps()
	return New(NSCaps, "c").
		SetAttr("hash", "sha-1").
		SetAttr("node", node).
		SetAttr("ver", ver)
}
