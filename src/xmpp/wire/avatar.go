package xmppwire

import (
	"crypto/sha1"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"net/http"
	"strconv"
	"strings"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
)

// MaxAvatarBytes bounds decoded avatar data before any upload or media call.
const MaxAvatarBytes = 1 << 20

const roomAvatarHashField = "muc#roominfo_avatarhash"

// DecodeRoomAvatarHash reads the XEP-0486 hash from a room disco#info result.
// The hash is evidence of current content, not a security verification; the
// downloaded bytes must still match it via ValidRoomAvatarHash.
func DecodeRoomAvatarHash(iq *Element) (string, bool) {
	if iq == nil {
		return "", false
	}
	query := iq.Child(NSDiscoInfo, "query")
	if query == nil {
		return "", false
	}
	form := ParseDataForm(query.Child(NSDataForm, "x"))
	if form == nil {
		return "", false
	}
	value := strings.ToLower(strings.TrimSpace(form.Value(roomAvatarHashField)))
	if len(value) != sha1.Size*2 {
		return "", false
	}
	if _, err := hex.DecodeString(value); err != nil {
		return "", false
	}
	return value, true
}

// BuildVCardGet requests the XEP-0054 vCard-temp of jid.
func BuildVCardGet(jid, id string) *Element {
	iq := New(NSClient, "iq").SetAttr("type", "get").SetAttr("id", id).SetAttr("to", jid)
	iq.Add(New(NSVCard, "vCard"))
	return iq
}

// DecodeVCardPhoto extracts a bounded, passive image from a XEP-0054
// vCard-temp result. Both declared and detected MIME types must be allowed.
func DecodeVCardPhoto(iq *Element) ([]byte, string, error) {
	data, mimeType, present, err := DecodeVCardPhotoMaybe(iq)
	if err != nil {
		return nil, "", err
	}
	if !present {
		return nil, "", errors.New("vCard has no photo")
	}
	return data, mimeType, nil
}

// DecodeVCardPhotoMaybe is DecodeVCardPhoto with an explicit presence result.
// A valid result without a usable PHOTO/BINVAL is reported as present=false
// without an error so callers can distinguish avatar removal from a failed
// fetch. Malformed photo data remains an error and must not clear a cached
// avatar.
func DecodeVCardPhotoMaybe(iq *Element) (data []byte, mimeType string, present bool, err error) {
	if iq == nil {
		return nil, "", false, errors.New("empty vCard response")
	}
	if strings.EqualFold(strings.TrimSpace(iq.Attr("type")), "error") {
		return nil, "", false, errors.New("vCard request failed")
	}
	vcard := iq.Child(NSVCard, "vCard")
	if vcard == nil {
		return nil, "", false, errors.New("response has no vCard")
	}
	photo := vcard.Child(NSVCard, "PHOTO")
	if photo == nil {
		return nil, "", false, nil
	}
	typeEl := photo.Child(NSVCard, "TYPE")
	bin := photo.Child(NSVCard, "BINVAL")
	if bin == nil || strings.TrimSpace(bin.Text) == "" {
		return nil, "", false, nil
	}
	if len(bin.Children) > 0 {
		return nil, "", false, errors.New("vCard photo BINVAL has child elements")
	}
	encoded := strings.Map(func(r rune) rune {
		if r == ' ' || r == '\n' || r == '\r' || r == '\t' {
			return -1
		}
		return r
	}, bin.Text)
	if len(encoded) > base64.StdEncoding.EncodedLen(MaxAvatarBytes) {
		return nil, "", false, errors.New("vCard photo is too large")
	}
	data, err = base64.StdEncoding.DecodeString(encoded)
	if err != nil || len(data) == 0 || len(data) > MaxAvatarBytes {
		return nil, "", false, errors.New("invalid or oversized vCard photo")
	}
	if typeEl != nil {
		mimeType = strings.ToLower(strings.TrimSpace(typeEl.Text))
	}
	detected := http.DetectContentType(data)
	if mimeType == "" {
		mimeType = detected
	}
	if !passiveImageMIME(mimeType, data) {
		return nil, "", false, errors.New("vCard photo is not a permitted image type")
	}
	return data, mimeType, true, nil
}

func passiveImageMIME(declared string, data []byte) bool {
	detected := http.DetectContentType(data)
	allowed := func(mime string) bool {
		switch strings.ToLower(mime) {
		case "image/png", "image/jpeg", "image/gif", "image/webp":
			return true
		}
		return false
	}
	return allowed(declared) && allowed(detected)
}

func allowedAvatarMIME(mime string) bool {
	switch strings.ToLower(strings.TrimSpace(mime)) {
	case "image/png", "image/jpeg", "image/gif", "image/webp":
		return true
	}
	return false
}

// ValidSHA1AvatarHash checks data against an XEP-0084/XEP-0153 SHA-1 avatar
// hash. Both hexadecimal cases are accepted and whitespace is ignored.
func ValidSHA1AvatarHash(data []byte, want string) bool {
	hash, ok := normalizeSHA1Hex(want)
	if !ok {
		return false
	}
	sum := sha1.Sum(data)
	return hex.EncodeToString(sum[:]) == hash
}

// ValidRoomAvatarHash checks data against the XEP-0486 SHA-1 avatar hash.
func ValidRoomAvatarHash(data []byte, want string) bool {
	return ValidSHA1AvatarHash(data, want)
}

func normalizeSHA1Hex(raw string) (string, bool) {
	value := strings.ToLower(strings.TrimSpace(raw))
	if len(value) != sha1.Size*2 {
		return "", false
	}
	if _, err := hex.DecodeString(value); err != nil {
		return "", false
	}
	return value, true
}

// ValidateAvatarImage enforces the passive-image policy for avatars submitted
// from Matrix as well as for avatars received from XMPP.
func ValidateAvatarImage(data []byte, mimeType string) error {
	if len(data) == 0 || len(data) > MaxAvatarBytes {
		return errors.New("avatar image is empty or too large")
	}
	declared := strings.ToLower(strings.TrimSpace(mimeType))
	if declared == "" {
		declared = http.DetectContentType(data)
	}
	if !passiveImageMIME(declared, data) {
		return errors.New("avatar must be a PNG, JPEG, GIF or WebP image")
	}
	return nil
}

// BuildVCardPhotoSetPreserving replaces the PHOTO while retaining only the
// simple text metadata fields the avatar extension may coexist with. Unknown
// elements and nested XML from a remote vCard are never re-emitted.
func BuildVCardPhotoSetPreserving(jid, id string, existing *Element, data []byte, mimeType string) *Element {
	iq := New(NSClient, "iq").SetAttr("type", "set").SetAttr("id", id).SetAttr("to", jid)
	vcard := copyPreservedVCardFields(existing)
	photo := New(NSVCard, "PHOTO")
	photo.Add(WithText(NSVCard, "TYPE", mimeType))
	photo.Add(WithText(NSVCard, "BINVAL", base64.StdEncoding.EncodeToString(data)))
	vcard.Add(photo)
	iq.Add(vcard)
	return iq
}

// BuildVCardPhotoClearPreserving removes PHOTO while keeping simple metadata.
func BuildVCardPhotoClearPreserving(jid, id string, existing *Element) *Element {
	iq := New(NSClient, "iq").SetAttr("type", "set").SetAttr("id", id).SetAttr("to", jid)
	iq.Add(copyPreservedVCardFields(existing))
	return iq
}

var preservedVCardElements = map[string]struct{}{
	"VERSION": {}, "FN": {}, "N": {}, "NICKNAME": {}, "BDAY": {},
	"ADR": {}, "LABEL": {}, "TEL": {}, "EMAIL": {}, "JABBERID": {}, "MAILER": {},
	"TZ": {}, "GEO": {}, "TITLE": {}, "ROLE": {}, "LOGO": {}, "AGENT": {},
	"ORG": {}, "CATEGORIES": {}, "NOTE": {}, "PRODID": {}, "REV": {},
	"SORT-STRING": {}, "SOUND": {}, "UID": {}, "URL": {}, "CLASS": {},
	"KEY": {}, "DESC": {},
	// Standard vCard-temp sub-elements.
	"GIVEN": {}, "FAMILY": {}, "MIDDLE": {}, "PREFIX": {}, "SUFFIX": {},
	"HOME": {}, "WORK": {}, "POBOX": {}, "EXTADD": {}, "STREET": {},
	"LOCALITY": {}, "REGION": {}, "PCODE": {}, "CTRY": {}, "NUMBER": {},
	"USERID": {}, "VOICE": {}, "FAX": {}, "PAGER": {}, "MSG": {},
	"CELL": {}, "VIDEO": {}, "BBS": {}, "MODEM": {}, "ISDN": {},
	"PREF": {}, "INTERNET": {}, "X400": {}, "ORGNAME": {}, "ORGUNIT": {},
	"LAT": {}, "LON": {},
}

func copyPreservedVCardFields(existing *Element) *Element {
	vcard := New(NSVCard, "vCard")
	if existing != nil {
		if old := existing.Child(NSVCard, "vCard"); old != nil {
			copyVCardChildren(vcard, old, 0)
		}
	}
	return vcard
}

func copyVCardChildren(dst, src *Element, depth int) {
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
		copied := New(NSVCard, child.Name.Local)
		if len(child.Children) == 0 {
			copied.Text = child.Text
		} else {
			copyVCardChildren(copied, child, depth+1)
		}
		dst.Add(copied)
	}
}

// VCardUpdate is the XEP-0153 avatar hash advert in a presence stanza.
// Supported distinguishes an absent update element from an empty <x/> (the
// client supports the protocol but is not ready to advertise an image).
// HasPhoto with an empty PhotoHash explicitly advertises no avatar.
type VCardUpdate struct {
	Supported bool
	HasPhoto  bool
	PhotoHash string
}

// DecodePresenceVCardUpdate parses the vcard-temp:x:update child of presence.
// Invalid hash syntax is rejected instead of being used as a cache key.
func DecodePresenceVCardUpdate(el *Element) (VCardUpdate, error) {
	var out VCardUpdate
	if el == nil || el.Name.Local != "presence" {
		return out, errors.New("not a presence stanza")
	}
	var update *Element
	for _, child := range el.Children {
		if child.Name.Space != NSVCardUpdate || child.Name.Local != "x" {
			continue
		}
		if update != nil {
			return out, errors.New("presence has multiple vCard update elements")
		}
		update = child
	}
	if update == nil {
		return out, nil
	}
	out.Supported = true
	if len(update.Attrs) > 0 {
		return out, errors.New("vCard update element has attributes")
	}
	for _, child := range update.Children {
		if child.Name.Space != NSVCardUpdate || child.Name.Local != "photo" {
			continue
		}
		if out.HasPhoto {
			return out, errors.New("vCard update has multiple photo elements")
		}
		if len(child.Attrs) > 0 || len(child.Children) > 0 {
			return out, errors.New("vCard update photo has attributes or children")
		}
		hash := strings.ToLower(strings.TrimSpace(child.Text))
		if hash != "" {
			if _, ok := normalizeSHA1Hex(hash); !ok {
				return out, errors.New("vCard update photo hash is invalid")
			}
		}
		out.HasPhoto = true
		out.PhotoHash = hash
	}
	return out, nil
}

// AddVCardUpdatePresence appends a XEP-0153 update element to a presence
// stanza. An empty photoHash with advertisePhoto=true advertises removal;
// advertisePhoto=false sends the empty "not ready" update element.
func AddVCardUpdatePresence(out *Element, photoHash string, advertisePhoto bool) {
	if out == nil {
		return
	}
	x := New(NSVCardUpdate, "x")
	if advertisePhoto {
		photo := New(NSVCardUpdate, "photo")
		if hash, ok := normalizeSHA1Hex(photoHash); ok {
			photo.Text = hash
		}
		x.Add(photo)
	}
	out.Add(x)
}

// AvatarInfo is one XEP-0084 metadata <info/> entry.
type AvatarInfo struct {
	ID       string
	MIMEType string
	Bytes    int
	Width    int
	Height   int
	URL      string
}

// AvatarMetadata is a parsed XEP-0084 metadata payload. An empty Infos slice
// is the protocol's avatar-disabled state.
type AvatarMetadata struct {
	Infos []AvatarInfo
}

// BuildAvatarMetadata builds the XEP-0084 metadata payload for image data.
// Item IDs are the lowercase SHA-1 hash of the image bytes.
func BuildAvatarMetadata(data []byte, mimeType string) *Element {
	meta := New(NSUserAvatarMetadata, "metadata")
	info := New(NSUserAvatarMetadata, "info").
		SetAttr("id", SHA1Hex(data)).
		SetAttr("type", strings.ToLower(strings.TrimSpace(mimeType))).
		SetAttr("bytes", strconv.Itoa(len(data)))
	meta.Add(info)
	return meta
}

// BuildEmptyAvatarMetadata builds the XEP-0084 avatar-disabled payload.
func BuildEmptyAvatarMetadata() *Element {
	return New(NSUserAvatarMetadata, "metadata")
}

// BuildAvatarData builds the XEP-0084 base64 avatar data payload.
func BuildAvatarData(data []byte) *Element {
	return WithText(NSUserAvatarData, "data", base64.StdEncoding.EncodeToString(data))
}

// SHA1Hex returns the lowercase hexadecimal SHA-1 hash of data.
func SHA1Hex(data []byte) string {
	sum := sha1.Sum(data)
	return hex.EncodeToString(sum[:])
}

// DecodeAvatarMetadata parses an XEP-0084 <metadata/> element. Malformed or
// unsupported info entries are ignored; no unbounded attribute text is kept.
func DecodeAvatarMetadata(el *Element) (*AvatarMetadata, error) {
	if el == nil || el.Name.Space != NSUserAvatarMetadata || el.Name.Local != "metadata" {
		return nil, errors.New("not an XEP-0084 metadata element")
	}
	out := &AvatarMetadata{}
	seen := make(map[string]struct{})
	for _, child := range el.Children {
		if child.Name.Space != NSUserAvatarMetadata || child.Name.Local != "info" {
			continue
		}
		if len(child.Children) > 0 || strings.TrimSpace(child.Text) != "" {
			continue
		}
		id, ok := normalizeSHA1Hex(child.Attr("id"))
		if !ok {
			continue
		}
		mime := strings.ToLower(strings.TrimSpace(child.Attr("type")))
		if !allowedAvatarMIME(mime) {
			continue
		}
		bytesText := strings.TrimSpace(child.Attr("bytes"))
		if bytesText == "" {
			continue
		}
		bytesLen, err := strconv.Atoi(bytesText)
		if err != nil || bytesLen <= 0 || bytesLen > MaxAvatarBytes {
			continue
		}
		key := id + "\x00" + mime
		if _, duplicate := seen[key]; duplicate {
			continue
		}
		seen[key] = struct{}{}
		info := AvatarInfo{ID: id, MIMEType: mime, Bytes: bytesLen}
		if raw := strings.TrimSpace(child.Attr("width")); raw != "" {
			if width, err := strconv.ParseUint(raw, 10, 16); err == nil {
				info.Width = int(width)
			}
		}
		if raw := strings.TrimSpace(child.Attr("height")); raw != "" {
			if height, err := strconv.ParseUint(raw, 10, 16); err == nil {
				info.Height = int(height)
			}
		}
		if raw := strings.TrimSpace(child.Attr("url")); raw != "" && (strings.HasPrefix(strings.ToLower(raw), "http://") || strings.HasPrefix(strings.ToLower(raw), "https://")) {
			if len(raw) <= 2048 && !hasControlBytes(raw) {
				info.URL = raw
			}
		}
		out.Infos = append(out.Infos, info)
	}
	return out, nil
}

func hasControlBytes(value string) bool {
	for _, r := range value {
		if r < 0x20 || r == 0x7f {
			return true
		}
	}
	return false
}

// SelectAvatarInfo chooses the best supported XEP-0084 info entry. PNG is
// preferred because XEP-0084 requires it, followed by the other allowed
// passive image types.
func SelectAvatarInfo(meta *AvatarMetadata) (AvatarInfo, bool) {
	if meta == nil {
		return AvatarInfo{}, false
	}
	rank := func(mime string) int {
		switch mime {
		case "image/png":
			return 0
		case "image/jpeg":
			return 1
		case "image/gif":
			return 2
		case "image/webp":
			return 3
		}
		return 99
	}
	bestRank := 99
	var best AvatarInfo
	for _, info := range meta.Infos {
		if info.Bytes <= 0 || info.Bytes > MaxAvatarBytes {
			continue
		}
		if r := rank(info.MIMEType); r < bestRank {
			bestRank = r
			best = info
		}
	}
	return best, bestRank != 99
}

// DecodePubSubAvatarMetadata extracts metadata from a PEP/pubsub items
// result. A result without items or with an empty <metadata/> payload means
// no avatar is currently published.
func DecodePubSubAvatarMetadata(iq *Element) (*AvatarMetadata, error) {
	if iq == nil || strings.EqualFold(strings.TrimSpace(iq.Attr("type")), "error") {
		return nil, errors.New("pubsub metadata IQ failed")
	}
	items, err := pubSubItems(iq, NSUserAvatarMetadata)
	if err != nil {
		return nil, err
	}
	out := &AvatarMetadata{}
	seen := make(map[string]struct{})
	for _, item := range items {
		metaEl := item.Child(NSUserAvatarMetadata, "metadata")
		if metaEl == nil {
			continue
		}
		meta, err := DecodeAvatarMetadata(metaEl)
		if err != nil {
			continue
		}
		for _, info := range meta.Infos {
			key := info.ID + "\x00" + info.MIMEType
			if _, ok := seen[key]; ok {
				continue
			}
			seen[key] = struct{}{}
			out.Infos = append(out.Infos, info)
		}
	}
	return out, nil
}

// DecodePubSubAvatarData extracts bounded image bytes from a PEP/pubsub data
// items result and verifies the item ID against the SHA-1 of the bytes.
func DecodePubSubAvatarData(iq *Element, wantID string) ([]byte, string, error) {
	if iq == nil || strings.EqualFold(strings.TrimSpace(iq.Attr("type")), "error") {
		return nil, "", errors.New("pubsub avatar data IQ failed")
	}
	want, wantValid := normalizeSHA1Hex(wantID)
	items, err := pubSubItems(iq, NSUserAvatarData)
	if err != nil {
		return nil, "", err
	}
	for _, item := range items {
		itemID, itemValid := normalizeSHA1Hex(item.Attr("id"))
		if wantValid && (!itemValid || itemID != want) {
			continue
		}
		dataEl := item.Child(NSUserAvatarData, "data")
		if dataEl == nil || len(dataEl.Children) > 0 || len(dataEl.Attrs) > 0 {
			continue
		}
		encoded := strings.Map(func(r rune) rune {
			if r == ' ' || r == '\n' || r == '\r' || r == '\t' {
				return -1
			}
			return r
		}, dataEl.Text)
		if len(encoded) == 0 || len(encoded) > base64.StdEncoding.EncodedLen(MaxAvatarBytes) {
			return nil, "", errors.New("invalid or oversized XEP-0084 avatar data")
		}
		data, err := base64.StdEncoding.DecodeString(encoded)
		if err != nil || len(data) == 0 || len(data) > MaxAvatarBytes {
			return nil, "", errors.New("invalid or oversized XEP-0084 avatar data")
		}
		if itemValid && !ValidSHA1AvatarHash(data, itemID) {
			return nil, "", errors.New("XEP-0084 avatar data does not match item id")
		}
		if wantValid && !ValidSHA1AvatarHash(data, want) {
			return nil, "", errors.New("XEP-0084 avatar data does not match metadata id")
		}
		detected := http.DetectContentType(data)
		if !passiveImageMIME(detected, data) {
			return nil, "", errors.New("XEP-0084 avatar is not a permitted image type")
		}
		return data, detected, nil
	}
	return nil, "", errors.New("XEP-0084 avatar data item not found")
}

// AvatarPEPEvent is a XEP-0163 pubsub event notification for an avatar node.
type AvatarPEPEvent struct {
	From     identity.JID
	Node     string
	Metadata *AvatarMetadata
}

// DecodeAvatarPEPEvent detects an avatar PEP event notification in a message
// stanza. It only trusts the envelope sender and node name; payload content is
// a hint and must be verified by fetching from the sender.
func DecodeAvatarPEPEvent(el *Element) (*AvatarPEPEvent, bool) {
	if el == nil || el.Name.Local != "message" {
		return nil, false
	}
	eventEl := el.Child(NSPubSubEvent, "event")
	if eventEl == nil {
		return nil, false
	}
	from, err := identity.ParseJID(el.Attr("from"))
	if err != nil {
		return nil, false
	}
	for _, items := range eventEl.ChildrenNamed(NSPubSubEvent, "items") {
		node := items.Attr("node")
		if node != NSUserAvatarMetadata && node != NSUserAvatarData {
			continue
		}
		evt := &AvatarPEPEvent{From: from.Bare(), Node: node}
		if node == NSUserAvatarMetadata {
			var meta *AvatarMetadata
			for _, item := range items.ChildrenNamed(NSPubSubEvent, "item") {
				metaEl := item.Child(NSUserAvatarMetadata, "metadata")
				if metaEl == nil {
					continue
				}
				if parsed, err := DecodeAvatarMetadata(metaEl); err == nil {
					if meta == nil {
						meta = &AvatarMetadata{}
					}
					meta.Infos = append(meta.Infos, parsed.Infos...)
				}
			}
			evt.Metadata = meta
		}
		return evt, true
	}
	return nil, false
}

// BuildPubSubSubscribe requests a subscription to one pubsub/PEP node.
func BuildPubSubSubscribe(to, node, jid, id string) *Element {
	iq := New(NSClient, "iq").SetAttr("type", "set").SetAttr("id", id)
	if to != "" {
		iq.SetAttr("to", to)
	}
	subscribe := New(NSPubSub, "subscribe").SetAttr("node", node).SetAttr("jid", jid)
	iq.Add(New(NSPubSub, "pubsub").Add(subscribe))
	return iq
}
