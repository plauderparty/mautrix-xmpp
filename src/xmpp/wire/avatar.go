package xmppwire

import (
	"crypto/sha1"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"net/http"
	"strings"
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
	if iq == nil {
		return nil, "", errors.New("empty vCard response")
	}
	vcard := iq.Child(NSVCard, "vCard")
	if vcard == nil {
		return nil, "", errors.New("response has no vCard")
	}
	photo := vcard.Child(NSVCard, "PHOTO")
	if photo == nil {
		return nil, "", errors.New("vCard has no photo")
	}
	typeEl := photo.Child(NSVCard, "TYPE")
	bin := photo.Child(NSVCard, "BINVAL")
	if bin == nil || strings.TrimSpace(bin.Text) == "" {
		return nil, "", errors.New("vCard photo has no data")
	}
	encoded := strings.Map(func(r rune) rune {
		if r == ' ' || r == '\n' || r == '\r' || r == '\t' {
			return -1
		}
		return r
	}, bin.Text)
	if len(encoded) > base64.StdEncoding.EncodedLen(MaxAvatarBytes) {
		return nil, "", errors.New("vCard photo is too large")
	}
	data, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil || len(data) == 0 || len(data) > MaxAvatarBytes {
		return nil, "", errors.New("invalid or oversized vCard photo")
	}
	mimeType := ""
	if typeEl != nil {
		mimeType = strings.ToLower(strings.TrimSpace(typeEl.Text))
	}
	if mimeType == "" {
		mimeType = http.DetectContentType(data)
	}
	if !passiveImageMIME(mimeType, data) {
		return nil, "", errors.New("vCard photo is not a permitted image type")
	}
	return data, mimeType, nil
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

// ValidRoomAvatarHash checks data against the XEP-0486 SHA-1 avatar hash.
func ValidRoomAvatarHash(data []byte, want string) bool {
	sum := sha1.Sum(data)
	return strings.EqualFold(hex.EncodeToString(sum[:]), want)
}

// ValidateAvatarImage enforces the passive-image policy for avatars submitted
// from Matrix as well as for room avatars received from XMPP.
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
	vcard := New(NSVCard, "vCard")
	if existing != nil {
		if old := existing.Child(NSVCard, "vCard"); old != nil {
			for _, child := range old.Children {
				switch child.Name.Local {
				case "FN", "NICKNAME", "DESC", "URL":
					if child.Name.Space == NSVCard && len(child.Children) == 0 {
						vcard.Add(WithText(NSVCard, child.Name.Local, child.Text))
					}
				}
			}
		}
	}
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
	vcard := New(NSVCard, "vCard")
	if existing != nil {
		if old := existing.Child(NSVCard, "vCard"); old != nil {
			for _, child := range old.Children {
				switch child.Name.Local {
				case "FN", "NICKNAME", "DESC", "URL":
					if child.Name.Space == NSVCard && len(child.Children) == 0 {
						vcard.Add(WithText(NSVCard, child.Name.Local, child.Text))
					}
				}
			}
		}
	}
	iq.Add(vcard)
	return iq
}
