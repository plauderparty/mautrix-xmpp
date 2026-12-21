package media

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"unicode"
)

const (
	// EncryptionAESGCM identifies XEP-0454 OMEMO media sharing.
	EncryptionAESGCM = "aesgcm"

	// AESGCMKeySize is the 256-bit key length required by XEP-0454.
	AESGCMKeySize = 32
	// AESGCMIVSize is the 96-bit GCM nonce length required by XEP-0454.
	AESGCMIVSize = 12
	// AESGCMTagSize is the GCM authentication tag appended to the ciphertext.
	AESGCMTagSize = 16

	aesgcmFragmentLen = (AESGCMIVSize + AESGCMKeySize) * 2
	maxThumbnailBytes = 16 << 10
)

var (
	// ErrInvalidEncryption reports malformed XEP-0454 key, IV or scheme data.
	ErrInvalidEncryption = errors.New("invalid attachment encryption")
	// ErrDecryptFailed reports forged or corrupted AES-GCM ciphertext.
	ErrDecryptFailed = errors.New("encrypted attachment authentication failed")
)

// AttachmentEncryption carries the key material for an end-to-end encrypted
// attachment. It is only serialized inside outbound events and must never be
// sent to an HTTP server: the key and IV travel in the aesgcm:// URL fragment
// inside the OMEMO-protected message body.
type AttachmentEncryption struct {
	Scheme string `json:"scheme"`
	Key    []byte `json:"key"`
	IV     []byte `json:"iv"`
}

// Validate enforces the XEP-0454 AES-GCM scheme, 32-byte key and 12-byte IV.
func (e *AttachmentEncryption) Validate() error {
	if e == nil {
		return nil
	}
	if e.Scheme != EncryptionAESGCM {
		return fmt.Errorf("%w: unsupported scheme %q", ErrInvalidEncryption, e.Scheme)
	}
	if len(e.Key) != AESGCMKeySize || len(e.IV) != AESGCMIVSize {
		return fmt.Errorf("%w: invalid key or IV length", ErrInvalidEncryption)
	}
	return nil
}

func newGCM(enc *AttachmentEncryption) (cipher.AEAD, error) {
	if enc == nil {
		return nil, fmt.Errorf("%w: missing encryption parameters", ErrInvalidEncryption)
	}
	if err := enc.Validate(); err != nil {
		return nil, err
	}
	block, err := aes.NewCipher(enc.Key)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidEncryption, err)
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidEncryption, err)
	}
	return gcm, nil
}

// EncryptAESGCM encrypts data with a fresh random key and IV and returns the
// ciphertext with its GCM authentication tag appended.
func EncryptAESGCM(plaintext []byte) ([]byte, *AttachmentEncryption, error) {
	enc := &AttachmentEncryption{
		Scheme: EncryptionAESGCM,
		Key:    make([]byte, AESGCMKeySize),
		IV:     make([]byte, AESGCMIVSize),
	}
	if _, err := rand.Read(enc.Key); err != nil {
		return nil, nil, fmt.Errorf("generate attachment key: %w", err)
	}
	if _, err := rand.Read(enc.IV); err != nil {
		return nil, nil, fmt.Errorf("generate attachment IV: %w", err)
	}
	gcm, err := newGCM(enc)
	if err != nil {
		return nil, nil, err
	}
	return gcm.Seal(nil, enc.IV, plaintext, nil), enc, nil
}

// DecryptAESGCM verifies and decrypts XEP-0454 ciphertext.
func DecryptAESGCM(ciphertext []byte, enc *AttachmentEncryption) ([]byte, error) {
	gcm, err := newGCM(enc)
	if err != nil {
		return nil, err
	}
	if len(ciphertext) < gcm.Overhead() {
		return nil, fmt.Errorf("%w: ciphertext is too short", ErrDecryptFailed)
	}
	plaintext, err := gcm.Open(nil, enc.IV, ciphertext, nil)
	if err != nil {
		return nil, fmt.Errorf("%w", ErrDecryptFailed)
	}
	return plaintext, nil
}

// FormatAESGCMURL converts an HTTPS upload URL and key material to the
// aesgcm:// URL form from XEP-0454. The IV is placed before the key in the
// 88-character lowercase hex fragment.
func FormatAESGCMURL(rawURL string, iv, key []byte) (string, error) {
	if len(iv) != AESGCMIVSize || len(key) != AESGCMKeySize {
		return "", fmt.Errorf("%w: invalid key or IV length", ErrInvalidEncryption)
	}
	if rawURL == "" || strings.TrimSpace(rawURL) != rawURL || hasControl(rawURL) {
		return "", fmt.Errorf("%w: malformed upload URL", ErrUnsupportedURL)
	}
	u, err := url.Parse(rawURL)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.Fragment != "" {
		return "", fmt.Errorf("%w: encrypted upload URL must be HTTPS without credentials or fragment", ErrUnsupportedURL)
	}
	if strings.ContainsAny(u.Host, " \t\r\n") {
		return "", fmt.Errorf("%w: invalid host", ErrUnsupportedURL)
	}
	u.Scheme = "aesgcm"
	u.Fragment = hex.EncodeToString(iv) + hex.EncodeToString(key)
	u.RawFragment = ""
	return u.String(), nil
}

// ParseAESGCMURL strictly parses an XEP-0454 aesgcm:// URL. It returns the
// underlying HTTPS URL with the key fragment removed and the extracted key
// material. The fragment is never included in the returned URL.
func ParseAESGCMURL(raw string) (string, *AttachmentEncryption, error) {
	if raw == "" || strings.TrimSpace(raw) != raw || hasControl(raw) || strings.ContainsAny(raw, " \t\r\n") {
		return "", nil, fmt.Errorf("%w: malformed aesgcm URL", ErrInvalidEncryption)
	}
	u, err := url.Parse(raw)
	if err != nil || !strings.EqualFold(u.Scheme, "aesgcm") || u.Host == "" || u.Hostname() == "" || u.User != nil || u.Opaque != "" {
		return "", nil, fmt.Errorf("%w: malformed aesgcm URL", ErrInvalidEncryption)
	}
	if strings.ContainsAny(u.Host, " \t\r\n") {
		return "", nil, fmt.Errorf("%w: invalid host", ErrInvalidEncryption)
	}
	fragment := u.Fragment
	if len(fragment) != aesgcmFragmentLen {
		return "", nil, fmt.Errorf("%w: invalid aesgcm fragment length", ErrInvalidEncryption)
	}
	decoded, err := hex.DecodeString(fragment)
	if err != nil || len(decoded) != AESGCMIVSize+AESGCMKeySize {
		return "", nil, fmt.Errorf("%w: invalid aesgcm fragment", ErrInvalidEncryption)
	}
	enc := &AttachmentEncryption{
		Scheme: EncryptionAESGCM,
		IV:     append([]byte(nil), decoded[:AESGCMIVSize]...),
		Key:    append([]byte(nil), decoded[AESGCMIVSize:]...),
	}
	u.Scheme = "https"
	u.Fragment = ""
	u.RawFragment = ""
	httpURL := u.String()
	if _, err := url.ParseRequestURI(httpURL); err != nil {
		return "", nil, fmt.Errorf("%w: invalid aesgcm target", ErrInvalidEncryption)
	}
	return httpURL, enc, nil
}

// ParseAESGCMBody strictly parses a message body carrying an aesgcm:// URL
// with an optional image thumbnail data URI on a second line, as specified by
// XEP-0454. The thumbnail is validated superficially and then discarded.
func ParseAESGCMBody(body string) (string, *AttachmentEncryption, bool) {
	if body == "" || strings.Contains(body, "\r") {
		return "", nil, false
	}
	line, rest, hasNewline := strings.Cut(body, "\n")
	if hasNewline {
		if rest == "" || strings.ContainsAny(rest, "\r\n") || !validThumbnailDataURI(rest) {
			return "", nil, false
		}
	}
	httpURL, enc, err := ParseAESGCMURL(line)
	if err != nil {
		return "", nil, false
	}
	return httpURL, enc, true
}

func validThumbnailDataURI(uri string) bool {
	if len(uri) == 0 || len(uri) > maxThumbnailBytes {
		return false
	}
	if !strings.HasPrefix(uri, "data:image/") {
		return false
	}
	comma := strings.IndexByte(uri, ',')
	if comma <= len("data:image/") || comma == len(uri)-1 {
		return false
	}
	meta, payload := uri[len("data:"):comma], uri[comma+1:]
	parts := strings.Split(meta, ";")
	mimeType := strings.ToLower(strings.TrimSpace(parts[0]))
	switch mimeType {
	case "image/jpeg", "image/png", "image/gif", "image/webp":
	default:
		return false
	}
	base64Encoded := false
	for _, param := range parts[1:] {
		if strings.EqualFold(strings.TrimSpace(param), "base64") {
			base64Encoded = true
			continue
		}
		if param != "" {
			return false
		}
	}
	if base64Encoded {
		decoded, err := base64.StdEncoding.DecodeString(payload)
		return err == nil && len(decoded) > 0
	}
	decoded, err := url.PathUnescape(payload)
	if err != nil || len(decoded) == 0 {
		return false
	}
	for _, r := range decoded {
		if unicode.IsControl(r) {
			return false
		}
	}
	return true
}

// ContentURL returns the URL that belongs in an XMPP message body or OOB
// element. Encrypted attachments yield an aesgcm:// URL only when allowed;
// otherwise callers must fail closed rather than leak the key in plaintext.
func (a Attachment) ContentURL(allowEncrypted bool) (string, error) {
	if a.Encryption == nil {
		return a.URL, nil
	}
	if !allowEncrypted {
		return "", errors.New("encrypted attachment requires OMEMO")
	}
	return FormatAESGCMURL(a.URL, a.Encryption.IV, a.Encryption.Key)
}

// Encrypted reports whether the attachment is protected with XEP-0454.
func (a Attachment) Encrypted() bool {
	return a.Encryption != nil
}
