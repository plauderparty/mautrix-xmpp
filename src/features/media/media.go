// Package media defines attachment validation shared by both protocol
// directions. It never performs network I/O.
package media

import (
	"errors"
	"fmt"
	"mime"
	"net/url"
	"path"
	"strings"
	"unicode"
	"unicode/utf8"
)

// Default attachment limits used unless a tighter policy is configured.
const (
	DefaultMaxFileSize = 100 << 20
	MaxFilenameLength  = 255
)

var (
	// ErrUnsupportedURL reports an attachment URL outside the configured policy.
	ErrUnsupportedURL = errors.New("unsupported attachment URL")
	// ErrInvalidFile reports malformed or unsafe attachment metadata.
	ErrInvalidFile = errors.New("invalid attachment metadata")
)

// Attachment describes a file that is already hosted at URL. XEP-0363 uploads
// produce such a URL before an attachment is sent.
type Attachment struct {
	URL      string `json:"url"`
	Filename string `json:"filename,omitempty"`
	MIMEType string `json:"mime_type,omitempty"`
	Size     int64  `json:"size,omitempty"`
	Width    int    `json:"width,omitempty"`
	Height   int    `json:"height,omitempty"`
	// Encryption, when set, marks the URL as the HTTPS target of an XEP-0454
	// aesgcm:// attachment. The key material must only travel inside OMEMO.
	Encryption *AttachmentEncryption `json:"encryption,omitempty"`
}

// Validate checks metadata and ensures the bridge will only hand out remote
// HTTP(S) URLs. AllowHTTP exists for local test servers and private
// deployments; public deployments should leave it disabled.
func (a Attachment) Validate(maxSize int64, allowHTTP bool) error {
	if maxSize <= 0 {
		maxSize = DefaultMaxFileSize
	}
	if a.Size < 0 || a.Size > maxSize {
		return fmt.Errorf("%w: size %d exceeds limit %d", ErrInvalidFile, a.Size, maxSize)
	}
	if a.Width < 0 || a.Height < 0 {
		return fmt.Errorf("%w: negative dimensions", ErrInvalidFile)
	}
	if len(a.Filename) > MaxFilenameLength*4 || hasControl(a.Filename) {
		return fmt.Errorf("%w: invalid filename", ErrInvalidFile)
	}
	if len(a.MIMEType) > 255 || hasControl(a.MIMEType) {
		return fmt.Errorf("%w: invalid MIME type", ErrInvalidFile)
	}
	if a.MIMEType != "" {
		if _, _, err := mime.ParseMediaType(a.MIMEType); err != nil {
			return fmt.Errorf("%w: invalid MIME type", ErrInvalidFile)
		}
	}
	if err := a.Encryption.Validate(); err != nil {
		return err
	}
	u, err := url.Parse(a.URL)
	if err != nil || u.Hostname() == "" || u.User != nil {
		return fmt.Errorf("%w: malformed URL", ErrUnsupportedURL)
	}
	if a.Encryption != nil {
		// XEP-0454 forbids downgrading an encrypted attachment URL to HTTP.
		// This is independent of the explicit plaintext-attachment test/private
		// deployment flag.
		if u.Scheme != "https" || u.Fragment != "" {
			return fmt.Errorf("%w: encrypted attachment URL must be HTTPS without fragment", ErrUnsupportedURL)
		}
	} else if u.Scheme != "https" && !(allowHTTP && u.Scheme == "http") {
		return fmt.Errorf("%w: scheme %q", ErrUnsupportedURL, u.Scheme)
	}
	if strings.ContainsAny(u.Host, " \t\r\n") {
		return fmt.Errorf("%w: invalid host", ErrUnsupportedURL)
	}
	return nil
}

// SafeFilename removes directory components and control characters from
// untrusted filenames.
func SafeFilename(name string) string {
	name = strings.ReplaceAll(name, "\\", "/")
	name = path.Base(name)
	if strings.HasPrefix(name, ".") && strings.Trim(name, ".") == "" {
		name = ""
	}
	name = strings.Map(func(r rune) rune {
		if unicode.IsControl(r) || r == '/' {
			return -1
		}
		return r
	}, name)
	if len(name) > MaxFilenameLength {
		name = name[:MaxFilenameLength]
		for !utf8.ValidString(name) {
			name = name[:len(name)-1]
		}
	}
	return strings.TrimSpace(name)
}

func hasControl(s string) bool {
	for _, r := range s {
		if unicode.IsControl(r) {
			return true
		}
	}
	return false
}
