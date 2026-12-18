// Package identity defines canonical XMPP identities and bridge-stable IDs.
package identity

import (
	"errors"
	"fmt"
	"strings"
)

const maxJIDBytes = 1023

var (
	ErrInvalidJID = errors.New("invalid XMPP JID")
	ErrInvalidID  = errors.New("invalid identifier")
)

// JID is a parsed XMPP address. Localpart and domain are normalized to lower
// case, as required by the case-mapped PRECIS profiles for those parts. The
// resourcepart is case-sensitive.
type JID struct {
	Local    string
	Domain   string
	Resource string
}

// ParseJID parses a bare or full JID. It deliberately does not perform DNS or
// network validation.
func ParseJID(input string) (JID, error) {
	if input == "" || len(input) > maxJIDBytes {
		return JID{}, fmt.Errorf("%w: empty or too long", ErrInvalidJID)
	}
	if strings.ContainsAny(input, " \t\r\n\x00") {
		return JID{}, fmt.Errorf("%w: contains whitespace or NUL", ErrInvalidJID)
	}

	bare, resource, hasResource := strings.Cut(input, "/")
	if hasResource && resource == "" {
		return JID{}, fmt.Errorf("%w: empty resource", ErrInvalidJID)
	}
	var local, domain string
	if at := strings.LastIndexByte(bare, '@'); at >= 0 {
		local, domain = bare[:at], bare[at+1:]
		if local == "" {
			return JID{}, fmt.Errorf("%w: empty localpart", ErrInvalidJID)
		}
	} else {
		domain = bare
	}
	if domain == "" || strings.ContainsAny(domain, "@/") {
		return JID{}, fmt.Errorf("%w: invalid domain", ErrInvalidJID)
	}

	return JID{
		Local:    strings.ToLower(local),
		Domain:   strings.ToLower(domain),
		Resource: resource,
	}, nil
}

// MustParseJID is intended for tests and constants.
func MustParseJID(input string) JID {
	j, err := ParseJID(input)
	if err != nil {
		panic(err)
	}
	return j
}

func (j JID) IsZero() bool { return j.Domain == "" }

func (j JID) IsBare() bool { return j.Resource == "" }

func (j JID) Bare() JID {
	return JID{Local: j.Local, Domain: j.Domain}
}

func (j JID) EqualBare(other JID) bool {
	return j.Local == other.Local && j.Domain == other.Domain
}

func (j JID) String() string {
	var b strings.Builder
	if j.Local != "" {
		b.WriteString(j.Local)
		b.WriteByte('@')
	}
	b.WriteString(j.Domain)
	if j.Resource != "" {
		b.WriteByte('/')
		b.WriteString(j.Resource)
	}
	return b.String()
}

// AccountID returns a stable bridge login ID for an XMPP account. A resource
// is not part of account ownership.
func AccountID(account JID) string {
	if account.IsZero() {
		return ""
	}
	return account.Bare().String()
}
