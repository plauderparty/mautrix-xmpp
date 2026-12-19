// Package identity defines canonical XMPP identities and bridge-stable IDs.
package identity

import (
	"errors"
	"fmt"

	mjid "mellium.im/xmpp/jid"
)

var (
	ErrInvalidJID = errors.New("invalid XMPP JID")
	ErrInvalidID  = errors.New("invalid identifier")
)

// JID is a parsed, RFC 7622 canonical XMPP address.
type JID struct {
	Local    string
	Domain   string
	Resource string
}

// ParseJID parses a bare or full JID according to RFC 7622. Localparts are
// normalized with PRECIS UsernameCaseMapped, domainparts with IDNA, and
// resourceparts with PRECIS OpaqueString. The parser deliberately performs no
// DNS or network validation.
func ParseJID(input string) (JID, error) {
	if input == "" {
		return JID{}, fmt.Errorf("%w: empty", ErrInvalidJID)
	}
	parsed, err := mjid.Parse(input)
	if err != nil {
		return JID{}, fmt.Errorf("%w: %v", ErrInvalidJID, err)
	}
	return JID{
		Local:    parsed.Localpart(),
		Domain:   parsed.Domainpart(),
		Resource: parsed.Resourcepart(),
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
	if j.Local != "" {
		if j.Resource != "" {
			return j.Local + "@" + j.Domain + "/" + j.Resource
		}
		return j.Local + "@" + j.Domain
	}
	if j.Resource != "" {
		return j.Domain + "/" + j.Resource
	}
	return j.Domain
}

// AccountID returns a stable bridge login ID for an XMPP account. A resource
// is not part of account ownership.
func AccountID(account JID) string {
	if account.IsZero() {
		return ""
	}
	return account.Bare().String()
}
