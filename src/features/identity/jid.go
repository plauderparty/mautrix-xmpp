// Package identity defines canonical XMPP identities and bridge-stable IDs.
package identity

import (
	"errors"
	"fmt"
	"net"
	"strings"

	"golang.org/x/net/idna"
	mjid "mellium.im/xmpp/jid"
)

var (
	// ErrInvalidJID wraps every RFC 7622 parsing or validation failure.
	ErrInvalidJID = errors.New("invalid XMPP JID")
)

// domainProfile validates internationalized domainpart labels using UTS #46
// lookup mapping plus IDNA2008 length and bidirectional rules.
var domainProfile = idna.New(
	idna.MapForLookup(),
	idna.BidiRule(),
	idna.VerifyDNSLength(true),
)

// JID is a parsed, RFC 7622 canonical XMPP address.
type JID struct {
	Local    string
	Domain   string
	Resource string
}

// ParseJID parses a bare or full JID according to RFC 7622 §3 (JID syntax).
// Localparts are normalized with PRECIS UsernameCaseMapped (RFC 8265),
// domainparts with IDNA, and resourceparts with PRECIS OpaqueString. Parsing
// performs no DNS or network validation.
func ParseJID(input string) (JID, error) {
	if input == "" {
		return JID{}, fmt.Errorf("%w: empty", ErrInvalidJID)
	}
	parsed, err := mjid.Parse(input)
	if err != nil {
		return JID{}, fmt.Errorf("%w: %v", ErrInvalidJID, err)
	}
	if err := validateDomainpart(parsed.Domainpart()); err != nil {
		return JID{}, fmt.Errorf("%w: %v", ErrInvalidJID, err)
	}
	return JID{
		Local:    parsed.Localpart(),
		Domain:   parsed.Domainpart(),
		Resource: parsed.Resourcepart(),
	}, nil
}

// MustParseJID parses a JID and panics on failure. It is intended for tests
// and package-level constants only.
func MustParseJID(input string) JID {
	j, err := ParseJID(input)
	if err != nil {
		panic(err)
	}
	return j
}

// IsZero reports whether the JID was never initialized.
func (j JID) IsZero() bool { return j.Domain == "" }

// IsBare reports whether the JID has no resourcepart.
func (j JID) IsBare() bool { return j.Resource == "" }

// Bare returns a copy with the resourcepart removed.
func (j JID) Bare() JID {
	return JID{Local: j.Local, Domain: j.Domain}
}

// EqualBare compares the normalized localpart and domainpart, ignoring the
// resourcepart.
func (j JID) EqualBare(other JID) bool {
	return j.Local == other.Local && j.Domain == other.Domain
}

// String serializes the JID in canonical RFC 7622 form.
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

// validateDomainpart enforces the RFC 7622 domainpart constraints that the
// permissive Mellium display profile leaves unchecked: no empty labels or
// trailing separator, DNS label/name length limits, UTS #46/IDNA2008 label
// validity, and bracketed IPv6 or dotted-quad IPv4 literals.
func validateDomainpart(domain string) error {
	if domain == "" {
		return errors.New("empty domainpart")
	}
	if strings.HasPrefix(domain, "[") || strings.HasSuffix(domain, "]") {
		if !strings.HasPrefix(domain, "[") || !strings.HasSuffix(domain, "]") {
			return errors.New("malformed IP literal")
		}
		ip := net.ParseIP(domain[1 : len(domain)-1])
		if ip == nil || ip.To4() != nil {
			return errors.New("invalid IPv6 literal")
		}
		return nil
	}
	if ip := net.ParseIP(domain); ip != nil {
		if ip.To4() != nil {
			return nil
		}
		return errors.New("IPv6 literal must be bracketed")
	}
	if strings.HasPrefix(domain, ".") || strings.HasSuffix(domain, ".") || strings.Contains(domain, "..") {
		return errors.New("empty domain label")
	}
	if _, err := domainProfile.ToASCII(domain); err != nil {
		return fmt.Errorf("invalid domainpart: %w", err)
	}
	return nil
}
