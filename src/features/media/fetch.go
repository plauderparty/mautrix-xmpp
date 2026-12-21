package media

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"mime"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strings"
	"time"
)

var (
	// ErrFetchForbidden reports a URL or resolved address rejected by SSRF policy.
	ErrFetchForbidden = errors.New("attachment URL is not allowed")
	// ErrFetchTooLarge reports a response exceeding the configured byte limit.
	ErrFetchTooLarge = errors.New("attachment exceeds size limit")
	// ErrFetchFailed reports a network or HTTP failure during retrieval.
	ErrFetchFailed = errors.New("attachment download failed")
)

// FetchPolicy controls server-side retrieval of attachment URLs. The zero
// value is strict: HTTPS only, no private/loopback/NAT64 addresses, no proxy,
// 30-second timeout and 100 MiB cap. This is SSRF defence, not XMPP policy.
type FetchPolicy struct {
	AllowHTTP    bool
	AllowPrivate bool
	MaxBytes     int64
	Timeout      time.Duration
}

// Fetched is a fully downloaded attachment held in memory. Callers must check
// the configured maximum before retaining or uploading it.
type Fetched struct {
	Data     []byte
	MIMEType string
}

// Fetcher is a concurrency-safe attachment downloader with explicit SSRF
// policy and no environment proxy handling.
type Fetcher struct {
	policy FetchPolicy
	client *http.Client
}

// NewFetcher builds a fetcher whose HTTP client checks the resolved IP for
// every connection, including redirects and DNS rebinding attempts.
func NewFetcher(policy FetchPolicy) *Fetcher {
	if policy.MaxBytes <= 0 {
		policy.MaxBytes = DefaultMaxFileSize
	}
	if policy.Timeout <= 0 {
		policy.Timeout = 30 * time.Second
	}
	client := NewHTTPClient(policy)
	client.CheckRedirect = func(req *http.Request, via []*http.Request) error {
		if len(via) >= 5 {
			return fmt.Errorf("%w: too many redirects", ErrFetchForbidden)
		}
		return validateFetchURL(req.URL, policy.AllowHTTP)
	}
	return &Fetcher{policy: policy, client: client}
}

// NewHTTPClient returns a client with the same private-address protections
// for callers that need methods other than GET (for example HTTP upload PUT).
func NewHTTPClient(policy FetchPolicy) *http.Client {
	if policy.Timeout <= 0 {
		policy.Timeout = 30 * time.Second
	}
	dialer := &net.Dialer{Timeout: 10 * time.Second}
	transport := &http.Transport{
		Proxy:                 nil, // A proxy would bypass the address check.
		ForceAttemptHTTP2:     true,
		TLSHandshakeTimeout:   10 * time.Second,
		ResponseHeaderTimeout: 20 * time.Second,
		DialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
			host, port, err := net.SplitHostPort(address)
			if err != nil {
				return nil, fmt.Errorf("%w: malformed destination", ErrFetchForbidden)
			}
			if !policy.AllowPrivate {
				if ip := net.ParseIP(host); ip != nil && !allowedIP(ip) {
					return nil, fmt.Errorf("%w: private address", ErrFetchForbidden)
				}
			}
			resolver := net.DefaultResolver
			ips, err := resolver.LookupIPAddr(ctx, host)
			if err != nil {
				return nil, fmt.Errorf("%w: resolve host", ErrFetchFailed)
			}
			attempted := 0
			var lastDialErr error
			for _, candidate := range ips {
				if !policy.AllowPrivate && !allowedIP(candidate.IP) {
					continue
				}
				attempted++
				conn, err := dialer.DialContext(ctx, network, net.JoinHostPort(candidate.IP.String(), port))
				if err == nil {
					return conn, nil
				}
				lastDialErr = err
			}
			if attempted == 0 {
				return nil, fmt.Errorf("%w: no permitted address", ErrFetchForbidden)
			}
			return nil, fmt.Errorf("%w: connect destination: %v", ErrFetchFailed, lastDialErr)
		},
	}
	return &http.Client{Transport: transport, Timeout: policy.Timeout}
}

func validateFetchURL(u *url.URL, allowHTTP bool) error {
	if u == nil || u.Hostname() == "" || u.User != nil {
		return fmt.Errorf("%w: malformed URL", ErrFetchForbidden)
	}
	if u.Scheme != "https" && !(allowHTTP && u.Scheme == "http") {
		return fmt.Errorf("%w: scheme %q", ErrFetchForbidden, u.Scheme)
	}
	return nil
}

var blockedAddressPrefixes = []netip.Prefix{
	netip.MustParsePrefix("0.0.0.0/8"),
	netip.MustParsePrefix("10.0.0.0/8"),
	netip.MustParsePrefix("100.64.0.0/10"),
	netip.MustParsePrefix("127.0.0.0/8"),
	netip.MustParsePrefix("169.254.0.0/16"),
	netip.MustParsePrefix("172.16.0.0/12"),
	netip.MustParsePrefix("192.0.0.0/24"),
	netip.MustParsePrefix("192.0.2.0/24"),
	netip.MustParsePrefix("192.88.99.0/24"),
	netip.MustParsePrefix("192.168.0.0/16"),
	netip.MustParsePrefix("198.18.0.0/15"),
	netip.MustParsePrefix("198.51.100.0/24"),
	netip.MustParsePrefix("203.0.113.0/24"),
	netip.MustParsePrefix("224.0.0.0/4"),
	netip.MustParsePrefix("240.0.0.0/4"),
	// IPv4-compatible, NAT64, discard-only, Teredo, documentation and 6to4
	// prefixes can either target private IPv4 space or are not public services.
	netip.MustParsePrefix("::/96"),
	netip.MustParsePrefix("64:ff9b::/96"),
	netip.MustParsePrefix("64:ff9b:1::/48"),
	netip.MustParsePrefix("100::/64"),
	netip.MustParsePrefix("2001::/32"),
	netip.MustParsePrefix("2001:2::/48"),
	netip.MustParsePrefix("2001:10::/28"),
	netip.MustParsePrefix("2001:20::/28"),
	netip.MustParsePrefix("2001:db8::/32"),
	netip.MustParsePrefix("2002::/16"),
	netip.MustParsePrefix("3fff::/20"),
	netip.MustParsePrefix("5f00::/16"),
	netip.MustParsePrefix("fc00::/7"),
	netip.MustParsePrefix("fe80::/10"),
	netip.MustParsePrefix("ff00::/8"),
}

func allowedIP(ip net.IP) bool {
	if ip == nil {
		return false
	}
	addr, ok := netip.AddrFromSlice(ip)
	if !ok {
		return false
	}
	addr = addr.Unmap()
	if !addr.IsValid() || addr.Zone() != "" {
		return false
	}
	for _, prefix := range blockedAddressPrefixes {
		if prefix.Contains(addr) {
			return false
		}
	}
	return addr.IsGlobalUnicast()
}

// Fetch downloads a URL after validating scheme, credentials and destination
// addresses. Redirects are revalidated and never switch to a non-HTTP scheme.
func (f *Fetcher) Fetch(ctx context.Context, rawURL string) (Fetched, error) {
	return f.fetch(ctx, rawURL, f.policy.MaxBytes, f.policy.AllowHTTP)
}

// FetchAttachment downloads an attachment and transparently decrypts XEP-0454
// encrypted media. The encrypted-key fragment is never sent to the server; the
// HTTPS URL stored in the attachment has already been stripped of it.
func (f *Fetcher) FetchAttachment(ctx context.Context, attachment Attachment) (Fetched, error) {
	if attachment.Encryption == nil {
		return f.Fetch(ctx, attachment.URL)
	}
	if err := attachment.Validate(f.policy.MaxBytes, false); err != nil {
		return Fetched{}, fmt.Errorf("%w: invalid encrypted attachment: %v", ErrFetchForbidden, err)
	}
	// XEP-0454 appends a 16-byte GCM tag to the original plaintext.
	limit := f.policy.MaxBytes
	if limit > math.MaxInt64-AESGCMTagSize {
		return Fetched{}, ErrFetchTooLarge
	}
	ciphertextLimit := limit + AESGCMTagSize
	fetched, err := f.fetch(ctx, attachment.URL, ciphertextLimit, false)
	if err != nil {
		return Fetched{}, err
	}
	plaintext, err := DecryptAESGCM(fetched.Data, attachment.Encryption)
	if err != nil {
		return Fetched{}, err
	}
	if int64(len(plaintext)) > limit {
		return Fetched{}, ErrFetchTooLarge
	}
	mimeType := fetched.MIMEType
	detected := normalizeMediaType(http.DetectContentType(plaintext))
	if detected != "" && detected != "application/octet-stream" {
		mimeType = detected
	} else if mimeType == "" {
		mimeType = detected
	}
	return Fetched{Data: plaintext, MIMEType: mimeType}, nil
}

func normalizeMediaType(value string) string {
	if value == "" {
		return ""
	}
	if parsed, _, err := mime.ParseMediaType(value); err == nil {
		value = parsed
	}
	return strings.ToLower(value)
}

func (f *Fetcher) fetch(ctx context.Context, rawURL string, maxBytes int64, allowHTTP bool) (Fetched, error) {
	if maxBytes <= 0 {
		maxBytes = DefaultMaxFileSize
	}
	u, err := url.Parse(rawURL)
	if err != nil || validateFetchURL(u, allowHTTP) != nil {
		return Fetched{}, fmt.Errorf("%w: invalid URL", ErrFetchForbidden)
	}
	if !f.policy.AllowPrivate {
		ips, err := net.DefaultResolver.LookupIPAddr(ctx, u.Hostname())
		if err != nil {
			return Fetched{}, fmt.Errorf("%w: resolve host", ErrFetchFailed)
		}
		allowed := false
		for _, candidate := range ips {
			if allowedIP(candidate.IP) {
				allowed = true
				break
			}
		}
		if !allowed {
			return Fetched{}, fmt.Errorf("%w: destination address", ErrFetchForbidden)
		}
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return Fetched{}, fmt.Errorf("%w: build request", ErrFetchFailed)
	}
	req.Header.Set("User-Agent", "mautrix-xmpp attachment fetcher")
	client := *f.client
	client.CheckRedirect = func(req *http.Request, via []*http.Request) error {
		if len(via) >= 5 {
			return fmt.Errorf("%w: too many redirects", ErrFetchForbidden)
		}
		return validateFetchURL(req.URL, allowHTTP)
	}
	resp, err := client.Do(req)
	if err != nil {
		if errors.Is(err, ErrFetchForbidden) {
			return Fetched{}, err
		}
		return Fetched{}, fmt.Errorf("%w: %v", ErrFetchFailed, RedactError(err))
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return Fetched{}, fmt.Errorf("%w: HTTP status %d", ErrFetchFailed, resp.StatusCode)
	}
	if resp.ContentLength > maxBytes {
		return Fetched{}, ErrFetchTooLarge
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxBytes+1))
	if err != nil {
		return Fetched{}, fmt.Errorf("%w: read body", ErrFetchFailed)
	}
	if int64(len(data)) > maxBytes {
		return Fetched{}, ErrFetchTooLarge
	}
	mimeType := ""
	if ct := resp.Header.Get("Content-Type"); ct != "" {
		mimeType, _, _ = mime.ParseMediaType(ct)
	}
	if mimeType == "" || mimeType == "application/octet-stream" {
		mimeType = http.DetectContentType(data)
	}
	return Fetched{Data: data, MIMEType: normalizeMediaType(mimeType)}, nil
}

// RedactError removes URL paths, query strings, fragments and credentials from
// transport errors while preserving their error chain for errors.Is/As.
func RedactError(err error) error {
	var urlErr *url.Error
	if !errors.As(err, &urlErr) {
		return err
	}
	inner := RedactError(urlErr.Err)
	return &redactedError{
		message: fmt.Sprintf("%s %s: %s", urlErr.Op, redactURL(urlErr.URL), inner),
		cause:   err,
	}
}

type redactedError struct {
	message string
	cause   error
}

func (e *redactedError) Error() string { return e.message }
func (e *redactedError) Unwrap() error { return e.cause }

func redactURL(raw string) string {
	u, err := url.Parse(raw)
	if err != nil {
		return "<invalid URL>"
	}
	if u.Scheme == "" || u.Host == "" {
		return "<redacted URL>"
	}
	if u.Path != "" || u.RawPath != "" {
		return u.Scheme + "://" + u.Host + "/..."
	}
	return u.Scheme + "://" + u.Host
}
