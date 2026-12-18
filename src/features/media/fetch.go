package media

import (
	"context"
	"errors"
	"fmt"
	"io"
	"mime"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"
)

var (
	ErrFetchForbidden = errors.New("attachment URL is not allowed")
	ErrFetchTooLarge  = errors.New("attachment exceeds size limit")
	ErrFetchFailed    = errors.New("attachment download failed")
)

// FetchPolicy controls server-side retrieval of attachment URLs. The zero
// value is strict: HTTPS only, no private/loopback addresses, 100 MiB cap.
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
			for _, candidate := range ips {
				if !policy.AllowPrivate && !allowedIP(candidate.IP) {
					continue
				}
				conn, err := dialer.DialContext(ctx, network, net.JoinHostPort(candidate.IP.String(), port))
				if err == nil {
					return conn, nil
				}
			}
			return nil, fmt.Errorf("%w: no permitted address", ErrFetchForbidden)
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

func allowedIP(ip net.IP) bool {
	if ip == nil {
		return false
	}
	if v4 := ip.To4(); v4 != nil {
		ip = v4
		// Carrier-grade NAT (100.64.0.0/10).
		if ip[0] == 100 && ip[1] >= 64 && ip[1] <= 127 {
			return false
		}
	}
	if !ip.IsGlobalUnicast() || ip.IsPrivate() || ip.IsLoopback() ||
		ip.IsLinkLocalUnicast() || ip.IsLinkLocalMulticast() || ip.IsUnspecified() {
		return false
	}
	return true
}

// Fetch downloads a URL after validating scheme, credentials and destination
// addresses. Redirects are revalidated and never switch to a non-HTTP scheme.
func (f *Fetcher) Fetch(ctx context.Context, rawURL string) (Fetched, error) {
	u, err := url.Parse(rawURL)
	if err != nil || validateFetchURL(u, f.policy.AllowHTTP) != nil {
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
	resp, err := f.client.Do(req)
	if err != nil {
		if errors.Is(err, ErrFetchForbidden) {
			return Fetched{}, err
		}
		return Fetched{}, fmt.Errorf("%w: %v", ErrFetchFailed, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return Fetched{}, fmt.Errorf("%w: HTTP status %d", ErrFetchFailed, resp.StatusCode)
	}
	if resp.ContentLength > f.policy.MaxBytes {
		return Fetched{}, ErrFetchTooLarge
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, f.policy.MaxBytes+1))
	if err != nil {
		return Fetched{}, fmt.Errorf("%w: read body", ErrFetchFailed)
	}
	if int64(len(data)) > f.policy.MaxBytes {
		return Fetched{}, ErrFetchTooLarge
	}
	mimeType := ""
	if ct := resp.Header.Get("Content-Type"); ct != "" {
		mimeType, _, _ = mime.ParseMediaType(ct)
	}
	if mimeType == "" || mimeType == "application/octet-stream" {
		mimeType = http.DetectContentType(data)
	}
	// Strip parameters from sniffed values as well.
	if parsed, _, err := mime.ParseMediaType(mimeType); err == nil {
		mimeType = parsed
	}
	return Fetched{Data: data, MIMEType: strings.ToLower(mimeType)}, nil
}
