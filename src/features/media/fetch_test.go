package media

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
)

func TestAllowedIP(t *testing.T) {
	blocked := []string{
		"127.0.0.1", "10.0.0.1", "172.16.0.1", "192.168.1.1", "100.64.0.1", "169.254.1.1",
		"192.0.2.1", "198.18.0.1", "224.0.0.1", "255.255.255.255",
		"::1", "fc00::1", "fe80::1", "0.0.0.0", "::ffff:127.0.0.1",
		"64:ff9b::7f00:1", "2001:db8::1", "2002:7f00:1::1", "2001::1",
	}
	for _, raw := range blocked {
		if allowedIP(net.ParseIP(raw)) {
			t.Errorf("%s should be blocked", raw)
		}
	}
	if !allowedIP(net.ParseIP("93.184.216.34")) {
		t.Fatal("public address blocked")
	}
}

func TestFetchOverExplicitLocalHTTP(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/redirect" {
			http.Redirect(w, r, "/file", http.StatusFound)
			return
		}
		if r.URL.Path == "/large" {
			w.Write(bytesRepeat('x', 2048))
			return
		}
		w.Header().Set("Content-Type", "image/png; charset=binary")
		w.Write([]byte("\x89PNG\r\n\x1a\nnot-a-real-image"))
	}))
	defer server.Close()

	f := NewFetcher(FetchPolicy{AllowHTTP: true, AllowPrivate: true, MaxBytes: 1024})
	got, err := f.Fetch(context.Background(), server.URL+"/redirect")
	if err != nil {
		t.Fatal(err)
	}
	if got.MIMEType != "image/png" || len(got.Data) == 0 {
		t.Fatalf("unexpected fetch: %#v", got)
	}
	if _, err := f.Fetch(context.Background(), server.URL+"/large"); !errors.Is(err, ErrFetchTooLarge) {
		t.Fatalf("large file error = %v", err)
	}
}

func TestFetchPolicyRejectsSchemesAndCredentials(t *testing.T) {
	f := NewFetcher(FetchPolicy{})
	for _, raw := range []string{
		"file:///etc/passwd", "http://example.org/a", "https://user:pass@example.org/a", "javascript:alert(1)",
	} {
		if _, err := f.Fetch(context.Background(), raw); !errors.Is(err, ErrFetchForbidden) {
			t.Errorf("Fetch(%q) error = %v, want ErrFetchForbidden", raw, err)
		}
	}
}

func TestFetchStrictPolicyBlocksLoopbackBeforeDial(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	defer server.Close()
	// Even with explicit HTTP allowed, a loopback destination is forbidden.
	f := NewFetcher(FetchPolicy{AllowHTTP: true})
	if _, err := f.Fetch(context.Background(), server.URL); !errors.Is(err, ErrFetchForbidden) {
		t.Fatalf("loopback fetch error = %v", err)
	}
}

func bytesRepeat(ch byte, n int) []byte { return []byte(strings.Repeat(string(ch), n)) }

func TestRedactErrorRemovesURLSecrets(t *testing.T) {
	err := &url.Error{Op: "Get", URL: "https://user:pass@example.org/file?token=secret#frag", Err: errors.New("boom")}
	redacted := RedactError(err)
	if strings.Contains(redacted.Error(), "secret") || strings.Contains(redacted.Error(), "pass") || strings.Contains(redacted.Error(), "frag") {
		t.Fatalf("secret remained in error: %v", redacted)
	}
	if !strings.Contains(redacted.Error(), "https://example.org/...") || strings.Contains(redacted.Error(), "/file") {
		t.Fatalf("host-only URL was not retained: %v", redacted)
	}
	if !errors.Is(redacted, err) {
		t.Fatal("redaction broke the error chain")
	}
}
