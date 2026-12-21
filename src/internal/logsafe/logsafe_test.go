package logsafe

import (
	"bytes"
	"errors"
	"strings"
	"testing"

	"github.com/rs/zerolog"
)

func TestRedactSecretsInErrorsAndURLs(t *testing.T) {
	cases := []struct {
		name      string
		input     string
		forbidden []string
		required  []string
	}{
		{
			name:      "url query and fragment",
			input:     `put https://upload.example.net/file/secret?client-key=super-secret&token=abc#fragment-key failed`,
			forbidden: []string{"secret", "abc", "fragment-key", "/file"},
			required:  []string{"https://upload.example.net/..."},
		},
		{
			name:      "aesgcm key fragment",
			input:     `download aesgcm://files.example.org/photo.gif#0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef failed`,
			forbidden: []string{"0123456789abcdef0123456789abcdef"},
			required:  []string{"aesgcm://files.example.org/..."},
		},
		{
			name:      "assignments and bearer token",
			input:     `client-key=key-secret password="pw-secret" token: tok-secret Authorization: Bearer bearer-secret`,
			forbidden: []string{"key-secret", "pw-secret", "tok-secret", "bearer-secret"},
			required:  []string{"<client-key>", "<password>", "<token>", "<credentials>"},
		},
		{
			name:      "private key block",
			input:     "failed with -----BEGIN PRIVATE KEY-----\nabcdef\n-----END PRIVATE KEY----- trailing",
			forbidden: []string{"abcdef"},
			required:  []string{"<private-key>"},
		},
		{
			name:     "ordinary error unchanged",
			input:    "download failed after 2 attempts: connection reset by peer",
			required: []string{"download failed after 2 attempts: connection reset by peer"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := Redact(tc.input)
			for _, forbidden := range tc.forbidden {
				if strings.Contains(got, forbidden) {
					t.Fatalf("redacted text leaked %q: %q", forbidden, got)
				}
			}
			for _, required := range tc.required {
				if !strings.Contains(got, required) {
					t.Fatalf("redacted text missing %q: %q", required, got)
				}
			}
			if again := Redact(got); again != got {
				t.Fatalf("redaction is not idempotent: %q -> %q", got, again)
			}
		})
	}
}

func TestZerologErrorMarshalerUsesRedaction(t *testing.T) {
	var buf bytes.Buffer
	log := zerolog.New(&buf)
	log.Warn().Err(errors.New(`upload https://example.org/path?client-key=supersecret failed`)).Msg("upload failed")
	logged := buf.String()
	if strings.Contains(logged, "supersecret") || strings.Contains(logged, "/path") {
		t.Fatalf("zerolog error leaked private URL data: %s", logged)
	}
	if !strings.Contains(logged, "https://example.org/...") {
		t.Fatalf("zerolog error lost safe URL structure: %s", logged)
	}
}
