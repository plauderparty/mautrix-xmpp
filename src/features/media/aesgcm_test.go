package media

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func testAESGCMEncryption(t *testing.T) (*AttachmentEncryption, []byte, []byte) {
	t.Helper()
	plaintext := []byte("GIF89a-test-image-payload")
	ciphertext, enc, err := EncryptAESGCM(plaintext)
	if err != nil {
		t.Fatal(err)
	}
	return enc, plaintext, ciphertext
}

func TestAESGCMEncryptDecryptRoundTrip(t *testing.T) {
	enc, plaintext, ciphertext := testAESGCMEncryption(t)
	if len(ciphertext) != len(plaintext)+AESGCMTagSize {
		t.Fatalf("ciphertext length = %d, want %d", len(ciphertext), len(plaintext)+AESGCMTagSize)
	}
	if bytes.Equal(ciphertext, plaintext) {
		t.Fatal("ciphertext equals plaintext")
	}
	got, err := DecryptAESGCM(ciphertext, enc)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, plaintext) {
		t.Fatalf("decrypted = %q, want %q", got, plaintext)
	}
}

func TestAESGCMRejectsTamperedAndMalformedInput(t *testing.T) {
	enc, _, ciphertext := testAESGCMEncryption(t)
	tampered := append([]byte(nil), ciphertext...)
	tampered[len(tampered)-1] ^= 0x80
	if _, err := DecryptAESGCM(tampered, enc); !errors.Is(err, ErrDecryptFailed) {
		t.Fatalf("tampered ciphertext error = %v", err)
	}
	_, other, _ := EncryptAESGCM([]byte("other"))
	if _, err := DecryptAESGCM(ciphertext, other); !errors.Is(err, ErrDecryptFailed) {
		t.Fatalf("wrong key error = %v", err)
	}
	if _, err := DecryptAESGCM(ciphertext[:AESGCMTagSize-1], enc); !errors.Is(err, ErrDecryptFailed) {
		t.Fatalf("short ciphertext error = %v", err)
	}
	if _, err := DecryptAESGCM(ciphertext, &AttachmentEncryption{Scheme: EncryptionAESGCM, Key: enc.Key}); !errors.Is(err, ErrInvalidEncryption) {
		t.Fatalf("missing IV error = %v", err)
	}
	if _, err := DecryptAESGCM(ciphertext, &AttachmentEncryption{Scheme: "other", Key: enc.Key, IV: enc.IV}); !errors.Is(err, ErrInvalidEncryption) {
		t.Fatalf("bad scheme error = %v", err)
	}
}

func TestAESGCMURLFormatAndParse(t *testing.T) {
	iv := make([]byte, AESGCMIVSize)
	key := make([]byte, AESGCMKeySize)
	for i := range iv {
		iv[i] = byte(i)
	}
	for i := range key {
		key[i] = byte(0x80 + i)
	}
	raw := "https://download.example.org/tr%C3%A8s%20cool.gif?token=abc"
	formatted, err := FormatAESGCMURL(raw, iv, key)
	if err != nil {
		t.Fatal(err)
	}
	wantFragment := hex.EncodeToString(iv) + hex.EncodeToString(key)
	if !strings.HasPrefix(formatted, "aesgcm://download.example.org/") || !strings.HasSuffix(formatted, "#"+wantFragment) {
		t.Fatalf("formatted URL = %q", formatted)
	}
	httpsURL, enc, err := ParseAESGCMURL(formatted)
	if err != nil {
		t.Fatal(err)
	}
	if httpsURL != raw || strings.Contains(httpsURL, "#") {
		t.Fatalf("parsed HTTPS URL = %q, want %q", httpsURL, raw)
	}
	if enc.Scheme != EncryptionAESGCM || !bytes.Equal(enc.IV, iv) || !bytes.Equal(enc.Key, key) {
		t.Fatalf("parsed encryption = %+v", enc)
	}
	// Uppercase hex is valid on receive.
	upper := "aesgcm://download.example.org/file.gif#" + strings.ToUpper(wantFragment)
	if _, _, err := ParseAESGCMURL(upper); err != nil {
		t.Fatalf("uppercase fragment rejected: %v", err)
	}
}

func TestAESGCMURLRejectsInvalidValues(t *testing.T) {
	iv := make([]byte, AESGCMIVSize)
	key := make([]byte, AESGCMKeySize)
	if _, err := FormatAESGCMURL("http://example.org/file", iv, key); err == nil {
		t.Fatal("HTTP upload URL accepted for encrypted attachment")
	}
	if _, err := FormatAESGCMURL("https://user:pass@example.org/file", iv, key); err == nil {
		t.Fatal("URL credentials accepted for encrypted attachment")
	}
	if _, err := FormatAESGCMURL("https://example.org/file#frag", iv, key); err == nil {
		t.Fatal("existing fragment accepted for encrypted attachment")
	}
	if _, err := FormatAESGCMURL("https://example.org/file", iv[:1], key); err == nil {
		t.Fatal("short IV accepted")
	}
	valid := "aesgcm://example.org/file#" + strings.Repeat("0", 88)
	for _, raw := range []string{
		"https://example.org/file#" + strings.Repeat("0", 88),
		"aesgcm://example.org/file#" + strings.Repeat("0", 87),
		"aesgcm://example.org/file#" + strings.Repeat("z", 88),
		"aesgcm://user@example.org/file#" + strings.Repeat("0", 88),
		"aesgcm:///file#" + strings.Repeat("0", 88),
		"aesgcm://example.org/file#" + strings.Repeat("0", 88) + "\n",
		" aesgcm://example.org/file#" + strings.Repeat("0", 88),
	} {
		if _, _, err := ParseAESGCMURL(raw); err == nil {
			t.Errorf("ParseAESGCMURL(%q) succeeded", raw)
		}
	}
	if _, _, err := ParseAESGCMURL(valid); err != nil {
		t.Fatalf("valid URL rejected: %v", err)
	}
}

func TestParseAESGCMBodyStrictness(t *testing.T) {
	fragment := strings.Repeat("ab", AESGCMIVSize+AESGCMKeySize)
	url := "aesgcm://download.example.org/file.gif#" + fragment
	httpURL, enc, ok := ParseAESGCMBody(url)
	if !ok || httpURL != "https://download.example.org/file.gif" || enc == nil {
		t.Fatalf("plain aesgcm body = %q, %v, %v", httpURL, enc, ok)
	}
	withThumbnail := url + "\ndata:image/jpeg,/9j/4AAQ"
	if _, _, ok := ParseAESGCMBody(withThumbnail); !ok {
		t.Fatal("body with valid thumbnail rejected")
	}
	for _, body := range []string{
		"caption " + url,
		url + "\n",
		url + "\ndata:text/plain,hello",
		url + "\ndata:image/jpeg,one\ndata:image/jpeg,two",
		url + "\r",
		url + "\r\ndata:image/jpeg,x",
		"https://download.example.org/file.gif",
	} {
		if _, _, ok := ParseAESGCMBody(body); ok {
			t.Errorf("ParseAESGCMBody(%q) accepted", body)
		}
	}
}

func TestEncryptedAttachmentValidationRequiresHTTPSAndKey(t *testing.T) {
	enc, _, _ := testAESGCMEncryption(t)
	valid := Attachment{URL: "https://download.example.org/file.gif", Encryption: enc}
	if err := valid.Validate(1024, true); err != nil {
		t.Fatalf("valid encrypted attachment rejected: %v", err)
	}
	for _, att := range []Attachment{
		{URL: "http://download.example.org/file.gif", Encryption: enc},
		{URL: "https://download.example.org/file.gif#frag", Encryption: enc},
		{URL: "https://download.example.org/file.gif", Encryption: &AttachmentEncryption{Scheme: EncryptionAESGCM, Key: enc.Key}},
	} {
		if err := att.Validate(1024, true); err == nil {
			t.Errorf("invalid encrypted attachment accepted: %+v", att)
		}
	}
}

func TestFetchAttachmentDecryptsEncryptedMedia(t *testing.T) {
	plaintext := append([]byte("GIF89a"), bytes.Repeat([]byte{0x42}, 64)...)
	ciphertext, enc, err := EncryptAESGCM(plaintext)
	if err != nil {
		t.Fatal(err)
	}
	var gotRawQuery string
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotRawQuery = r.URL.RawQuery
		if r.URL.Fragment != "" {
			t.Errorf("fragment sent to server: %q", r.URL.Fragment)
		}
		w.Header().Set("Content-Type", "application/octet-stream")
		_, _ = w.Write(ciphertext)
	}))
	defer server.Close()
	f := NewFetcher(FetchPolicy{AllowPrivate: true, MaxBytes: int64(len(plaintext))})
	f.client = server.Client()
	att := Attachment{
		URL:        server.URL + "/download/file.gif?token=t",
		Filename:   "file.gif",
		Encryption: enc,
	}
	got, err := f.FetchAttachment(context.Background(), att)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got.Data, plaintext) {
		t.Fatalf("decrypted data = %q, want %q", got.Data, plaintext)
	}
	if got.MIMEType != "image/gif" {
		t.Fatalf("MIME type = %q, want image/gif", got.MIMEType)
	}
	if gotRawQuery != "token=t" {
		t.Fatalf("query = %q, want token=t", gotRawQuery)
	}
	// The ciphertext is one byte over the allowed limit for its plaintext size.
	f.policy.MaxBytes = int64(len(plaintext)) - 1
	if _, err := f.FetchAttachment(context.Background(), att); !errors.Is(err, ErrFetchTooLarge) {
		t.Fatalf("oversize encrypted fetch error = %v", err)
	}
	f.policy.MaxBytes = DefaultMaxFileSize
	ciphertext[len(ciphertext)-1] ^= 1
	if _, err := f.FetchAttachment(context.Background(), att); !errors.Is(err, ErrDecryptFailed) {
		t.Fatalf("tampered encrypted fetch error = %v", err)
	}
}
