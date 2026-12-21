package media

import (
	"errors"
	"strings"
	"testing"
	"unicode/utf8"
)

func TestValidateAttachment(t *testing.T) {
	valid := Attachment{URL: "https://files.example.com/a.png", Filename: "a.png", MIMEType: "image/png", Size: 100}
	if err := valid.Validate(1000, false); err != nil {
		t.Fatalf("valid attachment rejected: %v", err)
	}
}

func TestValidateAttachmentRejectsUnsafeURLs(t *testing.T) {
	for _, raw := range []string{
		"file:///etc/passwd",
		"http://files.example.com/a",
		"https://user:pass@files.example.com/a",
		"https:///missing-host",
		"javascript:alert(1)",
	} {
		a := Attachment{URL: raw}
		if err := a.Validate(1000, false); err == nil {
			t.Errorf("URL %q accepted, want rejection", raw)
		}
	}
	if err := (&Attachment{URL: "http://127.0.0.1:8080/a"}).Validate(1000, true); err != nil {
		t.Fatalf("explicitly allowed HTTP rejected: %v", err)
	}
}

func TestValidateAttachmentRejectsOversizeAndBadMetadata(t *testing.T) {
	cases := []Attachment{
		{URL: "https://files.example.com/a", Size: 1001},
		{URL: "https://files.example.com/a", Size: -1},
		{URL: "https://files.example.com/a", Width: -1},
		{URL: "https://files.example.com/a", Filename: "bad\nname"},
	}
	for i, a := range cases {
		if err := a.Validate(1000, false); err == nil {
			t.Errorf("case %d accepted, want error", i)
		}
	}
	err := (&Attachment{URL: "file:///x"}).Validate(1, false)
	if !errors.Is(err, ErrUnsupportedURL) {
		t.Fatalf("error = %v, want ErrUnsupportedURL", err)
	}
}

func TestSafeFilename(t *testing.T) {
	for input, want := range map[string]string{
		"../../etc/passwd":      "passwd",
		`C:\Users\me\photo.jpg`: "photo.jpg",
		"report\x00.pdf":        "report.pdf",
		"  holiday photo.png  ": "holiday photo.png",
	} {
		if got := SafeFilename(input); got != want {
			t.Errorf("SafeFilename(%q) = %q, want %q", input, got, want)
		}
	}
	if got := SafeFilename("x" + strings.Repeat("y", 400)); len(got) != MaxFilenameLength {
		t.Fatalf("long filename length = %d", len(got))
	}
	got := SafeFilename(strings.Repeat("é", MaxFilenameLength))
	if len(got) > MaxFilenameLength || !utf8.ValidString(got) {
		t.Fatalf("truncated multibyte filename = %q (len %d)", got, len(got))
	}
}
