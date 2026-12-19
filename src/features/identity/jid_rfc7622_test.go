package identity

import (
	"strings"
	"testing"
)

func TestParseJIDRFC7622Normalization(t *testing.T) {
	tests := []struct {
		input string
		want  string
	}{
		{input: "Straße@Example.COM", want: "straße@example.com"},
		{input: "User@Example.com/Res Case", want: "user@example.com/Res Case"},
		{input: "user@bücher.example", want: "user@bücher.example"},
		{input: "user@xn--bcher-kva.example", want: "user@bücher.example"},
		{input: "user@example.com.", want: "user@example.com"},
		{input: "u\u0308ser@example.com", want: "üser@example.com"},
		{input: `foo\40bar@example.com`, want: `foo\40bar@example.com`},
	}
	for _, tc := range tests {
		got, err := ParseJID(tc.input)
		if err != nil {
			t.Fatalf("ParseJID(%q): %v", tc.input, err)
		}
		if got.String() != tc.want {
			t.Fatalf("ParseJID(%q) = %q, want %q", tc.input, got.String(), tc.want)
		}
	}
}

func TestParseJIDRejectsRFC7622Violations(t *testing.T) {
	for _, input := range []string{
		"", "a@b@example.com", "us er@example.com", "user@exa_mple.com",
		"@example.com", "user@", "user@example.com/", "user@localhost@",
	} {
		if got, err := ParseJID(input); err == nil {
			t.Fatalf("ParseJID(%q) accepted as %q", input, got.String())
		}
	}
}

func TestEscapedLocalpartIsNotConfusedWithSeparator(t *testing.T) {
	plain, err := ParseJID(`foo\40bar@example.com`)
	if err != nil {
		t.Fatal(err)
	}
	other, err := ParseJID(`foo@example.com`)
	if err != nil {
		t.Fatal(err)
	}
	if plain.EqualBare(other) {
		t.Fatal("escaped localpart collided with a separate localpart")
	}
}

func TestParseJIDEnforcesDomainpartRules(t *testing.T) {
	if _, err := ParseJID("user@bücher.example"); err != nil {
		t.Fatalf("valid IDN domain rejected: %v", err)
	}
	if _, err := ParseJID("user@xn--bcher-kva.example"); err != nil {
		t.Fatalf("valid A-label domain rejected: %v", err)
	}
	for _, valid := range []string{"user@127.0.0.1", "user@[2001:db8::1]"} {
		if _, err := ParseJID(valid); err != nil {
			t.Fatalf("valid IP-literal JID %q rejected: %v", valid, err)
		}
	}
	longLabel := strings.Repeat("a", 64) + ".example"
	longDomain := strings.Repeat("a.", 127) + "example"
	for _, invalid := range []string{
		"user@example..com",
		"user@.example.com",
		"user@example.com..",
		"user@-.example.com",
		"user@example-.com",
		"user@" + longLabel,
		"user@" + longDomain,
		"user@2001:db8::1",
		"user@[127.0.0.1]",
	} {
		if _, err := ParseJID(invalid); err == nil {
			t.Errorf("invalid domainpart JID %q was accepted", invalid)
		}
	}
}
