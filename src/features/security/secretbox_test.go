package security

import (
	"bytes"
	"encoding/base64"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func testBox(t *testing.T) *Box {
	t.Helper()
	key, err := GenerateKey(bytes.NewReader(bytes.Repeat([]byte{7}, KeySize)))
	if err != nil {
		t.Fatal(err)
	}
	box, err := ParseKey(key)
	if err != nil {
		t.Fatal(err)
	}
	return box
}

func TestSealOpenRoundTripAndAAD(t *testing.T) {
	box := testBox(t)
	ciphertext, err := box.Seal([]byte("hunter2"), []byte("alice@example.com"))
	if err != nil {
		t.Fatal(err)
	}
	if ciphertext == "hunter2" {
		t.Fatal("ciphertext contains plaintext")
	}
	plain, err := box.Open(ciphertext, []byte("alice@example.com"))
	if err != nil || string(plain) != "hunter2" {
		t.Fatalf("Open = %q, %v", plain, err)
	}
	if _, err := box.Open(ciphertext, []byte("bob@example.com")); !errors.Is(err, ErrCannotDecrypt) {
		t.Fatalf("wrong AAD error = %v", err)
	}
	// Nonces must not repeat even for the same plaintext.
	second, _ := box.Seal([]byte("hunter2"), []byte("alice@example.com"))
	if second == ciphertext {
		t.Fatal("seal reused a nonce")
	}
}

func TestOpenRejectsTamperingAndBadFormats(t *testing.T) {
	box := testBox(t)
	ciphertext, _ := box.Seal([]byte("secret"), []byte("a"))
	raw, _ := base64.RawStdEncoding.DecodeString(ciphertext[len("v1:"):])
	raw[len(raw)-1] ^= 1
	tampered := "v1:" + base64.RawStdEncoding.EncodeToString(raw)
	if _, err := box.Open(tampered, []byte("a")); !errors.Is(err, ErrCannotDecrypt) {
		t.Fatalf("tampered error = %v", err)
	}
	for _, input := range []string{"", "v2:abc", "v1:!!!", "v1:" + base64.RawStdEncoding.EncodeToString([]byte("short"))} {
		if _, err := box.Open(input, nil); !errors.Is(err, ErrMalformedSecret) {
			t.Errorf("Open(%q) error = %v, want ErrMalformedSecret", input, err)
		}
	}
}

func TestParseKeyValidation(t *testing.T) {
	for _, key := range []string{"", "not-base64", base64.StdEncoding.EncodeToString(make([]byte, 16))} {
		if _, err := ParseKey(key); !errors.Is(err, ErrInvalidKey) {
			t.Errorf("ParseKey(%q) error = %v", key, err)
		}
	}
}

func TestLoadKeyRequiresPrivatePermissions(t *testing.T) {
	path := filepath.Join(t.TempDir(), "key")
	key := base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{1}, KeySize))
	if err := os.WriteFile(path, []byte(key), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadKey(path); !errors.Is(err, ErrInvalidKey) {
		t.Fatalf("world-readable key accepted: %v", err)
	}
	if err := os.Chmod(path, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadKey(path); err != nil {
		t.Fatalf("private key rejected: %v", err)
	}
	dir := filepath.Join(t.TempDir(), "keydir")
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadKey(dir); !errors.Is(err, ErrInvalidKey) {
		t.Fatalf("directory accepted as key file: %v", err)
	}
	large := filepath.Join(t.TempDir(), "large")
	if err := os.WriteFile(large, append([]byte(key), bytes.Repeat([]byte(" "), maxKeyFileSize)...), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadKey(large); !errors.Is(err, ErrInvalidKey) {
		t.Fatalf("oversized key file accepted: %v", err)
	}
}

func TestDeriveIsPurposeSeparatedAndDeterministic(t *testing.T) {
	master := testBox(t)
	omemo, err := master.Derive("omemo-v1")
	if err != nil {
		t.Fatal(err)
	}
	other, err := master.Derive("other-v1")
	if err != nil {
		t.Fatal(err)
	}
	again, err := master.Derive("omemo-v1")
	if err != nil {
		t.Fatal(err)
	}
	sealed, err := omemo.Seal([]byte("private key"), []byte("account-aad"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := other.Open(sealed, []byte("account-aad")); !errors.Is(err, ErrCannotDecrypt) {
		t.Fatalf("wrong derived purpose opened ciphertext: %v", err)
	}
	if _, err := master.Open(sealed, []byte("account-aad")); !errors.Is(err, ErrCannotDecrypt) {
		t.Fatalf("master box opened derived ciphertext: %v", err)
	}
	plain, err := again.Open(sealed, []byte("account-aad"))
	if err != nil || string(plain) != "private key" {
		t.Fatalf("derived box could not open its ciphertext: %v %q", err, plain)
	}
	if _, err := omemo.Open(sealed, []byte("account-b")); !errors.Is(err, ErrCannotDecrypt) {
		t.Fatalf("derived ciphertext accepted under wrong AAD: %v", err)
	}
	if _, err := master.Derive(""); !errors.Is(err, ErrInvalidKey) {
		t.Fatalf("empty purpose accepted: %v", err)
	}
}
