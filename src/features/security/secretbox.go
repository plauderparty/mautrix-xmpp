// Package security provides versioned authenticated encryption for credentials
// that the bridge must recover in plaintext (XMPP passwords), resumable stream
// state, invitations and OMEMO private state. Recoverable secrets use
// AES-256-GCM (NIST SP 800-38D) with a random 96-bit nonce; AAD binds ciphertext
// to its owner and purpose. The version prefix reserves format migration.
package security

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"

	"crypto/sha256"
	"golang.org/x/crypto/hkdf"
)

const (
	// KeySize is the 256-bit master key length required by ParseKey and Seal.
	KeySize        = 32
	cipherVersion  = "v1"
	maxKeyFileSize = 4096
)

var (
	// ErrInvalidKey reports a missing, malformed or unprotected encryption key.
	ErrInvalidKey = errors.New("invalid encryption key")
	// ErrMalformedSecret reports an invalid sealed value or unsupported version.
	ErrMalformedSecret = errors.New("malformed encrypted secret")
	// ErrCannotDecrypt reports authentication failure for a sealed value.
	ErrCannotDecrypt = errors.New("cannot decrypt secret")
)

// Box encrypts secrets with AES-256-GCM. It is safe for concurrent use.
type Box struct {
	aead cipher.AEAD
	key  []byte
}

// InviteAAD binds an encrypted room password to its account and room so it
// cannot be transplanted to another invitation.
func InviteAAD(account, room string) []byte {
	return []byte("xmpp-muc-invite\x00" + account + "\x00" + room)
}

// ParseKey decodes a 32-byte key encoded as standard or unpadded base64.
func ParseKey(encoded string) (*Box, error) {
	encoded = strings.TrimSpace(encoded)
	data, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil {
		data, err = base64.RawStdEncoding.DecodeString(encoded)
	}
	if err != nil || len(data) != KeySize {
		return nil, fmt.Errorf("%w: expected %d bytes encoded as base64", ErrInvalidKey, KeySize)
	}
	block, err := aes.NewCipher(data)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidKey, err)
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidKey, err)
	}
	return &Box{aead: aead, key: append([]byte(nil), data...)}, nil
}

// Derive returns a purpose-specific Box using HKDF-SHA256 from the master key.
// The original key file format and existing ciphertexts are unchanged.
func (b *Box) Derive(purpose string) (*Box, error) {
	if b == nil || len(b.key) != KeySize || purpose == "" {
		return nil, ErrInvalidKey
	}
	reader := hkdf.New(sha256.New, b.key, nil, []byte("mautrix-xmpp key derivation v1\x00"+purpose))
	key := make([]byte, KeySize)
	if _, err := io.ReadFull(reader, key); err != nil {
		return nil, fmt.Errorf("derive key: %w", err)
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	return &Box{aead: aead, key: key}, nil
}

// LoadKey reads a base64 key file. It refuses group/world-readable files and
// checks the opened file descriptor so the permission check and read cannot be
// separated by a path replacement.
func LoadKey(path string) (*Box, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open encryption key: %w", err)
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return nil, fmt.Errorf("stat encryption key: %w", err)
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("%w: encryption key %s must be a regular file", ErrInvalidKey, path)
	}
	if info.Mode().Perm()&0o077 != 0 {
		return nil, fmt.Errorf("%w: key file %s must not be readable by group or others", ErrInvalidKey, path)
	}
	data, err := io.ReadAll(io.LimitReader(file, maxKeyFileSize+1))
	if err != nil {
		return nil, fmt.Errorf("read encryption key: %w", err)
	}
	if len(data) > maxKeyFileSize {
		return nil, fmt.Errorf("%w: encryption key file %s is too large", ErrInvalidKey, path)
	}
	return ParseKey(string(data))
}

// GenerateKey returns a new random key in the format accepted by ParseKey.
func GenerateKey(random io.Reader) (string, error) {
	if random == nil {
		random = rand.Reader
	}
	key := make([]byte, KeySize)
	if _, err := io.ReadFull(random, key); err != nil {
		return "", fmt.Errorf("generate encryption key: %w", err)
	}
	return base64.StdEncoding.EncodeToString(key), nil
}

// Seal encrypts plaintext and binds it to aad. The result is
// "v1:" followed by base64(nonce || ciphertext-and-tag).
func (b *Box) Seal(plaintext, aad []byte) (string, error) {
	if b == nil || b.aead == nil {
		return "", ErrInvalidKey
	}
	nonce := make([]byte, b.aead.NonceSize())
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		return "", fmt.Errorf("generate nonce: %w", err)
	}
	out := b.aead.Seal(nonce, nonce, plaintext, aad)
	return cipherVersion + ":" + base64.RawStdEncoding.EncodeToString(out), nil
}

// Open authenticates and decrypts a value produced by Seal with the same aad.
func (b *Box) Open(encoded string, aad []byte) ([]byte, error) {
	if b == nil || b.aead == nil {
		return nil, ErrInvalidKey
	}
	version, payload, ok := strings.Cut(encoded, ":")
	if !ok || version != cipherVersion {
		return nil, ErrMalformedSecret
	}
	data, err := base64.RawStdEncoding.DecodeString(payload)
	if err != nil || len(data) < b.aead.NonceSize()+b.aead.Overhead() {
		return nil, ErrMalformedSecret
	}
	nonce := data[:b.aead.NonceSize()]
	plaintext, err := b.aead.Open(nil, nonce, data[b.aead.NonceSize():], aad)
	if err != nil {
		return nil, ErrCannotDecrypt
	}
	return plaintext, nil
}
