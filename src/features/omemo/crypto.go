// Package omemo implements the protocol-neutral OMEMO state machine used by
// the bridge. OMEMO terminates at the bridge: it protects the XMPP leg between
// this account and other OMEMO devices, not the Matrix leg.
package omemo

import (
	"crypto/ed25519"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/sha512"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"strings"

	"filippo.io/edwards25519"
	"golang.org/x/crypto/curve25519"
	"golang.org/x/crypto/hkdf"
)

const (
	Protocol2      = "omemo2"
	ProtocolLegacy = "omemo0"
)

const (
	MaxWireMessageSize = 1 << 20
	MaxPreKeys         = 200
	MinPreKeys         = 25
	DefaultPreKeys     = 100
	MaxSkippedKeys     = 1000
	MaxDevices         = 512
	MaxSessions        = 1024
	MaxSCEBytes        = 512 << 10
)

var (
	ErrMalformed       = errors.New("malformed OMEMO data")
	ErrBadSignature    = errors.New("invalid OMEMO signed prekey signature")
	ErrNotForUs        = errors.New("OMEMO message is not encrypted for this device")
	ErrNoSession       = errors.New("no OMEMO session for device")
	ErrNoPreKey        = errors.New("OMEMO bundle has no prekey")
	ErrUnknownPreKey   = errors.New("OMEMO key exchange references an unknown prekey")
	ErrDuplicate       = errors.New("OMEMO message was already processed")
	ErrTooManySkipped  = errors.New("OMEMO message skips too many keys")
	ErrUntrusted       = errors.New("OMEMO device is not trusted")
	ErrIdentityChanged = errors.New("OMEMO device identity key changed")
)

// ValidDeviceID reports whether id is a legal OMEMO device id: a positive
// 31-bit integer (1..2^31-1).
func ValidDeviceID(id uint32) bool {
	return id > 0 && id <= 0x7fffffff
}

// NewDeviceID returns a cryptographically random valid device id.
func NewDeviceID(random io.Reader) (uint32, error) {
	if random == nil {
		random = rand.Reader
	}
	var b [4]byte
	for attempts := 0; attempts < 32; attempts++ {
		if _, err := io.ReadFull(random, b[:]); err != nil {
			return 0, fmt.Errorf("generate OMEMO device id: %w", err)
		}
		id := binary.BigEndian.Uint32(b[:]) & 0x7fffffff
		if id != 0 {
			return id, nil
		}
	}
	return 0, errors.New("failed to generate a non-zero OMEMO device id")
}

// Identity is an Ed25519 identity key pair, stored as its 32-byte seed. OMEMO 2
// transfers the identity key in Ed25519 form. Legacy OMEMO uses a separate
// adapter.
type Identity struct {
	Seed []byte `json:"seed"`
}

func GenerateIdentity(random io.Reader) (*Identity, error) {
	if random == nil {
		random = rand.Reader
	}
	var seed [32]byte
	if _, err := io.ReadFull(random, seed[:]); err != nil {
		return nil, fmt.Errorf("generate OMEMO identity: %w", err)
	}
	return &Identity{Seed: append([]byte(nil), seed[:]...)}, nil
}

func (id *Identity) validate() error {
	if id == nil || len(id.Seed) != ed25519.SeedSize {
		return fmt.Errorf("%w: identity seed", ErrMalformed)
	}
	return nil
}

func (id *Identity) Private() (ed25519.PrivateKey, error) {
	if err := id.validate(); err != nil {
		return nil, err
	}
	return ed25519.NewKeyFromSeed(id.Seed), nil
}

func (id *Identity) Public() ([]byte, error) {
	priv, err := id.Private()
	if err != nil {
		return nil, err
	}
	return append([]byte(nil), priv.Public().(ed25519.PublicKey)...), nil
}

// PublicKey returns the public identity key or nil if the identity is invalid.
func (id *Identity) PublicKey() []byte {
	pub, err := id.Public()
	if err != nil {
		return nil
	}
	return pub
}

// Sign signs message with the identity key (Ed25519).
func (id *Identity) Sign(message []byte) ([]byte, error) {
	priv, err := id.Private()
	if err != nil {
		return nil, err
	}
	return ed25519.Sign(priv, message), nil
}

// Curve25519Public converts an Ed25519 public key to its X25519 (Montgomery u)
// representation using the birational map from RFC 7748.
func Curve25519Public(edPublic []byte) ([]byte, error) {
	if len(edPublic) != ed25519.PublicKeySize {
		return nil, fmt.Errorf("%w: Ed25519 public key length", ErrMalformed)
	}
	point, err := new(edwards25519.Point).SetBytes(edPublic)
	if err != nil {
		return nil, fmt.Errorf("%w: invalid Ed25519 public key", ErrMalformed)
	}
	return append([]byte(nil), point.BytesMontgomery()...), nil
}

// Curve25519Private converts an Ed25519 private key seed into the X25519 scalar
// used for Diffie-Hellman with the corresponding public key.
func Curve25519Private(seed []byte) ([]byte, error) {
	if len(seed) != ed25519.SeedSize {
		return nil, fmt.Errorf("%w: Ed25519 seed length", ErrMalformed)
	}
	h := sha512.Sum512(seed)
	return append([]byte(nil), h[:32]...), nil
}

func x25519(private, public []byte) ([]byte, error) {
	if len(private) != 32 || len(public) != 32 {
		return nil, fmt.Errorf("%w: X25519 key length", ErrMalformed)
	}
	secret, err := curve25519.X25519(private, public)
	if err != nil {
		return nil, fmt.Errorf("%w: X25519 agreement failed", ErrMalformed)
	}
	return secret, nil
}

func generateX25519(random io.Reader) (private, public []byte, err error) {
	if random == nil {
		random = rand.Reader
	}
	private = make([]byte, 32)
	if _, err = io.ReadFull(random, private); err != nil {
		return nil, nil, err
	}
	public, err = curve25519.X25519(private, curve25519.Basepoint)
	if err != nil {
		return nil, nil, err
	}
	return private, public, nil
}

// x25519Public derives the public key for a private scalar.
func x25519Public(private []byte) ([]byte, error) {
	if len(private) != 32 {
		return nil, fmt.Errorf("%w: X25519 private key length", ErrMalformed)
	}
	return curve25519.X25519(private, curve25519.Basepoint)
}

// SignedPreKey is a signed X25519 prekey. Signature is an Ed25519 signature by
// the identity key over the raw 32-byte public key, as required by OMEMO 2.
type SignedPreKey struct {
	ID        uint32 `json:"id"`
	Private   []byte `json:"private"`
	Public    []byte `json:"public"`
	Signature []byte `json:"signature"`
	CreatedAt int64  `json:"created_at"`
}

// PreKey is a one-time X25519 prekey.
type PreKey struct {
	ID      uint32 `json:"id"`
	Private []byte `json:"private"`
	Public  []byte `json:"public"`
}

// PreKeyPublic is the public half of a one-time prekey.
type PreKeyPublic struct {
	ID     uint32
	Public []byte
}

// Bundle is the public OMEMO 2 key bundle of a device.
type Bundle struct {
	IdentityKey           []byte
	SignedPreKeyID        uint32
	SignedPreKey          []byte
	SignedPreKeySignature []byte
	PreKeys               []PreKeyPublic
}

func (b *Bundle) validate() error {
	if len(b.IdentityKey) != ed25519.PublicKeySize {
		return fmt.Errorf("%w: bundle identity key", ErrMalformed)
	}
	if !ValidDeviceID(b.SignedPreKeyID) || len(b.SignedPreKey) != 32 || len(b.SignedPreKeySignature) != ed25519.SignatureSize {
		return fmt.Errorf("%w: bundle signed prekey", ErrMalformed)
	}
	if len(b.PreKeys) > MaxPreKeys {
		return fmt.Errorf("%w: too many bundle prekeys", ErrMalformed)
	}
	seen := make(map[uint32]struct{}, len(b.PreKeys))
	for _, pk := range b.PreKeys {
		if !ValidDeviceID(pk.ID) || len(pk.Public) != 32 {
			return fmt.Errorf("%w: bundle prekey", ErrMalformed)
		}
		if _, ok := seen[pk.ID]; ok {
			return fmt.Errorf("%w: duplicate bundle prekey id", ErrMalformed)
		}
		seen[pk.ID] = struct{}{}
	}
	return nil
}

// VerifyBundle verifies the signed prekey signature in a bundle.
func VerifyBundle(b *Bundle) error {
	if err := b.validate(); err != nil {
		return err
	}
	if !ed25519.Verify(ed25519.PublicKey(b.IdentityKey), b.SignedPreKey, b.SignedPreKeySignature) {
		return ErrBadSignature
	}
	return nil
}

func newSignedPreKey(id uint32, identity *Identity, now int64, random io.Reader) (*SignedPreKey, error) {
	priv, pub, err := generateX25519(random)
	if err != nil {
		return nil, err
	}
	sig, err := identity.Sign(pub)
	if err != nil {
		return nil, err
	}
	return &SignedPreKey{ID: id, Private: priv, Public: pub, Signature: sig, CreatedAt: now}, nil
}

func newPreKey(id uint32, random io.Reader) (*PreKey, error) {
	priv, pub, err := generateX25519(random)
	if err != nil {
		return nil, err
	}
	return &PreKey{ID: id, Private: priv, Public: pub}, nil
}

// HKDF helpers. OMEMO uses SHA-256 with an all-zero salt for X3DH and fixed
// info strings for its KDF domains.

func hkdfSHA256(salt, input []byte, info string, length int) ([]byte, error) {
	reader := hkdf.New(sha256.New, input, salt, []byte(info))
	out := make([]byte, length)
	if _, err := io.ReadFull(reader, out); err != nil {
		return nil, err
	}
	return out, nil
}

func hmacSHA256(key, data []byte) []byte {
	h := hmac.New(sha256.New, key)
	_, _ = h.Write(data)
	return h.Sum(nil)
}

func allZero(b []byte) bool {
	var acc byte
	for _, v := range b {
		acc |= v
	}
	return acc == 0
}

func constantTimeEqual(a, b []byte) bool {
	return hmac.Equal(a, b)
}

// Fingerprint returns the XEP-0384 §8 verification fingerprint of an identity
// public key: SHA-256 of the key in its Curve25519 public form, rendered as
// eight lowercase hex groups. This matches other OMEMO implementations.
func Fingerprint(identityPublic []byte) string {
	curveKey := identityPublic
	if converted, err := Curve25519Public(identityPublic); err == nil {
		curveKey = converted
	}
	sum := sha256.Sum256(curveKey)
	encoded := hex.EncodeToString(sum[:])
	var b strings.Builder
	for i := 0; i < len(encoded); i += 8 {
		if i > 0 {
			b.WriteByte(' ')
		}
		b.WriteString(encoded[i : i+8])
	}
	return b.String()
}

// X3DHSharedSecret computes the initiator side of the OMEMO X3DH key exchange.
// It returns the 32-byte shared secret, associated data (IK_A || IK_B), the
// chosen prekey, and the initiator ephemeral public key.
func X3DHActive(identity *Identity, ephemeralPrivate []byte, bundle *Bundle, random io.Reader) (secret, ad, ephemeralPublic, preKeyPublic []byte, preKeyID, spkID uint32, err error) {
	if err = VerifyBundle(bundle); err != nil {
		return nil, nil, nil, nil, 0, 0, err
	}
	if len(bundle.PreKeys) == 0 {
		return nil, nil, nil, nil, 0, 0, ErrNoPreKey
	}
	if len(ephemeralPrivate) != 32 {
		return nil, nil, nil, nil, 0, 0, fmt.Errorf("%w: ephemeral key", ErrMalformed)
	}
	ephemeralPublic, err = x25519Public(ephemeralPrivate)
	if err != nil {
		return nil, nil, nil, nil, 0, 0, err
	}
	ownPublic, err := identity.Public()
	if err != nil {
		return nil, nil, nil, nil, 0, 0, err
	}
	ownPrivate, err := Curve25519Private(identity.Seed)
	if err != nil {
		return nil, nil, nil, nil, 0, 0, err
	}
	remotePublic, err := Curve25519Public(bundle.IdentityKey)
	if err != nil {
		return nil, nil, nil, nil, 0, 0, err
	}
	chosen, err := choosePreKey(bundle.PreKeys, random)
	if err != nil {
		return nil, nil, nil, nil, 0, 0, err
	}
	dh1, err := x25519(ownPrivate, bundle.SignedPreKey)
	if err != nil {
		return nil, nil, nil, nil, 0, 0, err
	}
	dh2, err := x25519(ephemeralPrivate, remotePublic)
	if err != nil {
		return nil, nil, nil, nil, 0, 0, err
	}
	dh3, err := x25519(ephemeralPrivate, bundle.SignedPreKey)
	if err != nil {
		return nil, nil, nil, nil, 0, 0, err
	}
	dh4, err := x25519(ephemeralPrivate, chosen.Public)
	if err != nil {
		return nil, nil, nil, nil, 0, 0, err
	}
	input := make([]byte, 0, 32+32*4)
	for i := 0; i < 32; i++ {
		input = append(input, 0xff)
	}
	input = append(input, dh1...)
	input = append(input, dh2...)
	input = append(input, dh3...)
	input = append(input, dh4...)
	secret, err = hkdfSHA256(make([]byte, 32), input, "OMEMO X3DH", 32)
	if err != nil {
		return nil, nil, nil, nil, 0, 0, err
	}
	ad = append(append([]byte(nil), ownPublic...), bundle.IdentityKey...)
	return secret, ad, ephemeralPublic, append([]byte(nil), chosen.Public...), chosen.ID, bundle.SignedPreKeyID, nil
}

// X3DHPassive computes the responder side of OMEMO X3DH. It requires the
// matched signed prekey and one-time prekey private keys (key exchanges must
// use a prekey).
func X3DHPassive(identity *Identity, signedPreKey *SignedPreKey, preKey *PreKey, remoteIdentityPublic, initiatorEphemeralPublic []byte) (secret, ad []byte, err error) {
	if err := identity.validate(); err != nil {
		return nil, nil, err
	}
	if signedPreKey == nil || len(signedPreKey.Private) != 32 || len(signedPreKey.Public) != 32 {
		return nil, nil, ErrUnknownPreKey
	}
	if preKey == nil || len(preKey.Private) != 32 || len(preKey.Public) != 32 {
		return nil, nil, ErrUnknownPreKey
	}
	if len(remoteIdentityPublic) != ed25519.PublicKeySize || len(initiatorEphemeralPublic) != 32 {
		return nil, nil, fmt.Errorf("%w: key exchange keys", ErrMalformed)
	}
	ownPublic, err := identity.Public()
	if err != nil {
		return nil, nil, err
	}
	ownPrivate, err := Curve25519Private(identity.Seed)
	if err != nil {
		return nil, nil, err
	}
	remotePublic, err := Curve25519Public(remoteIdentityPublic)
	if err != nil {
		return nil, nil, err
	}
	// The signed prekey belongs to this device, so its signature is verified
	// by remote initiators against our identity key, not here. The initiator's
	// identity key is authenticated through the pinned peer identity record.
	dh1, err := x25519(signedPreKey.Private, remotePublic)
	if err != nil {
		return nil, nil, err
	}
	dh2, err := x25519(ownPrivate, initiatorEphemeralPublic)
	if err != nil {
		return nil, nil, err
	}
	dh3, err := x25519(signedPreKey.Private, initiatorEphemeralPublic)
	if err != nil {
		return nil, nil, err
	}
	dh4, err := x25519(preKey.Private, initiatorEphemeralPublic)
	if err != nil {
		return nil, nil, err
	}
	input := make([]byte, 0, 32+32*4)
	for i := 0; i < 32; i++ {
		input = append(input, 0xff)
	}
	input = append(input, dh1...)
	input = append(input, dh2...)
	input = append(input, dh3...)
	input = append(input, dh4...)
	secret, err = hkdfSHA256(make([]byte, 32), input, "OMEMO X3DH", 32)
	if err != nil {
		return nil, nil, err
	}
	ad = append(append([]byte(nil), remoteIdentityPublic...), ownPublic...)
	return secret, ad, nil
}

func choosePreKey(keys []PreKeyPublic, random io.Reader) (PreKeyPublic, error) {
	if len(keys) == 0 {
		return PreKeyPublic{}, ErrNoPreKey
	}
	if random == nil {
		random = rand.Reader
	}
	var b [8]byte
	if _, err := io.ReadFull(random, b[:]); err != nil {
		return PreKeyPublic{}, err
	}
	idx := binary.BigEndian.Uint64(b[:]) % uint64(len(keys))
	return keys[idx], nil
}

// VerifyLabel checks the OMEMO 2 device label signature. A missing or invalid
// signature means the label must be ignored by callers.
func VerifyLabel(identityPublic []byte, label string, sig []byte) bool {
	if len(identityPublic) != ed25519.PublicKeySize || label == "" || len(sig) != ed25519.SignatureSize {
		return false
	}
	return ed25519.Verify(ed25519.PublicKey(identityPublic), []byte(label), sig)
}

// DecodeBase64 strictly decodes standard base64 with or without padding and
// rejects whitespace and non-canonical trailing bits.
func DecodeBase64(s string, max int) ([]byte, error) {
	if s == "" {
		return nil, nil
	}
	if len(s) > max*2 {
		return nil, fmt.Errorf("%w: base64 too large", ErrMalformed)
	}
	if strings.ContainsAny(s, " \t\r\n") {
		return nil, fmt.Errorf("%w: base64 whitespace", ErrMalformed)
	}
	dec := base64.StdEncoding.Strict()
	data, err := dec.DecodeString(s)
	if err == nil {
		if len(data) > max {
			return nil, fmt.Errorf("%w: decoded value too large", ErrMalformed)
		}
		return data, nil
	}
	data, rawErr := base64.RawStdEncoding.Strict().DecodeString(s)
	if rawErr != nil || len(data) > max {
		return nil, fmt.Errorf("%w: invalid base64", ErrMalformed)
	}
	return data, nil
}

// EncodeBase64 encodes data as standard padded base64.
func EncodeBase64(data []byte) string {
	return base64.StdEncoding.EncodeToString(data)
}
