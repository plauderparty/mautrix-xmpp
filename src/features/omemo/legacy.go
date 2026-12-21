package omemo

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"sort"
	"strconv"
	"time"

	"go.mau.fi/libsignal/ecc"
	"go.mau.fi/libsignal/keys/identity"
	"go.mau.fi/libsignal/keys/prekey"
	"go.mau.fi/libsignal/logger"
	"go.mau.fi/libsignal/protocol"
	"go.mau.fi/libsignal/serialize"
	"go.mau.fi/libsignal/session"
	"go.mau.fi/libsignal/signalerror"
	"go.mau.fi/libsignal/state/record"
	"go.mau.fi/libsignal/util/optional"
	"golang.org/x/crypto/curve25519"
)

var legacySerializer = serialize.NewProtoBufSerializer()

type silentSignalLogger struct{}

func (silentSignalLogger) Debug(string, string)   {}
func (silentSignalLogger) Info(string, string)    {}
func (silentSignalLogger) Warning(string, string) {}
func (silentSignalLogger) Error(string, string)   {}
func (silentSignalLogger) Configure(string)       {}

func init() {
	var l logger.Loggable = silentSignalLogger{}
	logger.Setup(&l)
}

// LegacyPreKey is a Curve25519 one-time prekey stored as raw 32-byte keys.
type LegacyPreKey struct {
	ID      uint32 `json:"id"`
	Private []byte `json:"private"`
	Public  []byte `json:"public"`
}

// LegacySignedPreKey holds the Curve25519 signed prekey used by OMEMO 0.3.
type LegacySignedPreKey struct {
	ID        uint32 `json:"id"`
	Private   []byte `json:"private"`
	Public    []byte `json:"public"`
	Signature []byte `json:"signature"`
	CreatedAt int64  `json:"created_at"`
}

// LegacyState is the OMEMO 0.3 (libsignal-compatible) state for one account.
// Sessions are serialized libsignal SessionRecords keyed by peer JID + device.
type LegacyState struct {
	IdentityPrivate []byte              `json:"identity_private"`
	IdentityPublic  []byte              `json:"identity_public"`
	RegistrationID  uint32              `json:"registration_id"`
	SignedPreKey    *LegacySignedPreKey `json:"signed_pre_key"`
	OldSignedPreKey *LegacySignedPreKey `json:"old_signed_pre_key,omitempty"`
	PreKeys         []*LegacyPreKey     `json:"pre_keys"`
	NextPreKeyID    uint32              `json:"next_pre_key_id"`
	Sessions        map[string][]byte   `json:"sessions,omitempty"`
}

// LegacyBundle is the public OMEMO 0.3 bundle of a device. Keys are kept in
// libsignal wire form (0x05 prefix + 32-byte Curve25519 key).
type LegacyBundle struct {
	IdentityKey           []byte
	SignedPreKeyID        uint32
	SignedPreKey          []byte
	SignedPreKeySignature []byte
	PreKeys               []LegacyBundlePreKey
}

type LegacyBundlePreKey struct {
	ID     uint32
	Public []byte
}

// validLegacyPublicKey validates a libsignal Curve25519 public key before it
// reaches libsignal's permissive decoder. It requires the 0x05 type prefix and
// rejects all-zero and low-order points that would make X25519 agree on zero.
func validLegacyPublicKey(raw []byte) bool {
	if len(raw) != 33 || raw[0] != ecc.DjbType {
		return false
	}
	var scalar [32]byte
	scalar[0] = 1
	_, err := curve25519.X25519(scalar[:], raw[1:])
	return err == nil
}

func (b *LegacyBundle) validate() error {
	if b == nil {
		return fmt.Errorf("%w: nil legacy bundle", ErrMalformed)
	}
	if !validLegacyPublicKey(b.IdentityKey) ||
		!ValidDeviceID(b.SignedPreKeyID) || !validLegacyPublicKey(b.SignedPreKey) ||
		len(b.SignedPreKeySignature) != 64 || len(b.PreKeys) > MaxPreKeys {
		return fmt.Errorf("%w: legacy bundle", ErrMalformed)
	}
	signingKey, err := ecc.DecodePoint(b.IdentityKey, 0)
	if err != nil {
		return fmt.Errorf("%w: legacy identity key", ErrMalformed)
	}
	var signature [64]byte
	copy(signature[:], b.SignedPreKeySignature)
	if !ecc.VerifySignature(signingKey, b.SignedPreKey, signature) {
		return fmt.Errorf("%w: legacy signed prekey signature", ErrMalformed)
	}
	seen := make(map[uint32]struct{}, len(b.PreKeys))
	for _, pk := range b.PreKeys {
		if !ValidDeviceID(pk.ID) || !validLegacyPublicKey(pk.Public) {
			return fmt.Errorf("%w: legacy bundle prekey", ErrMalformed)
		}
		if _, ok := seen[pk.ID]; ok {
			return fmt.Errorf("%w: duplicate legacy prekey", ErrMalformed)
		}
		seen[pk.ID] = struct{}{}
	}
	return nil
}

// VerifyLegacyBundle checks key formats, the signed prekey signature and
// duplicate prekey IDs before an untrusted remote bundle is pinned or used.
func (b *LegacyBundle) VerifyLegacyBundle() error { return b.validate() }

func legacyKeyPair(privRaw, pubRaw []byte) (*ecc.ECKeyPair, error) {
	if len(privRaw) != 32 || len(pubRaw) != 32 {
		return nil, fmt.Errorf("%w: legacy key length", ErrMalformed)
	}
	var priv, pub [32]byte
	copy(priv[:], privRaw)
	copy(pub[:], pubRaw)
	return ecc.NewECKeyPair(ecc.NewDjbECPublicKey(pub), ecc.NewDjbECPrivateKey(priv)), nil
}

func newLegacyKey(random io.Reader) (priv, pub []byte, err error) {
	if random == nil {
		random = rand.Reader
	}
	priv = make([]byte, 32)
	if _, err = io.ReadFull(random, priv); err != nil {
		return nil, nil, err
	}
	kp := ecc.CreateKeyPair(priv)
	p := kp.PrivateKey().Serialize()
	priv = append([]byte(nil), p[:]...)
	pub = append([]byte(nil), kp.PublicKey().Serialize()[1:]...)
	return priv, pub, nil
}

func (l *LegacyState) validate() error {
	if l == nil {
		return nil
	}
	if len(l.IdentityPrivate) != 32 || len(l.IdentityPublic) != 32 || l.RegistrationID != 0 {
		return fmt.Errorf("%w: legacy identity", ErrMalformed)
	}
	idPair := ecc.CreateKeyPair(l.IdentityPrivate)
	idPub := idPair.PublicKey().PublicKey()
	if !constantTimeEqual(idPub[:], l.IdentityPublic) {
		return fmt.Errorf("%w: legacy identity key mismatch", ErrMalformed)
	}
	if l.SignedPreKey == nil || !ValidDeviceID(l.SignedPreKey.ID) || len(l.SignedPreKey.Private) != 32 || len(l.SignedPreKey.Public) != 32 || len(l.SignedPreKey.Signature) != 64 || !verifyLegacySignedPreKey(idPair, l.SignedPreKey) || !legacyKeyPairMatches(l.SignedPreKey.Private, l.SignedPreKey.Public) {
		return fmt.Errorf("%w: legacy signed prekey", ErrMalformed)
	}
	if l.OldSignedPreKey != nil && (!ValidDeviceID(l.OldSignedPreKey.ID) || l.OldSignedPreKey.ID == l.SignedPreKey.ID || len(l.OldSignedPreKey.Private) != 32 || len(l.OldSignedPreKey.Public) != 32 || len(l.OldSignedPreKey.Signature) != 64 || !verifyLegacySignedPreKey(idPair, l.OldSignedPreKey) || !legacyKeyPairMatches(l.OldSignedPreKey.Private, l.OldSignedPreKey.Public)) {
		return fmt.Errorf("%w: legacy old signed prekey", ErrMalformed)
	}
	if len(l.PreKeys) > MaxPreKeys || l.NextPreKeyID == 0 || l.NextPreKeyID > 0x7fffffff {
		return fmt.Errorf("%w: legacy prekeys", ErrMalformed)
	}
	seen := make(map[uint32]struct{}, len(l.PreKeys))
	for _, pk := range l.PreKeys {
		if pk == nil || !ValidDeviceID(pk.ID) || len(pk.Private) != 32 || len(pk.Public) != 32 || !legacyKeyPairMatches(pk.Private, pk.Public) {
			return fmt.Errorf("%w: legacy prekey", ErrMalformed)
		}
		if _, ok := seen[pk.ID]; ok {
			return fmt.Errorf("%w: duplicate legacy prekey", ErrMalformed)
		}
		seen[pk.ID] = struct{}{}
	}
	if len(l.Sessions) > MaxSessions {
		return fmt.Errorf("%w: too many legacy sessions", ErrMalformed)
	}
	for key, raw := range l.Sessions {
		if key == "" || len(raw) == 0 || len(raw) > MaxWireMessageSize {
			return fmt.Errorf("%w: legacy session", ErrMalformed)
		}
		if _, err := record.NewSessionFromBytes(raw, legacySerializer.Session, legacySerializer.State); err != nil {
			return fmt.Errorf("%w: legacy session record: %v", ErrMalformed, err)
		}
	}
	return nil
}

func legacyKeyPairMatches(private, public []byte) bool {
	if len(private) != 32 || len(public) != 32 {
		return false
	}
	kp := ecc.CreateKeyPair(private)
	derived := kp.PublicKey().PublicKey()
	return constantTimeEqual(derived[:], public)
}

func verifyLegacySignedPreKey(idPair *ecc.ECKeyPair, spk *LegacySignedPreKey) bool {
	if idPair == nil || spk == nil || len(spk.Public) != 32 || len(spk.Signature) != 64 {
		return false
	}
	var sig [64]byte
	copy(sig[:], spk.Signature)
	message := append([]byte{ecc.DjbType}, spk.Public...)
	return ecc.VerifySignature(idPair.PublicKey(), message, sig)
}

func cloneLegacyState(l *LegacyState) *LegacyState {
	if l == nil {
		return nil
	}
	out := *l
	out.IdentityPrivate = append([]byte(nil), l.IdentityPrivate...)
	out.IdentityPublic = append([]byte(nil), l.IdentityPublic...)
	if l.SignedPreKey != nil {
		spk := *l.SignedPreKey
		spk.Private = append([]byte(nil), spk.Private...)
		spk.Public = append([]byte(nil), spk.Public...)
		spk.Signature = append([]byte(nil), spk.Signature...)
		out.SignedPreKey = &spk
	}
	if l.OldSignedPreKey != nil {
		spk := *l.OldSignedPreKey
		spk.Private = append([]byte(nil), spk.Private...)
		spk.Public = append([]byte(nil), spk.Public...)
		spk.Signature = append([]byte(nil), spk.Signature...)
		out.OldSignedPreKey = &spk
	}
	out.PreKeys = make([]*LegacyPreKey, len(l.PreKeys))
	for i, pk := range l.PreKeys {
		cp := *pk
		cp.Private = append([]byte(nil), pk.Private...)
		cp.Public = append([]byte(nil), pk.Public...)
		out.PreKeys[i] = &cp
	}
	out.Sessions = make(map[string][]byte, len(l.Sessions))
	for k, v := range l.Sessions {
		out.Sessions[k] = append([]byte(nil), v...)
	}
	return &out
}

func (l *LegacyState) nextID(used map[uint32]struct{}) (uint32, error) {
	for attempts := 0; attempts < 0x7fffffff; attempts++ {
		id := l.NextPreKeyID
		if id == 0 || id > 0x7fffffff {
			id = 1
		}
		l.NextPreKeyID = id + 1
		if l.NextPreKeyID > 0x7fffffff {
			l.NextPreKeyID = 1
		}
		if _, exists := used[id]; !exists {
			return id, nil
		}
	}
	return 0, errors.New("no available legacy prekey id")
}

func newLegacySignedPreKey(id uint32, identityPriv, identityPub []byte, now int64, random io.Reader) (*LegacySignedPreKey, error) {
	priv, pub, err := newLegacyKey(random)
	if err != nil {
		return nil, err
	}
	idPair, err := legacyKeyPair(identityPriv, identityPub)
	if err != nil {
		return nil, err
	}
	spkPair, err := legacyKeyPair(priv, pub)
	if err != nil {
		return nil, err
	}
	sig := ecc.CalculateSignature(idPair.PrivateKey(), spkPair.PublicKey().Serialize())
	spk := &LegacySignedPreKey{ID: id, Private: priv, Public: pub, Signature: append([]byte(nil), sig[:]...), CreatedAt: now}
	return spk, nil
}

func newLegacyState(now int64, random io.Reader) (*LegacyState, error) {
	idPriv, idPub, err := newLegacyKey(random)
	if err != nil {
		return nil, err
	}
	l := &LegacyState{
		IdentityPrivate: idPriv,
		IdentityPublic:  idPub,
		RegistrationID:  0,
		PreKeys:         make([]*LegacyPreKey, 0, DefaultPreKeys),
		NextPreKeyID:    1,
		Sessions:        make(map[string][]byte),
	}
	used := make(map[uint32]struct{})
	spkID, err := l.nextID(used)
	if err != nil {
		return nil, err
	}
	used[spkID] = struct{}{}
	l.SignedPreKey, err = newLegacySignedPreKey(spkID, idPriv, idPub, now, random)
	if err != nil {
		return nil, err
	}
	if err := l.refill(random); err != nil {
		return nil, err
	}
	return l, nil
}

func (l *LegacyState) refill(random io.Reader) error {
	if random == nil {
		random = rand.Reader
	}
	if len(l.PreKeys) >= MinPreKeys {
		return nil
	}
	target := DefaultPreKeys - len(l.PreKeys)
	used := make(map[uint32]struct{}, len(l.PreKeys)+2)
	for _, pk := range l.PreKeys {
		used[pk.ID] = struct{}{}
	}
	used[l.SignedPreKey.ID] = struct{}{}
	if l.OldSignedPreKey != nil {
		used[l.OldSignedPreKey.ID] = struct{}{}
	}
	for i := 0; i < target && len(l.PreKeys) < MaxPreKeys; i++ {
		id, err := l.nextID(used)
		if err != nil {
			return err
		}
		priv, pub, err := newLegacyKey(random)
		if err != nil {
			return err
		}
		l.PreKeys = append(l.PreKeys, &LegacyPreKey{ID: id, Private: priv, Public: pub})
		used[id] = struct{}{}
	}
	return nil
}

func (l *LegacyState) rotateSignedPreKey(now int64, random io.Reader) error {
	used := make(map[uint32]struct{}, len(l.PreKeys)+4)
	for _, pk := range l.PreKeys {
		used[pk.ID] = struct{}{}
	}
	if l.SignedPreKey != nil {
		used[l.SignedPreKey.ID] = struct{}{}
	}
	if l.OldSignedPreKey != nil {
		used[l.OldSignedPreKey.ID] = struct{}{}
	}
	id, err := l.nextID(used)
	if err != nil {
		return err
	}
	spk, err := newLegacySignedPreKey(id, l.IdentityPrivate, l.IdentityPublic, now, random)
	if err != nil {
		return err
	}
	l.OldSignedPreKey = l.SignedPreKey
	l.SignedPreKey = spk
	return nil
}

// EnsureLegacy ensures the OMEMO 0.3 identity exists and is replenished and
// rotated as necessary. It reports whether persisted state changed.
func (a *Account) EnsureLegacy(now int64, rotation time.Duration, random io.Reader) (bool, error) {
	if random == nil {
		random = rand.Reader
	}
	changed := false
	if a.Legacy == nil {
		state, err := newLegacyState(now, random)
		if err != nil {
			return false, err
		}
		a.Legacy = state
		return true, nil
	}
	beforeKeys, beforeSPK := len(a.Legacy.PreKeys), a.Legacy.SignedPreKey.ID
	if len(a.Legacy.PreKeys) < MinPreKeys {
		if err := a.Legacy.refill(random); err != nil {
			return false, err
		}
	}
	if rotation <= 0 {
		rotation = 30 * 24 * time.Hour
	}
	if a.Legacy.SignedPreKey.CreatedAt == 0 || now-a.Legacy.SignedPreKey.CreatedAt >= int64(rotation/time.Second) {
		if err := a.Legacy.rotateSignedPreKey(now, random); err != nil {
			return false, err
		}
	}
	changed = len(a.Legacy.PreKeys) != beforeKeys || a.Legacy.SignedPreKey.ID != beforeSPK
	return changed, nil
}

// LegacyBundle returns the public OMEMO 0.3 bundle for publishing.
func (a *Account) LegacyBundle() (*LegacyBundle, error) {
	if a.Legacy == nil {
		return nil, errors.New("legacy OMEMO state is not initialized")
	}
	if err := a.Legacy.validate(); err != nil {
		return nil, err
	}
	b := &LegacyBundle{
		IdentityKey:           append([]byte{ecc.DjbType}, a.Legacy.IdentityPublic...),
		SignedPreKeyID:        a.Legacy.SignedPreKey.ID,
		SignedPreKey:          append([]byte{ecc.DjbType}, a.Legacy.SignedPreKey.Public...),
		SignedPreKeySignature: append([]byte(nil), a.Legacy.SignedPreKey.Signature...),
	}
	for _, pk := range a.Legacy.PreKeys {
		b.PreKeys = append(b.PreKeys, LegacyBundlePreKey{ID: pk.ID, Public: append([]byte{ecc.DjbType}, pk.Public...)})
	}
	sort.Slice(b.PreKeys, func(i, j int) bool { return b.PreKeys[i].ID < b.PreKeys[j].ID })
	return b, nil
}

// legacyStore adapts LegacyState to the libsignal store interfaces for one
// operation. Mutations are committed back to LegacyState only by commit().
type legacyStore struct {
	target   *LegacyState
	state    *LegacyState
	sessions map[string]*record.Session
	dirty    map[string]bool
	prekeys  map[uint32]*PreKey
	removed  map[uint32]bool
}

func newLegacyStore(state *LegacyState) *legacyStore {
	return &legacyStore{
		target: state, state: cloneLegacyState(state), sessions: make(map[string]*record.Session),
		dirty: make(map[string]bool), prekeys: make(map[uint32]*PreKey),
		removed: make(map[uint32]bool),
	}
}

func legacySessionKey(addr *protocol.SignalAddress) string {
	return addr.Name() + "\x00" + strconv.FormatUint(uint64(addr.DeviceID()), 10)
}

func (s *legacyStore) commit() error {
	if s.state.Sessions == nil {
		s.state.Sessions = make(map[string][]byte)
	}
	for key, rec := range s.sessions {
		if !s.dirty[key] {
			continue
		}
		raw := rec.Serialize()
		if len(raw) == 0 || len(raw) > MaxWireMessageSize {
			return fmt.Errorf("%w: legacy session record", ErrMalformed)
		}
		s.state.Sessions[key] = raw
	}
	for id := range s.removed {
		for i, pk := range s.state.PreKeys {
			if pk.ID == id {
				s.state.PreKeys = append(s.state.PreKeys[:i], s.state.PreKeys[i+1:]...)
				break
			}
		}
	}
	if err := s.state.refill(rand.Reader); err != nil {
		return err
	}
	if s.target != nil && s.state != nil {
		*s.target = *s.state
	}
	return nil
}

func (s *legacyStore) LoadSession(_ context.Context, addr *protocol.SignalAddress) (*record.Session, error) {
	key := legacySessionKey(addr)
	if rec, ok := s.sessions[key]; ok {
		return rec, nil
	}
	if raw := s.state.Sessions[key]; len(raw) > 0 {
		rec, err := record.NewSessionFromBytes(raw, legacySerializer.Session, legacySerializer.State)
		if err != nil {
			return nil, fmt.Errorf("%w: legacy session: %v", ErrMalformed, err)
		}
		s.sessions[key] = rec
		return rec, nil
	}
	rec := record.NewSession(legacySerializer.Session, legacySerializer.State)
	s.sessions[key] = rec
	return rec, nil
}

func (s *legacyStore) StoreSession(_ context.Context, addr *protocol.SignalAddress, rec *record.Session) error {
	key := legacySessionKey(addr)
	s.sessions[key] = rec
	s.dirty[key] = true
	return nil
}

func (s *legacyStore) ContainsSession(_ context.Context, addr *protocol.SignalAddress) (bool, error) {
	key := legacySessionKey(addr)
	if s.dirty[key] {
		return true, nil
	}
	_, ok := s.state.Sessions[key]
	return ok, nil
}

func (s *legacyStore) DeleteSession(_ context.Context, addr *protocol.SignalAddress) error {
	key := legacySessionKey(addr)
	delete(s.state.Sessions, key)
	delete(s.sessions, key)
	delete(s.dirty, key)
	return nil
}

func (s *legacyStore) DeleteAllSessions(_ context.Context) error {
	s.state.Sessions = make(map[string][]byte)
	s.sessions = make(map[string]*record.Session)
	s.dirty = make(map[string]bool)
	return nil
}

func (s *legacyStore) GetSubDeviceSessions(_ context.Context, name string) ([]uint32, error) {
	var out []uint32
	prefix := name + "\x00"
	for key := range s.state.Sessions {
		if len(key) > len(prefix) && key[:len(prefix)] == prefix {
			if id, err := strconv.ParseUint(key[len(prefix):], 10, 32); err == nil {
				out = append(out, uint32(id))
			}
		}
	}
	return out, nil
}

func (s *legacyStore) LoadPreKey(_ context.Context, id uint32) (*record.PreKey, error) {
	for _, pk := range s.state.PreKeys {
		if pk.ID == id {
			kp, err := legacyKeyPair(pk.Private, pk.Public)
			if err != nil {
				return nil, err
			}
			return record.NewPreKey(id, kp, legacySerializer.PreKeyRecord), nil
		}
	}
	return nil, nil
}
func (s *legacyStore) StorePreKey(_ context.Context, id uint32, rec *record.PreKey) error {
	kp := rec.KeyPair()
	priv := kp.PrivateKey().Serialize()
	pub := kp.PublicKey().PublicKey()
	entry := &LegacyPreKey{ID: id, Private: append([]byte(nil), priv[:]...), Public: append([]byte(nil), pub[:]...)}
	s.state.PreKeys = append(s.state.PreKeys, entry)
	return nil
}
func (s *legacyStore) ContainsPreKey(_ context.Context, id uint32) (bool, error) {
	for _, pk := range s.state.PreKeys {
		if pk.ID == id {
			return true, nil
		}
	}
	return false, nil
}
func (s *legacyStore) RemovePreKey(_ context.Context, id uint32) error {
	// Defer the mutation to commit() so a failed decryption cannot consume a
	// one-time prekey or desynchronise the stored account state.
	s.removed[id] = true
	return nil
}

func (s *legacyStore) LoadSignedPreKey(_ context.Context, id uint32) (*record.SignedPreKey, error) {
	var spk *LegacySignedPreKey
	if s.state.SignedPreKey != nil && s.state.SignedPreKey.ID == id {
		spk = s.state.SignedPreKey
	} else if s.state.OldSignedPreKey != nil && s.state.OldSignedPreKey.ID == id {
		spk = s.state.OldSignedPreKey
	}
	if spk == nil {
		return nil, nil
	}
	kp, err := legacyKeyPair(spk.Private, spk.Public)
	if err != nil {
		return nil, err
	}
	var sig [64]byte
	copy(sig[:], spk.Signature)
	return record.NewSignedPreKey(id, spk.CreatedAt, kp, sig, legacySerializer.SignedPreKeyRecord), nil
}
func (s *legacyStore) LoadSignedPreKeys(_ context.Context) ([]*record.SignedPreKey, error) {
	var out []*record.SignedPreKey
	for _, spk := range []*LegacySignedPreKey{s.state.SignedPreKey, s.state.OldSignedPreKey} {
		if spk == nil {
			continue
		}
		rec, err := s.LoadSignedPreKey(context.Background(), spk.ID)
		if err != nil {
			return nil, err
		}
		if rec != nil {
			out = append(out, rec)
		}
	}
	return out, nil
}
func (s *legacyStore) StoreSignedPreKey(_ context.Context, id uint32, rec *record.SignedPreKey) error {
	kp := rec.KeyPair()
	priv := kp.PrivateKey().Serialize()
	pub := kp.PublicKey().PublicKey()
	sig := rec.Signature()
	s.state.SignedPreKey = &LegacySignedPreKey{ID: id, Private: append([]byte(nil), priv[:]...), Public: append([]byte(nil), pub[:]...), Signature: append([]byte(nil), sig[:]...)}
	return nil
}
func (s *legacyStore) ContainsSignedPreKey(_ context.Context, id uint32) (bool, error) {
	return (s.state.SignedPreKey != nil && s.state.SignedPreKey.ID == id) || (s.state.OldSignedPreKey != nil && s.state.OldSignedPreKey.ID == id), nil
}
func (s *legacyStore) RemoveSignedPreKey(_ context.Context, id uint32) error {
	if s.state.OldSignedPreKey != nil && s.state.OldSignedPreKey.ID == id {
		s.state.OldSignedPreKey = nil
	}
	return nil
}

func (s *legacyStore) GetIdentityKeyPair() *identity.KeyPair {
	kp, err := legacyKeyPair(s.state.IdentityPrivate, s.state.IdentityPublic)
	if err != nil {
		return nil
	}
	pubKey, err := ecc.DecodePoint(kp.PublicKey().Serialize(), 0)
	if err != nil {
		return nil
	}
	return identity.NewKeyPair(identity.NewKey(pubKey), kp.PrivateKey())
}
func (s *legacyStore) GetLocalRegistrationID() uint32 { return s.state.RegistrationID }
func (s *legacyStore) SaveIdentity(context.Context, *protocol.SignalAddress, *identity.Key) error {
	return nil
}
func (s *legacyStore) IsTrustedIdentity(context.Context, *protocol.SignalAddress, *identity.Key) (bool, error) {
	// Peer trust is enforced by the account trust store before any session is
	// built or used; libsignal's own TOFU map is intentionally bypassed.
	return true, nil
}

func legacyAddress(peer string, device uint32) *protocol.SignalAddress {
	return protocol.NewSignalAddress(peer, device)
}

// LegacyHasSession reports whether a serialized legacy session exists.
func (a *Account) LegacyHasSession(peer string, device uint32) bool {
	return a.Legacy != nil && len(a.Legacy.Sessions[legacySessionKey(legacyAddress(peer, device))]) > 0
}

// LegacyBuildActiveSession creates an OMEMO 0.3 initiator session from a
// verified remote bundle. Callers must enforce the peer trust state.
func (a *Account) LegacyBuildActiveSession(peer string, device uint32, bundle *LegacyBundle, now int64, random io.Reader) error {
	if a.Legacy == nil {
		return errors.New("legacy OMEMO state is not initialized")
	}
	if err := bundle.validate(); err != nil {
		return err
	}
	if len(bundle.PreKeys) == 0 {
		return ErrNoPreKey
	}
	if random == nil {
		random = rand.Reader
	}
	chosen, err := chooseLegacyPreKey(bundle.PreKeys, random)
	if err != nil {
		return err
	}
	identityPub, err := ecc.DecodePoint(bundle.IdentityKey, 0)
	if err != nil {
		return fmt.Errorf("%w: legacy identity key", ErrMalformed)
	}
	spkPub, err := ecc.DecodePoint(bundle.SignedPreKey, 0)
	if err != nil {
		return fmt.Errorf("%w: legacy signed prekey", ErrMalformed)
	}
	pkPub, err := ecc.DecodePoint(chosen.Public, 0)
	if err != nil {
		return fmt.Errorf("%w: legacy prekey", ErrMalformed)
	}
	var sig [64]byte
	copy(sig[:], bundle.SignedPreKeySignature)
	pkID := optional.NewOptionalUint32(chosen.ID)
	pkBundle := prekey.NewBundle(0, device, pkID, bundle.SignedPreKeyID, pkPub, spkPub, sig, identity.NewKey(identityPub))
	store := newLegacyStore(a.Legacy)
	builder := session.NewBuilder(store, store, store, store, legacyAddress(peer, device), legacySerializer)
	if err := builder.ProcessBundle(context.Background(), pkBundle); err != nil {
		return fmt.Errorf("legacy key exchange: %w", err)
	}
	return store.commit()
}

func chooseLegacyPreKey(keys []LegacyBundlePreKey, random io.Reader) (LegacyBundlePreKey, error) {
	if len(keys) == 0 {
		return LegacyBundlePreKey{}, ErrNoPreKey
	}
	var b [8]byte
	if _, err := io.ReadFull(random, b[:]); err != nil {
		return LegacyBundlePreKey{}, err
	}
	return keys[binary.BigEndian.Uint64(b[:])%uint64(len(keys))], nil
}

// LegacyEncryptKeyMaterial encrypts 32 bytes of outer payload key material
// (AES-128 key + GCM tag) or 16 bytes for an empty key transport message.
func (a *Account) LegacyEncryptKeyMaterial(peer string, device uint32, keyMaterial []byte, now int64) (wire []byte, preKey bool, err error) {
	if a.Legacy == nil {
		return nil, false, errors.New("legacy OMEMO state is not initialized")
	}
	if len(keyMaterial) != 32 && len(keyMaterial) != 16 {
		return nil, false, fmt.Errorf("%w: legacy key material", ErrMalformed)
	}
	if !a.LegacyHasSession(peer, device) {
		return nil, false, ErrNoSession
	}
	store := newLegacyStore(a.Legacy)
	builder := session.NewBuilder(store, store, store, store, legacyAddress(peer, device), legacySerializer)
	cipher := session.NewCipher(builder, legacyAddress(peer, device))
	msg, err := cipher.Encrypt(context.Background(), keyMaterial)
	if err != nil {
		return nil, false, fmt.Errorf("legacy encrypt: %w", err)
	}
	if err := store.commit(); err != nil {
		return nil, false, err
	}
	return msg.Serialize(), msg.Type() == protocol.PREKEY_TYPE, nil
}

// LegacyPreKeyIdentity returns the raw 32-byte Curve25519 identity key from a
// PreKeySignalMessage before decrypting it, so trust can be checked/pinned.
func LegacyPreKeyIdentity(raw []byte) ([]byte, error) {
	msg, err := protocol.NewPreKeySignalMessageFromBytes(raw, legacySerializer.PreKeySignalMessage, legacySerializer.SignalMessage)
	if err != nil {
		return nil, fmt.Errorf("%w: legacy prekey message", ErrMalformed)
	}
	if msg.IdentityKey() == nil {
		return nil, fmt.Errorf("%w: legacy identity", ErrMalformed)
	}
	serialized := msg.IdentityKey().Serialize()
	if !validLegacyPublicKey(serialized) {
		return nil, fmt.Errorf("%w: legacy identity", ErrMalformed)
	}
	return append([]byte(nil), serialized[1:]...), nil
}

// LegacyDecryptResult carries authenticated legacy key material and whether the
// message consumed a one-time prekey. Callers use ConsumedPreKey to republish a
// replenished bundle even when an existing device starts a replacement session.
type LegacyDecryptResult struct {
	KeyMaterial    []byte
	ConsumedPreKey bool
}

// LegacyDecryptKeyMaterial decrypts a key entry. The returned key material is
// 32 bytes (key+tag) or 16 bytes for a key transport element.
func (a *Account) LegacyDecryptKeyMaterial(peer string, device uint32, raw []byte, preKey bool, now int64) ([]byte, error) {
	result, err := a.LegacyDecryptKeyMaterialResult(peer, device, raw, preKey, now)
	return result.KeyMaterial, err
}

// LegacyDecryptKeyMaterialResult decrypts a key entry and reports whether it
// consumed a one-time prekey. State is committed only after successful
// authentication.
func (a *Account) LegacyDecryptKeyMaterialResult(peer string, device uint32, raw []byte, preKey bool, now int64) (LegacyDecryptResult, error) {
	var out LegacyDecryptResult
	if a.Legacy == nil {
		return out, errors.New("legacy OMEMO state is not initialized")
	}
	store := newLegacyStore(a.Legacy)
	builder := session.NewBuilder(store, store, store, store, legacyAddress(peer, device), legacySerializer)
	cipher := session.NewCipher(builder, legacyAddress(peer, device))
	var plaintext []byte
	var err error
	if preKey {
		msg, parseErr := protocol.NewPreKeySignalMessageFromBytes(raw, legacySerializer.PreKeySignalMessage, legacySerializer.SignalMessage)
		if parseErr != nil {
			return out, fmt.Errorf("%w: legacy prekey message", ErrMalformed)
		}
		if msg.IdentityKey() == nil || msg.BaseKey() == nil || msg.WhisperMessage() == nil ||
			msg.WhisperMessage().SenderRatchetKey() == nil ||
			!validLegacyPublicKey(msg.IdentityKey().Serialize()) || !validLegacyPublicKey(msg.BaseKey().Serialize()) ||
			!validLegacyPublicKey(msg.WhisperMessage().SenderRatchetKey().Serialize()) {
			return out, fmt.Errorf("%w: legacy prekey keys", ErrMalformed)
		}
		plaintext, err = cipher.DecryptMessage(context.Background(), msg)
	} else {
		msg, parseErr := protocol.NewSignalMessageFromBytes(raw, legacySerializer.SignalMessage)
		if parseErr != nil {
			return out, fmt.Errorf("%w: legacy message", ErrMalformed)
		}
		if msg.SenderRatchetKey() == nil || !validLegacyPublicKey(msg.SenderRatchetKey().Serialize()) {
			return out, fmt.Errorf("%w: legacy ratchet key", ErrMalformed)
		}
		if !a.LegacyHasSession(peer, device) {
			return out, ErrNoSession
		}
		plaintext, err = cipher.Decrypt(context.Background(), msg)
	}
	if err != nil {
		if errors.Is(err, context.Canceled) {
			return out, err
		}
		return out, classifyLegacyDecryptError(err)
	}
	if len(plaintext) != 32 && len(plaintext) != 16 {
		return out, fmt.Errorf("%w: legacy key material length", ErrMalformed)
	}
	out.ConsumedPreKey = len(store.removed) > 0
	if err := store.commit(); err != nil {
		return LegacyDecryptResult{}, err
	}
	out.KeyMaterial = plaintext
	return out, nil
}

// classifyLegacyDecryptError maps libsignal failures onto the protocol-neutral
// OMEMO errors consumed by engine policy and logging.
func classifyLegacyDecryptError(err error) error {
	switch {
	case errors.Is(err, signalerror.ErrOldCounter):
		return fmt.Errorf("%w: legacy ratchet duplicate", ErrDuplicate)
	case errors.Is(err, signalerror.ErrNoSessionForUser):
		return fmt.Errorf("%w: legacy ratchet session", ErrNoSession)
	case errors.Is(err, signalerror.ErrNoOneTimeKeyFound), errors.Is(err, signalerror.ErrNoSignedPreKey):
		return fmt.Errorf("%w: %w", ErrUnknownPreKey, err)
	case errors.Is(err, signalerror.ErrUntrustedIdentity):
		return fmt.Errorf("%w: %w", ErrUntrusted, err)
	default:
		return fmt.Errorf("%w: legacy ratchet decryption: %v", ErrMalformed, err)
	}
}

// LegacyDeleteSession forgets a peer device session.
func (a *Account) LegacyDeleteSession(peer string, device uint32) {
	if a.Legacy == nil {
		return
	}
	delete(a.Legacy.Sessions, legacySessionKey(legacyAddress(peer, device)))
}
