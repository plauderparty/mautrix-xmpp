package omemo

import (
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"time"
)

const (
	TrustUnknown      = "unknown"
	TrustTrusted      = "trusted"
	TrustVerified     = "verified"
	TrustRejected     = "rejected"
	InitiationActive  = "active"
	InitiationPassive = "passive"
	StateVersion      = 1
)

// PeerDevice records the pinned identity and trust decision for one remote
// OMEMO device. Identity changes never overwrite this record automatically.
type PeerDevice struct {
	Protocol    string `json:"protocol"`
	JID         string `json:"jid"`
	DeviceID    uint32 `json:"device_id"`
	IdentityKey []byte `json:"identity_key"`
	Label       string `json:"label,omitempty"`
	State       string `json:"state"`
	FirstSeen   int64  `json:"first_seen"`
	UpdatedAt   int64  `json:"updated_at"`
	VerifiedAt  int64  `json:"verified_at,omitempty"`
}

// KeyExchangeHeader is the X3DH initiation data repeated with messages until
// the peer confirms the session.
type KeyExchangeHeader struct {
	PreKeyID       uint32 `json:"pre_key_id"`
	SignedPreKeyID uint32 `json:"signed_pre_key_id"`
	IdentityKey    []byte `json:"identity_key"`
	EphemeralKey   []byte `json:"ephemeral_key"`
}

func (h *KeyExchangeHeader) equal(other *KeyExchangeHeader) bool {
	if h == nil || other == nil {
		return false
	}
	return h.PreKeyID == other.PreKeyID && h.SignedPreKeyID == other.SignedPreKeyID &&
		constantTimeEqual(h.IdentityKey, other.IdentityKey) && constantTimeEqual(h.EphemeralKey, other.EphemeralKey)
}

func (h *KeyExchangeHeader) validate() error {
	if h == nil || !ValidDeviceID(h.PreKeyID) || !ValidDeviceID(h.SignedPreKeyID) ||
		len(h.IdentityKey) != 32 || len(h.EphemeralKey) != 32 {
		return fmt.Errorf("%w: key exchange header", ErrMalformed)
	}
	return nil
}

// Session is one OMEMO 2 device session. Initiation tracks whether this side
// initiated X3DH, in which case Kex is repeated until Confirmed becomes true.
type Session struct {
	Peer           string             `json:"peer"`
	DeviceID       uint32             `json:"device_id"`
	Protocol       string             `json:"protocol"`
	IdentityKey    []byte             `json:"identity_key"`
	AssociatedData []byte             `json:"associated_data"`
	Ratchet        *Ratchet           `json:"ratchet"`
	Initiation     string             `json:"initiation"`
	Confirmed      bool               `json:"confirmed"`
	Kex            *KeyExchangeHeader `json:"kex,omitempty"`
	CreatedAt      int64              `json:"created_at"`
	UpdatedAt      int64              `json:"updated_at"`
}

func sessionKey(protocol, peer string, device uint32) string {
	return protocol + "\x00" + peer + "\x00" + strconv.FormatUint(uint64(device), 10)
}

// Account is all persistent OMEMO state for one XMPP account. It is serialized
// as JSON and sealed by the store before touching the database.
type Account struct {
	Version         int                    `json:"version"`
	DeviceID        uint32                 `json:"device_id"`
	Identity        *Identity              `json:"identity"`
	SignedPreKey    *SignedPreKey          `json:"signed_pre_key"`
	OldSignedPreKey *SignedPreKey          `json:"old_signed_pre_key,omitempty"`
	PreKeys         []*PreKey              `json:"pre_keys"`
	NextPreKeyID    uint32                 `json:"next_pre_key_id"`
	Sessions        map[string]*Session    `json:"sessions,omitempty"`
	Peers           map[string]*PeerDevice `json:"peers,omitempty"`
	Legacy          *LegacyState           `json:"legacy,omitempty"`
}

// NewAccount initializes a fresh OMEMO 2 account with a random device id and
// a full set of prekeys. The caller must persist it before publishing.
func NewAccount(deviceID uint32, now time.Time, random io.Reader) (*Account, error) {
	if !ValidDeviceID(deviceID) {
		return nil, fmt.Errorf("%w: device id", ErrMalformed)
	}
	if random == nil {
		random = rand.Reader
	}
	identity, err := GenerateIdentity(random)
	if err != nil {
		return nil, err
	}
	acct := &Account{
		Version:      StateVersion,
		DeviceID:     deviceID,
		Identity:     identity,
		PreKeys:      make([]*PreKey, 0, DefaultPreKeys),
		Sessions:     make(map[string]*Session),
		Peers:        make(map[string]*PeerDevice),
		NextPreKeyID: 1,
	}
	spk, err := newSignedPreKey(1, identity, now.Unix(), random)
	if err != nil {
		return nil, err
	}
	acct.SignedPreKey = spk
	acct.NextPreKeyID = 2
	if err := acct.generatePreKeys(DefaultPreKeys, random); err != nil {
		return nil, err
	}
	return acct, nil
}

// Validate checks structural invariants and bounds on untrusted stored JSON.
func (a *Account) Validate() error {
	if a == nil || a.Version != StateVersion || !ValidDeviceID(a.DeviceID) {
		return fmt.Errorf("%w: account", ErrMalformed)
	}
	if err := a.Identity.validate(); err != nil {
		return err
	}
	if a.SignedPreKey == nil || !ValidDeviceID(a.SignedPreKey.ID) || len(a.SignedPreKey.Private) != 32 || len(a.SignedPreKey.Public) != 32 || len(a.SignedPreKey.Signature) != 64 || !x25519KeyPairMatches(a.SignedPreKey.Private, a.SignedPreKey.Public) {
		return fmt.Errorf("%w: signed prekey", ErrMalformed)
	}
	if !verifySignedPreKey(a.Identity, a.SignedPreKey) {
		return fmt.Errorf("%w: signed prekey signature", ErrMalformed)
	}
	if a.OldSignedPreKey != nil && (!ValidDeviceID(a.OldSignedPreKey.ID) || a.OldSignedPreKey.ID == a.SignedPreKey.ID || len(a.OldSignedPreKey.Private) != 32 || len(a.OldSignedPreKey.Public) != 32 || len(a.OldSignedPreKey.Signature) != 64 || !verifySignedPreKey(a.Identity, a.OldSignedPreKey) || !x25519KeyPairMatches(a.OldSignedPreKey.Private, a.OldSignedPreKey.Public)) {
		return fmt.Errorf("%w: old signed prekey", ErrMalformed)
	}
	if len(a.PreKeys) > MaxPreKeys || a.NextPreKeyID == 0 || a.NextPreKeyID > 0x7fffffff {
		return fmt.Errorf("%w: prekeys", ErrMalformed)
	}
	seenPre := make(map[uint32]struct{}, len(a.PreKeys))
	for _, pk := range a.PreKeys {
		if pk == nil || !ValidDeviceID(pk.ID) || len(pk.Private) != 32 || len(pk.Public) != 32 || !x25519KeyPairMatches(pk.Private, pk.Public) {
			return fmt.Errorf("%w: prekey", ErrMalformed)
		}
		if _, ok := seenPre[pk.ID]; ok {
			return fmt.Errorf("%w: duplicate prekey id", ErrMalformed)
		}
		seenPre[pk.ID] = struct{}{}
	}
	if err := a.Legacy.validate(); err != nil {
		return err
	}
	if len(a.Sessions) > MaxSessions || len(a.Peers) > MaxSessions*8 {
		return fmt.Errorf("%w: too many sessions or peer records", ErrMalformed)
	}
	for key, s := range a.Sessions {
		if s == nil || s.Protocol != Protocol2 || s.Peer == "" || !ValidDeviceID(s.DeviceID) || key != sessionKey(s.Protocol, s.Peer, s.DeviceID) {
			return fmt.Errorf("%w: session key", ErrMalformed)
		}
		if len(s.IdentityKey) != 32 || len(s.AssociatedData) != 64 {
			return fmt.Errorf("%w: session identity", ErrMalformed)
		}
		if err := s.Ratchet.validate(); err != nil {
			return err
		}
		if s.Kex != nil {
			if err := s.Kex.validate(); err != nil {
				return err
			}
		}
		if s.Initiation != InitiationActive && s.Initiation != InitiationPassive {
			return fmt.Errorf("%w: session initiation", ErrMalformed)
		}
	}
	for key, p := range a.Peers {
		if p == nil || (p.Protocol != Protocol2 && p.Protocol != ProtocolLegacy) || p.JID == "" || !ValidDeviceID(p.DeviceID) || len(p.IdentityKey) != 32 || key != sessionKey(p.Protocol, p.JID, p.DeviceID) {
			return fmt.Errorf("%w: peer record", ErrMalformed)
		}
		switch p.State {
		case TrustUnknown, TrustTrusted, TrustVerified, TrustRejected:
		default:
			return fmt.Errorf("%w: peer trust state", ErrMalformed)
		}
	}
	return nil
}

func verifySignedPreKey(identity *Identity, spk *SignedPreKey) bool {
	pub, err := identity.Public()
	if err != nil {
		return false
	}
	return ed25519.Verify(ed25519.PublicKey(pub), spk.Public, spk.Signature)
}

// Marshal serializes the account state as JSON. The result contains private
// keys and must be sealed before persistence.
func (a *Account) Marshal() ([]byte, error) {
	if err := a.Validate(); err != nil {
		return nil, err
	}
	return json.Marshal(a)
}

// UnmarshalAccount parses and validates stored JSON.
func UnmarshalAccount(data []byte) (*Account, error) {
	if len(data) > 64<<20 {
		return nil, fmt.Errorf("%w: account state too large", ErrMalformed)
	}
	var acct Account
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&acct); err != nil {
		return nil, fmt.Errorf("%w: account state: %v", ErrMalformed, err)
	}
	if acct.Sessions == nil {
		acct.Sessions = make(map[string]*Session)
	}
	if acct.Peers == nil {
		acct.Peers = make(map[string]*PeerDevice)
	}
	if err := acct.Validate(); err != nil {
		return nil, err
	}
	return &acct, nil
}

func x25519KeyPairMatches(private, public []byte) bool {
	derived, err := x25519Public(private)
	return err == nil && constantTimeEqual(derived, public)
}

func (a *Account) generatePreKeys(count int, random io.Reader) error {
	if random == nil {
		random = rand.Reader
	}
	if count <= 0 {
		return nil
	}
	if len(a.PreKeys)+count > MaxPreKeys {
		count = MaxPreKeys - len(a.PreKeys)
	}
	used := make(map[uint32]struct{}, len(a.PreKeys)+2)
	for _, pk := range a.PreKeys {
		used[pk.ID] = struct{}{}
	}
	used[a.SignedPreKey.ID] = struct{}{}
	if a.OldSignedPreKey != nil {
		used[a.OldSignedPreKey.ID] = struct{}{}
	}
	for i := 0; i < count; i++ {
		id, err := nextUnusedID(&a.NextPreKeyID, used)
		if err != nil {
			return err
		}
		pk, err := newPreKey(id, random)
		if err != nil {
			return err
		}
		a.PreKeys = append(a.PreKeys, pk)
		used[id] = struct{}{}
	}
	return nil
}

func nextUnusedID(next *uint32, used map[uint32]struct{}) (uint32, error) {
	for attempts := 0; attempts < 0x7fffffff; attempts++ {
		id := *next
		if id == 0 || id > 0x7fffffff {
			id = 1
		}
		*next = id + 1
		if *next > 0x7fffffff {
			*next = 1
		}
		if _, exists := used[id]; !exists {
			return id, nil
		}
	}
	return 0, errors.New("no available OMEMO prekey id")
}

// Refill ensures the published bundle has a healthy prekey pool.
func (a *Account) Refill(random io.Reader) error {
	if len(a.PreKeys) < MinPreKeys {
		return a.generatePreKeys(DefaultPreKeys-len(a.PreKeys), random)
	}
	return nil
}

// RotateSignedPreKey rotates the signed prekey, retaining the previous one as
// the accepted old key for the grace period.
func (a *Account) RotateSignedPreKey(now time.Time, random io.Reader) error {
	if random == nil {
		random = rand.Reader
	}
	used := make(map[uint32]struct{}, len(a.PreKeys)+4)
	for _, pk := range a.PreKeys {
		used[pk.ID] = struct{}{}
	}
	used[a.SignedPreKey.ID] = struct{}{}
	if a.OldSignedPreKey != nil {
		used[a.OldSignedPreKey.ID] = struct{}{}
	}
	id, err := nextUnusedID(&a.NextPreKeyID, used)
	if err != nil {
		return err
	}
	next, err := newSignedPreKey(id, a.Identity, now.Unix(), random)
	if err != nil {
		return err
	}
	a.OldSignedPreKey = a.SignedPreKey
	a.SignedPreKey = next
	return nil
}

// MaybeRotateSignedPreKey rotates an expired signed prekey. Old signed
// prekeys are retained for one rotation period.
func (a *Account) MaybeRotateSignedPreKey(now time.Time, period time.Duration, random io.Reader) error {
	if period <= 0 {
		period = 30 * 24 * time.Hour
	}
	if a.SignedPreKey.CreatedAt == 0 || now.Sub(time.Unix(a.SignedPreKey.CreatedAt, 0)) < period {
		return nil
	}
	return a.RotateSignedPreKey(now, random)
}

// Bundle builds the public bundle to publish.
func (a *Account) Bundle() (*Bundle, error) {
	if err := a.Validate(); err != nil {
		return nil, err
	}
	b := &Bundle{
		IdentityKey:           a.Identity.PublicKey(),
		SignedPreKeyID:        a.SignedPreKey.ID,
		SignedPreKey:          append([]byte(nil), a.SignedPreKey.Public...),
		SignedPreKeySignature: append([]byte(nil), a.SignedPreKey.Signature...),
		PreKeys:               make([]PreKeyPublic, 0, len(a.PreKeys)),
	}
	for _, pk := range a.PreKeys {
		b.PreKeys = append(b.PreKeys, PreKeyPublic{ID: pk.ID, Public: append([]byte(nil), pk.Public...)})
	}
	return b, nil
}

// Peer returns a pinned peer device record.
func (a *Account) Peer(protocol, jid string, device uint32) *PeerDevice {
	if a.Peers == nil {
		return nil
	}
	return a.Peers[sessionKey(protocol, jid, device)]
}

// RecordPeer pins a peer identity on first sight. A different identity for an
// existing device is an error and never overwrites the record.
func (a *Account) RecordPeer(protocol, jid string, device uint32, identity []byte, label string, now time.Time) (*PeerDevice, bool, error) {
	if !ValidDeviceID(device) || len(identity) != 32 || jid == "" {
		return nil, false, fmt.Errorf("%w: peer identity", ErrMalformed)
	}
	if a.Peers == nil {
		a.Peers = make(map[string]*PeerDevice)
	}
	key := sessionKey(protocol, jid, device)
	if existing := a.Peers[key]; existing != nil {
		if !constantTimeEqual(existing.IdentityKey, identity) {
			return existing, false, ErrIdentityChanged
		}
		if label != "" && existing.Label == "" {
			existing.Label = label
			existing.UpdatedAt = now.Unix()
		}
		return existing, false, nil
	}
	peer := &PeerDevice{
		Protocol: protocol, JID: jid, DeviceID: device,
		IdentityKey: append([]byte(nil), identity...), Label: label,
		State: TrustUnknown, FirstSeen: now.Unix(), UpdatedAt: now.Unix(),
	}
	a.Peers[key] = peer
	return peer, true, nil
}

// SetPeerState updates the trust state for a pinned peer identity.
func (a *Account) SetPeerState(protocol, jid string, device uint32, state string, now time.Time) error {
	peer := a.Peer(protocol, jid, device)
	if peer == nil {
		return errors.New("OMEMO peer device not found")
	}
	switch state {
	case TrustUnknown, TrustTrusted, TrustVerified, TrustRejected:
	default:
		return errors.New("invalid OMEMO trust state")
	}
	peer.State = state
	peer.UpdatedAt = now.Unix()
	if state == TrustVerified {
		peer.VerifiedAt = now.Unix()
	}
	return nil
}

// TrustAllowsOutbound reports whether a pinned device may receive content.
func (a *Account) TrustAllowsOutbound(protocol, jid string, device uint32) (*PeerDevice, error) {
	peer := a.Peer(protocol, jid, device)
	if peer == nil {
		return nil, ErrUntrusted
	}
	switch peer.State {
	case TrustTrusted, TrustVerified:
		return peer, nil
	default:
		return peer, ErrUntrusted
	}
}

// RemovePeer forgets one pinned peer device session and trust record.
func (a *Account) RemovePeer(protocol, jid string, device uint32) {
	key := sessionKey(protocol, jid, device)
	delete(a.Sessions, key)
	delete(a.Peers, key)
}

// RemoveRejectedSessions drops sessions for rejected peer devices.
func (a *Account) RemoveRejectedSessions() {
	for key := range a.Sessions {
		if peer := a.Peers[key]; peer != nil && peer.State == TrustRejected {
			delete(a.Sessions, key)
		}
	}
}

// PurgePeer removes all pinned devices and sessions for a peer JID.
// BuildActiveSession creates an X3DH initiator session from a verified bundle.
// It replaces any existing session for that device only after the caller
// chooses to save the account state.
func (a *Account) BuildActiveSession(peer string, device uint32, bundle *Bundle, label string, now time.Time, random io.Reader) (*Session, error) {
	if peer == "" || !ValidDeviceID(device) {
		return nil, fmt.Errorf("%w: peer device", ErrMalformed)
	}
	if err := VerifyBundle(bundle); err != nil {
		return nil, err
	}
	if _, _, err := a.RecordPeer(Protocol2, peer, device, bundle.IdentityKey, label, now); err != nil {
		return nil, err
	}
	if random == nil {
		random = rand.Reader
	}
	ephemeralPriv, _, err := generateX25519(random)
	if err != nil {
		return nil, err
	}
	secret, ad, ephemeralPub, _, preKeyID, spkID, err := X3DHActive(a.Identity, ephemeralPriv, bundle, random)
	if err != nil {
		return nil, err
	}
	ratchet, err := newActiveRatchet(secret, bundle.SignedPreKey, random)
	if err != nil {
		return nil, err
	}
	ownPublic := a.Identity.PublicKey()
	if a.Sessions == nil {
		a.Sessions = make(map[string]*Session)
	}
	sess := &Session{
		Peer: peer, DeviceID: device, Protocol: Protocol2,
		IdentityKey:    append([]byte(nil), bundle.IdentityKey...),
		AssociatedData: ad,
		Ratchet:        ratchet, Initiation: InitiationActive,
		Kex: &KeyExchangeHeader{
			PreKeyID: preKeyID, SignedPreKeyID: spkID,
			IdentityKey: ownPublic, EphemeralKey: ephemeralPub,
		},
		CreatedAt: now.Unix(), UpdatedAt: now.Unix(),
	}
	if len(sess.AssociatedData) != 64 {
		return nil, fmt.Errorf("%w: associated data", ErrMalformed)
	}
	a.Sessions[sessionKey(Protocol2, peer, device)] = sess
	return sess, nil
}

// EncryptKeyMaterial encrypts key material (48 bytes for content, or 32 zero
// bytes for an empty message) for an existing session. The returned bytes are
// either OMEMOAuthenticatedMessage or, while an initiator session remains
// unconfirmed, OMEMOKeyExchange. The computed wrapped boolean says which.
func (a *Account) EncryptKeyMaterial(peer string, device uint32, plaintext []byte, now time.Time, random io.Reader) (wrapped []byte, isKex bool, err error) {
	if len(plaintext) != ratchetMessageSize && !IsEmptyKeyMaterial(plaintext) {
		return nil, false, fmt.Errorf("%w: key material length", ErrMalformed)
	}
	sess := a.Sessions[sessionKey(Protocol2, peer, device)]
	if sess == nil {
		return nil, false, ErrNoSession
	}
	auth, err := sess.Ratchet.encryptMessage(plaintext, sess.AssociatedData)
	if err != nil {
		return nil, false, err
	}
	sess.UpdatedAt = now.Unix()
	if sess.Initiation == InitiationActive && !sess.Confirmed && sess.Kex != nil {
		kex := OMEMOKeyExchange{
			PreKeyID:       sess.Kex.PreKeyID,
			SignedPreKeyID: sess.Kex.SignedPreKeyID,
			IdentityKey:    append([]byte(nil), sess.Kex.IdentityKey...),
			EphemeralKey:   append([]byte(nil), sess.Kex.EphemeralKey...),
			Message:        auth,
		}
		return kex.encode(), true, nil
	}
	return auth, false, nil
}

// incomingKeyMaterial carries the result of decrypting one peer key exchange.
type incomingKeyMaterial struct {
	plaintext  []byte
	newSession bool
	peer       string
	device     uint32
}

func cloneAccountForDecrypt(a *Account) *Account {
	next := *a
	next.Sessions = make(map[string]*Session, len(a.Sessions))
	for k, v := range a.Sessions {
		next.Sessions[k] = cloneSession(v)
	}
	next.Peers = make(map[string]*PeerDevice, len(a.Peers))
	for k, v := range a.Peers {
		cp := *v
		cp.IdentityKey = append([]byte(nil), v.IdentityKey...)
		next.Peers[k] = &cp
	}
	next.Legacy = cloneLegacyState(a.Legacy)
	next.PreKeys = make([]*PreKey, len(a.PreKeys))
	for i, p := range a.PreKeys {
		cp := *p
		cp.Private = append([]byte(nil), p.Private...)
		cp.Public = append([]byte(nil), p.Public...)
		next.PreKeys[i] = &cp
	}
	// Signed prekeys are immutable values.
	return &next
}

func cloneSession(s *Session) *Session {
	if s == nil {
		return nil
	}
	cp := *s
	cp.IdentityKey = append([]byte(nil), s.IdentityKey...)
	cp.AssociatedData = append([]byte(nil), s.AssociatedData...)
	cp.Ratchet = cloneRatchet(s.Ratchet)
	if s.Kex != nil {
		kex := *s.Kex
		kex.IdentityKey = append([]byte(nil), s.Kex.IdentityKey...)
		kex.EphemeralKey = append([]byte(nil), s.Kex.EphemeralKey...)
		cp.Kex = &kex
	}
	return &cp
}

// DecryptKeyMaterial processes one key entry from an inbound OMEMO 2 header.
// When kex is true, raw must be an OMEMOKeyExchange; otherwise it must be an
// OMEMOAuthenticatedMessage. senderIdentity, when non-nil, must match the
// session (and key exchange) identity key. State is only committed on success;
// the caller discards the receiver and does not persist it on failure.
func (a *Account) DecryptKeyMaterial(peer string, device uint32, raw []byte, kex bool, senderIdentity []byte, now time.Time, random io.Reader) (plaintext []byte, newSession bool, err error) {
	next := cloneAccountForDecrypt(a)
	result, err := next.decryptKeyMaterial(peer, device, raw, kex, senderIdentity, now, random)
	if err != nil {
		return nil, false, err
	}
	*a = *next
	return result.plaintext, result.newSession, nil
}

func (a *Account) decryptKeyMaterial(peer string, device uint32, raw []byte, kex bool, senderIdentity []byte, now time.Time, random io.Reader) (incomingKeyMaterial, error) {
	var out incomingKeyMaterial
	key := sessionKey(Protocol2, peer, device)
	if kex {
		parsed, err := decodeKeyExchange(raw)
		if err != nil {
			return out, err
		}
		if len(senderIdentity) > 0 && !constantTimeEqual(senderIdentity, parsed.IdentityKey) {
			return out, ErrIdentityChanged
		}
		peerRecord, _, err := a.RecordPeer(Protocol2, peer, device, parsed.IdentityKey, "", now)
		if err != nil {
			return out, err
		}
		if peerRecord.State == TrustRejected {
			return out, ErrUntrusted
		}
		header := &KeyExchangeHeader{
			PreKeyID: parsed.PreKeyID, SignedPreKeyID: parsed.SignedPreKeyID,
			IdentityKey: parsed.IdentityKey, EphemeralKey: parsed.EphemeralKey,
		}
		existing := a.Sessions[key]
		if existing != nil && existing.Initiation == InitiationPassive && existing.Kex != nil && existing.Kex.equal(header) {
			// A retransmission of the same key exchange: process the inner
			// message with the existing session instead of replacing it.
			plain, err := existing.Ratchet.decryptMessage(parsed.Message, existing.AssociatedData)
			if err != nil {
				return out, err
			}
			existing.UpdatedAt = now.Unix()
			existing.Confirmed = true
			out.plaintext = plain
			out.peer, out.device = peer, device
			return out, nil
		}
		spk, prekey, err := a.findKeyExchangeKeys(parsed.SignedPreKeyID, parsed.PreKeyID)
		if err != nil {
			return out, err
		}
		secret, ad, err := X3DHPassive(a.Identity, spk, prekey, parsed.IdentityKey, parsed.EphemeralKey)
		if err != nil {
			return out, err
		}
		inner, err := decodeAuthenticated(parsed.Message)
		if err != nil {
			return out, err
		}
		innerMessage, err := decodeOMEMOMessage(inner.Message)
		if err != nil {
			return out, err
		}
		if err := requireCiphertext(innerMessage); err != nil {
			return out, err
		}
		ratchet, err := newPassiveRatchet(secret, spk.Private, innerMessage.DHPub, random)
		if err != nil {
			return out, err
		}
		plain, err := ratchet.decryptMessage(parsed.Message, ad)
		if err != nil {
			return out, err
		}
		// Consume the one-time prekey only after successful authentication.
		a.removePreKey(parsed.PreKeyID)
		sess := &Session{
			Peer: peer, DeviceID: device, Protocol: Protocol2,
			IdentityKey:    append([]byte(nil), parsed.IdentityKey...),
			AssociatedData: ad, Ratchet: ratchet,
			Initiation: InitiationPassive, Confirmed: true,
			Kex: header, CreatedAt: now.Unix(), UpdatedAt: now.Unix(),
		}
		a.Sessions[key] = sess
		out.plaintext = plain
		out.newSession = true
		out.peer, out.device = peer, device
		return out, nil
	}

	sess := a.Sessions[key]
	if sess == nil {
		// Without a KEX and without a session the identity key cannot be
		// authenticated. The caller may initiate a fresh outgoing exchange.
		return out, ErrNoSession
	}
	if len(senderIdentity) > 0 && !constantTimeEqual(senderIdentity, sess.IdentityKey) {
		return out, ErrIdentityChanged
	}
	peerRecord := a.Peer(Protocol2, peer, device)
	if peerRecord != nil && peerRecord.State == TrustRejected {
		return out, ErrUntrusted
	}
	plain, err := sess.Ratchet.decryptMessage(raw, sess.AssociatedData)
	if err != nil {
		return out, err
	}
	sess.UpdatedAt = now.Unix()
	if sess.Initiation == InitiationActive {
		sess.Confirmed = true
		sess.Kex = nil
	}
	out.plaintext = plain
	out.peer, out.device = peer, device
	return out, nil
}

func (a *Account) findKeyExchangeKeys(spkID, preKeyID uint32) (*SignedPreKey, *PreKey, error) {
	var spk *SignedPreKey
	if a.SignedPreKey != nil && a.SignedPreKey.ID == spkID {
		spk = a.SignedPreKey
	} else if a.OldSignedPreKey != nil && a.OldSignedPreKey.ID == spkID {
		spk = a.OldSignedPreKey
	}
	if spk == nil {
		return nil, nil, ErrUnknownPreKey
	}
	for _, pk := range a.PreKeys {
		if pk.ID == preKeyID {
			return spk, pk, nil
		}
	}
	return nil, nil, ErrUnknownPreKey
}

func (a *Account) removePreKey(id uint32) {
	for i, pk := range a.PreKeys {
		if pk.ID == id {
			a.PreKeys = append(a.PreKeys[:i], a.PreKeys[i+1:]...)
			return
		}
	}
}
