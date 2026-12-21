package omemo

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"testing"
	"time"

	"go.mau.fi/libsignal/signalerror"
)

type repeatReader struct {
	seed byte
	n    uint64
}

func (r *repeatReader) Read(p []byte) (int, error) {
	for i := range p {
		var b [8]byte
		binary.BigEndian.PutUint64(b[:], r.n)
		h := sha256.Sum256(append([]byte{r.seed}, b[:]...))
		p[i] = h[0]
		r.n++
	}
	return len(p), nil
}

func TestAccountRoundTrip(t *testing.T) {
	now := time.Unix(1_700_000_000, 0).UTC()
	alice, err := NewAccount(1001, now, &repeatReader{seed: 1})
	if err != nil {
		t.Fatal(err)
	}
	bob, err := NewAccount(2002, now, &repeatReader{seed: 2})
	if err != nil {
		t.Fatal(err)
	}
	if err := alice.SetPeerState(Protocol2, "bob@example.org", bob.DeviceID, TrustTrusted, now); err != nil {
		// No peer record exists yet; this should fail.
		t.Log("expected missing peer error:", err)
	}
	bobBundle, err := bob.Bundle()
	if err != nil {
		t.Fatal(err)
	}
	sess, err := alice.BuildActiveSession("bob@example.org", bob.DeviceID, bobBundle, "Bob", now, &repeatReader{seed: 3})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := alice.TrustAllowsOutbound(Protocol2, "bob@example.org", bob.DeviceID); err == nil {
		t.Fatal("new device was trusted without approval")
	}
	if err := alice.SetPeerState(Protocol2, "bob@example.org", bob.DeviceID, TrustTrusted, now); err != nil {
		t.Fatal(err)
	}
	if sess.Initiation != InitiationActive || sess.Confirmed {
		t.Fatalf("unexpected active session state: %+v", sess)
	}

	plaintext := bytes.Repeat([]byte("hello omemo "), 10)
	ciphertext, keyMaterial, err := EncryptContent(plaintext, &repeatReader{seed: 4})
	if err != nil {
		t.Fatal(err)
	}
	kexWire, isKex, err := alice.EncryptKeyMaterial("bob@example.org", bob.DeviceID, keyMaterial, now, &repeatReader{seed: 5})
	if err != nil || !isKex {
		t.Fatalf("encrypt for bob: kex=%v err=%v", isKex, err)
	}
	bobPlain, newSession, err := bob.DecryptKeyMaterial("alice@example.org", alice.DeviceID, kexWire, true, alice.Identity.PublicKey(), now, &repeatReader{seed: 6})
	if err != nil || !newSession {
		t.Fatalf("bob decrypt: new=%v err=%v", newSession, err)
	}
	if !bytes.Equal(bobPlain, keyMaterial) {
		t.Fatal("key material mismatch")
	}
	gotPlain, err := DecryptContent(ciphertext, bobPlain)
	if err != nil || !bytes.Equal(gotPlain, plaintext) {
		t.Fatalf("payload decrypt: %v, equal=%v", err, bytes.Equal(gotPlain, plaintext))
	}
	if len(bob.PreKeys) != DefaultPreKeys-1 {
		t.Fatalf("prekey was not consumed: %d", len(bob.PreKeys))
	}

	// Bob replies over the passive session; Alice confirms her active session.
	bobCipher, bobKey, err := EncryptContent([]byte("reply"), &repeatReader{seed: 7})
	if err != nil {
		t.Fatal(err)
	}
	replyWire, replyKex, err := bob.EncryptKeyMaterial("alice@example.org", alice.DeviceID, bobKey, now, &repeatReader{seed: 8})
	if err != nil || replyKex {
		t.Fatalf("bob reply encrypt: kex=%v err=%v", replyKex, err)
	}
	alicePlain, aliceNew, err := alice.DecryptKeyMaterial("bob@example.org", bob.DeviceID, replyWire, false, bob.Identity.PublicKey(), now, &repeatReader{seed: 9})
	if err != nil || aliceNew {
		t.Fatalf("alice decrypt reply: new=%v err=%v", aliceNew, err)
	}
	if !bytes.Equal(alicePlain, bobKey) {
		t.Fatal("reply key material mismatch")
	}
	gotReply, err := DecryptContent(bobCipher, alicePlain)
	if err != nil || string(gotReply) != "reply" {
		t.Fatalf("reply payload: %v %q", err, gotReply)
	}
	if s := alice.Sessions[sessionKey(Protocol2, "bob@example.org", bob.DeviceID)]; !s.Confirmed || s.Kex != nil {
		t.Fatalf("active session not confirmed: %+v", s)
	}

	// Subsequent Alice message is no longer wrapped in a key exchange.
	_, key2, err := EncryptContent([]byte("again"), &repeatReader{seed: 10})
	if err != nil {
		t.Fatal(err)
	}
	wire2, kex2, err := alice.EncryptKeyMaterial("bob@example.org", bob.DeviceID, key2, now, &repeatReader{seed: 11})
	if err != nil || kex2 {
		t.Fatalf("second encrypt: kex=%v err=%v", kex2, err)
	}
	if _, _, err := bob.DecryptKeyMaterial("alice@example.org", alice.DeviceID, wire2, false, alice.Identity.PublicKey(), now, &repeatReader{seed: 12}); err != nil {
		t.Fatal(err)
	}
	// Replaying the exact ciphertext must be detected as a duplicate and not
	// mutate the session.
	before, _ := bob.Marshal()
	if _, _, err := bob.DecryptKeyMaterial("alice@example.org", alice.DeviceID, wire2, false, alice.Identity.PublicKey(), now, &repeatReader{seed: 13}); err == nil {
		t.Fatal("replayed ratchet message accepted")
	}
	after, _ := bob.Marshal()
	if !bytes.Equal(before, after) {
		t.Fatal("failed replay changed ratchet state")
	}

	// XEP-0384 Double Ratchet: every DH turn must persist the advanced root
	// key, otherwise the next root-key step derives the wrong chain and
	// multi-turn conversations fail to decrypt.
	for round := byte(0); round < 2; round++ {
		_, bobKey3, err := EncryptContent([]byte{round}, &repeatReader{seed: 20 + round})
		if err != nil {
			t.Fatal(err)
		}
		bobWire3, bobKex3, err := bob.EncryptKeyMaterial("alice@example.org", alice.DeviceID, bobKey3, now, &repeatReader{seed: 30 + round})
		if err != nil {
			t.Fatalf("round %d bob encrypt: %v", round, err)
		}
		aliceKey3, _, err := alice.DecryptKeyMaterial("bob@example.org", bob.DeviceID, bobWire3, bobKex3, bob.Identity.PublicKey(), now, &repeatReader{seed: 40 + round})
		if err != nil || !bytes.Equal(aliceKey3, bobKey3) {
			t.Fatalf("round %d alice decrypt: err=%v equal=%v", round, err, bytes.Equal(aliceKey3, bobKey3))
		}

		_, aliceKey3, err = EncryptContent([]byte{round + 10}, &repeatReader{seed: 50 + round})
		if err != nil {
			t.Fatal(err)
		}
		aliceWire3, aliceKex3, err := alice.EncryptKeyMaterial("bob@example.org", bob.DeviceID, aliceKey3, now, &repeatReader{seed: 60 + round})
		if err != nil {
			t.Fatalf("round %d alice encrypt: %v", round, err)
		}
		bobKey3, _, err = bob.DecryptKeyMaterial("alice@example.org", alice.DeviceID, aliceWire3, aliceKex3, alice.Identity.PublicKey(), now, &repeatReader{seed: 70 + round})
		if err != nil || !bytes.Equal(bobKey3, aliceKey3) {
			t.Fatalf("round %d bob decrypt: err=%v equal=%v", round, err, bytes.Equal(bobKey3, aliceKey3))
		}
	}
}

func TestSkippedKeysAndTamper(t *testing.T) {
	now := time.Unix(1_700_000_000, 0).UTC()
	alice, _ := NewAccount(11, now, &repeatReader{seed: 21})
	bob, _ := NewAccount(22, now, &repeatReader{seed: 22})
	bundle, _ := bob.Bundle()
	if _, err := alice.BuildActiveSession("bob@example.org", bob.DeviceID, bundle, "", now, &repeatReader{seed: 23}); err != nil {
		t.Fatal(err)
	}
	var wires [][]byte
	var keys [][]byte
	for i := 0; i < 4; i++ {
		_, km, err := EncryptContent([]byte{byte(i)}, &repeatReader{seed: byte(30 + i)})
		if err != nil {
			t.Fatal(err)
		}
		w, kex, err := alice.EncryptKeyMaterial("bob@example.org", bob.DeviceID, km, now, &repeatReader{seed: byte(40 + i)})
		if err != nil {
			t.Fatal(err)
		}
		if !kex {
			t.Fatal("unconfirmed initiator session must repeat the key exchange")
		}
		wires = append(wires, w)
		keys = append(keys, km)
	}
	// Tamper with the first ciphertext: must reject and create no session.
	tampered := append([]byte(nil), wires[0]...)
	tampered[len(tampered)-1] ^= 0x40
	if _, _, err := bob.DecryptKeyMaterial("alice@example.org", alice.DeviceID, tampered, true, alice.Identity.PublicKey(), now, &repeatReader{seed: 50}); err == nil {
		t.Fatal("tampered key exchange accepted")
	}
	if len(bob.Sessions) != 0 || len(bob.PreKeys) != DefaultPreKeys {
		t.Fatal("failed decrypt committed state")
	}
	// Deliver 1, 3, 2, 0 (the first establishes the session).
	order := []int{0, 2, 1, 3}
	for n, idx := range order {
		wire := wires[idx]
		kex := true
		plain, _, err := bob.DecryptKeyMaterial("alice@example.org", alice.DeviceID, wire, kex, alice.Identity.PublicKey(), now, &repeatReader{seed: byte(60 + n)})
		if err != nil {
			t.Fatalf("message %d: %v", idx, err)
		}
		if !bytes.Equal(plain, keys[idx]) {
			t.Fatalf("message %d key mismatch", idx)
		}
	}
	// Replay of skipped message must be rejected.
	if _, _, err := bob.DecryptKeyMaterial("alice@example.org", alice.DeviceID, wires[2], false, alice.Identity.PublicKey(), now, &repeatReader{seed: 70}); err == nil {
		t.Fatal("replayed skipped message accepted")
	}
}

func TestLegacyBundleRejectsInvalidSignatureAndLowOrderIdentity(t *testing.T) {
	now := time.Unix(1_700_000_000, 0).UTC()
	alice, err := NewAccount(311, now, &repeatReader{seed: 81})
	if err != nil {
		t.Fatal(err)
	}
	bob, err := NewAccount(312, now, &repeatReader{seed: 82})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := bob.EnsureLegacy(now.Unix(), 30*24*time.Hour, &repeatReader{seed: 83}); err != nil {
		t.Fatal(err)
	}
	bundle, err := bob.LegacyBundle()
	if err != nil {
		t.Fatal(err)
	}
	badSig := *bundle
	badSig.SignedPreKeySignature = append([]byte(nil), bundle.SignedPreKeySignature...)
	badSig.SignedPreKeySignature[0] ^= 0xFF
	if err := alice.LegacyBuildActiveSession("bob@example.org", bob.DeviceID, &badSig, now.Unix(), &repeatReader{seed: 84}); err == nil {
		t.Fatal("legacy bundle with an invalid signed-prekey signature was accepted")
	}
	badKey := *bundle
	badKey.IdentityKey = make([]byte, 33)
	badKey.IdentityKey[0] = 0x05
	if err := alice.LegacyBuildActiveSession("bob@example.org", bob.DeviceID, &badKey, now.Unix(), &repeatReader{seed: 85}); err == nil {
		t.Fatal("legacy bundle with an all-zero identity key was accepted")
	}
}

func TestLegacyRoundTrip(t *testing.T) {
	now := time.Unix(1_700_000_000, 0).UTC()
	alice, err := NewAccount(301, now, &repeatReader{seed: 71})
	if err != nil {
		t.Fatal(err)
	}
	bob, err := NewAccount(302, now, &repeatReader{seed: 72})
	if err != nil {
		t.Fatal(err)
	}
	if changed, err := alice.EnsureLegacy(now.Unix(), 30*24*time.Hour, &repeatReader{seed: 73}); err != nil || !changed {
		t.Fatalf("alice legacy: changed=%v err=%v", changed, err)
	}
	if changed, err := bob.EnsureLegacy(now.Unix(), 30*24*time.Hour, &repeatReader{seed: 74}); err != nil || !changed {
		t.Fatalf("bob legacy: changed=%v err=%v", changed, err)
	}
	bundle, err := bob.LegacyBundle()
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := alice.RecordPeer(ProtocolLegacy, "bob@example.org", bob.DeviceID, bundle.IdentityKey[1:], "", now); err != nil {
		t.Fatal(err)
	}
	if err := alice.LegacyBuildActiveSession("bob@example.org", bob.DeviceID, bundle, now.Unix(), &repeatReader{seed: 75}); err != nil {
		t.Fatal(err)
	}
	if !alice.LegacyHasSession("bob@example.org", bob.DeviceID) {
		t.Fatal("active legacy session missing")
	}
	keyMaterial := bytes.Repeat([]byte{0x42}, 32)
	wire, prekey, err := alice.LegacyEncryptKeyMaterial("bob@example.org", bob.DeviceID, keyMaterial, now.Unix())
	if err != nil || !prekey {
		t.Fatalf("encrypt legacy: prekey=%v err=%v", prekey, err)
	}
	id, err := bob.LegacyDecryptKeyMaterial("alice@example.org", alice.DeviceID, wire, prekey, now.Unix())
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(id, keyMaterial) {
		t.Fatal("legacy key material mismatch")
	}
	// Bob replies using the newly established session.
	replyKey := bytes.Repeat([]byte{0x24}, 32)
	replyWire, replyPrekey, err := bob.LegacyEncryptKeyMaterial("alice@example.org", alice.DeviceID, replyKey, now.Unix())
	if err != nil || replyPrekey {
		t.Fatalf("reply legacy: prekey=%v err=%v", replyPrekey, err)
	}
	got, err := alice.LegacyDecryptKeyMaterial("bob@example.org", bob.DeviceID, replyWire, false, now.Unix())
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, replyKey) {
		t.Fatal("legacy reply mismatch")
	}
	// Tampering must fail without committing state.
	before, _ := bob.Marshal()
	tampered := append([]byte(nil), wire...)
	tampered[len(tampered)-1] ^= 1
	if _, err := bob.LegacyDecryptKeyMaterial("alice@example.org", alice.DeviceID, tampered, true, now.Unix()); err == nil {
		t.Fatal("tampered legacy message accepted")
	}
	after, _ := bob.Marshal()
	if !bytes.Equal(before, after) {
		t.Fatal("failed legacy decrypt changed state")
	}
}

func TestLegacyDecryptResultAndErrorClassification(t *testing.T) {
	now := time.Unix(1_700_000_000, 0).UTC()
	alice, err := NewAccount(311, now, &repeatReader{seed: 91})
	if err != nil {
		t.Fatal(err)
	}
	bob, err := NewAccount(312, now, &repeatReader{seed: 92})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := alice.EnsureLegacy(now.Unix(), 30*24*time.Hour, &repeatReader{seed: 93}); err != nil {
		t.Fatal(err)
	}
	if _, err := bob.EnsureLegacy(now.Unix(), 30*24*time.Hour, &repeatReader{seed: 94}); err != nil {
		t.Fatal(err)
	}
	bundle, err := bob.LegacyBundle()
	if err != nil {
		t.Fatal(err)
	}
	if err := alice.LegacyBuildActiveSession("bob@example.org", bob.DeviceID, bundle, now.Unix(), &repeatReader{seed: 95}); err != nil {
		t.Fatal(err)
	}
	keyMaterial := bytes.Repeat([]byte{0x55}, 32)
	wire, prekey, err := alice.LegacyEncryptKeyMaterial("bob@example.org", bob.DeviceID, keyMaterial, now.Unix())
	if err != nil || !prekey {
		t.Fatalf("encrypt legacy: prekey=%v err=%v", prekey, err)
	}
	before, _ := bob.Marshal()
	result, err := bob.LegacyDecryptKeyMaterialResult("alice@example.org", alice.DeviceID, wire, prekey, now.Unix())
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(result.KeyMaterial, keyMaterial) || !result.ConsumedPreKey {
		t.Fatalf("legacy result = %+v", result)
	}
	afterFirst, _ := bob.Marshal()
	if _, err := bob.LegacyDecryptKeyMaterialResult("alice@example.org", alice.DeviceID, wire, prekey, now.Unix()); !errors.Is(err, ErrDuplicate) {
		t.Fatalf("duplicate legacy decrypt error = %v, want ErrDuplicate", err)
	}
	afterDuplicate, _ := bob.Marshal()
	if !bytes.Equal(afterFirst, afterDuplicate) || bytes.Equal(before, afterDuplicate) {
		t.Fatal("legacy duplicate changed stored state")
	}
	// A duplicate normal ratchet message (as opposed to a prekey retransmit)
	// is classified identically and leaves the session untouched.
	replyKey := bytes.Repeat([]byte{0x66}, 32)
	replyWire, replyPreKey, err := bob.LegacyEncryptKeyMaterial("alice@example.org", alice.DeviceID, replyKey, now.Unix())
	if err != nil || replyPreKey {
		t.Fatalf("encrypt legacy reply: prekey=%v err=%v", replyPreKey, err)
	}
	reply, err := alice.LegacyDecryptKeyMaterialResult("bob@example.org", bob.DeviceID, replyWire, false, now.Unix())
	if err != nil || !bytes.Equal(reply.KeyMaterial, replyKey) || reply.ConsumedPreKey {
		t.Fatalf("legacy reply result = %+v err=%v", reply, err)
	}
	afterReply, _ := alice.Marshal()
	if _, err := alice.LegacyDecryptKeyMaterialResult("bob@example.org", bob.DeviceID, replyWire, false, now.Unix()); !errors.Is(err, ErrDuplicate) {
		t.Fatalf("duplicate legacy reply error = %v, want ErrDuplicate", err)
	}
	afterReplyDuplicate, _ := alice.Marshal()
	if !bytes.Equal(afterReply, afterReplyDuplicate) {
		t.Fatal("duplicate legacy reply changed stored state")
	}

	cases := []struct {
		name string
		in   error
		want error
	}{
		{"duplicate", signalerror.ErrOldCounter, ErrDuplicate},
		{"no session", signalerror.ErrNoSessionForUser, ErrNoSession},
		{"one-time prekey", signalerror.ErrNoOneTimeKeyFound, ErrUnknownPreKey},
		{"signed prekey", signalerror.ErrNoSignedPreKey, ErrUnknownPreKey},
		{"untrusted", signalerror.ErrUntrustedIdentity, ErrUntrusted},
		{"authentication", errors.New("bad mac"), ErrMalformed},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := classifyLegacyDecryptError(tc.in)
			if !errors.Is(got, tc.want) {
				t.Fatalf("classified error = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestX3DHAndBundleValidation(t *testing.T) {
	now := time.Unix(1_700_000_000, 0).UTC()
	alice, _ := NewAccount(501, now, &repeatReader{seed: 81})
	bob, _ := NewAccount(502, now, &repeatReader{seed: 82})
	bundle, _ := bob.Bundle()
	priv, _, err := generateX25519(&repeatReader{seed: 83})
	if err != nil {
		t.Fatal(err)
	}
	secretA, adA, _, _, pkID, spkID, err := X3DHActive(alice.Identity, priv, bundle, &repeatReader{seed: 84})
	if err != nil {
		t.Fatal(err)
	}
	// Find the chosen prekey in Bob's state and derive the passive side.
	var used *PreKey
	for _, pk := range bob.PreKeys {
		if pk.ID == pkID {
			used = pk
		}
	}
	if used == nil || spkID != bob.SignedPreKey.ID {
		t.Fatal("X3DH chose an unknown key id")
	}
	epub, _ := x25519Public(priv)
	secretB, adB, err := X3DHPassive(bob.Identity, bob.SignedPreKey, used, alice.Identity.PublicKey(), epub)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(secretA, secretB) || !bytes.Equal(adA, adB) || len(adA) != 64 {
		t.Fatal("X3DH shared secret or associated data mismatch")
	}
	if _, _, err := X3DHPassive(bob.Identity, bob.SignedPreKey, nil, alice.Identity.PublicKey(), epub); err == nil {
		t.Fatal("passive X3DH accepted a missing prekey")
	}
	if _, _, _, _, _, _, err := X3DHActive(alice.Identity, priv, bundle, &repeatReader{seed: 84}); err != nil {
		t.Fatal(err)
	}
	// Tampered bundle signature.
	bad := *bundle
	bad.SignedPreKeySignature = append([]byte(nil), bundle.SignedPreKeySignature...)
	bad.SignedPreKeySignature[0] ^= 1
	if _, _, _, _, _, _, err := X3DHActive(alice.Identity, priv, &bad, &repeatReader{seed: 84}); err == nil {
		t.Fatal("tampered bundle signature accepted")
	}
	empty := *bundle
	empty.PreKeys = nil
	if _, _, _, _, _, _, err := X3DHActive(alice.Identity, priv, &empty, &repeatReader{seed: 84}); err != ErrNoPreKey {
		t.Fatalf("bundles without prekeys must fail with ErrNoPreKey, got %v", err)
	}
}

func TestKeyMaterialTamperAndIdentityPin(t *testing.T) {
	now := time.Unix(1_700_000_000, 0).UTC()
	alice, _ := NewAccount(601, now, &repeatReader{seed: 91})
	bob, _ := NewAccount(602, now, &repeatReader{seed: 92})
	bundle, _ := bob.Bundle()
	if _, err := alice.BuildActiveSession("bob@example.org", bob.DeviceID, bundle, "", now, &repeatReader{seed: 93}); err != nil {
		t.Fatal(err)
	}
	// Identity change is rejected and does not overwrite the pinned record.
	other, _ := NewAccount(603, now, &repeatReader{seed: 94})
	otherBundle, _ := other.Bundle()
	otherBundle.IdentityKey = other.Identity.PublicKey()
	// Re-sign with the other identity is required for a valid bundle; easier:
	// attempt to record a different identity for the existing device.
	if _, _, err := alice.RecordPeer(Protocol2, "bob@example.org", bob.DeviceID, other.Identity.PublicKey(), "", now); err != ErrIdentityChanged {
		t.Fatalf("identity change err = %v", err)
	}
	_ = otherBundle
	_, km, err := EncryptContent([]byte("payload"), &repeatReader{seed: 95})
	if err != nil {
		t.Fatal(err)
	}
	wire, kex, err := alice.EncryptKeyMaterial("bob@example.org", bob.DeviceID, km, now, &repeatReader{seed: 96})
	if err != nil || !kex {
		t.Fatalf("encrypt: %v kex=%v", err, kex)
	}
	// Flip one bit in the authenticated envelope.
	bad := append([]byte(nil), wire...)
	bad[len(bad)-1] ^= 0x01
	if _, _, err := bob.DecryptKeyMaterial("alice@example.org", alice.DeviceID, bad, true, alice.Identity.PublicKey(), now, &repeatReader{seed: 97}); err == nil {
		t.Fatal("tampered key exchange accepted")
	}
	if len(bob.Sessions) != 0 || len(bob.PreKeys) != DefaultPreKeys {
		t.Fatal("tampered key exchange mutated state")
	}
	// A key exchange claiming a different identity than the pinned device is rejected.
	otherWire, otherKex, err := func() ([]byte, bool, error) {
		a2, _ := NewAccount(604, now, &repeatReader{seed: 98})
		if _, err := a2.BuildActiveSession("bob@example.org", bob.DeviceID, bundle, "", now, &repeatReader{seed: 99}); err != nil {
			t.Fatal(err)
		}
		return a2.EncryptKeyMaterial("bob@example.org", bob.DeviceID, km, now, &repeatReader{seed: 100})
	}()
	if err != nil || !otherKex {
		t.Fatal(err)
	}
	if _, _, err := bob.DecryptKeyMaterial("alice@example.org", alice.DeviceID, otherWire, true, nil, now, &repeatReader{seed: 101}); err != nil {
		// Alice has no pinned record yet; first use is allowed.
		t.Fatal(err)
	}
	// Now a different identity for the same device is rejected.
	badWire, badKex, _ := func() ([]byte, bool, error) {
		a3, _ := NewAccount(605, now, &repeatReader{seed: 102})
		if _, err := a3.BuildActiveSession("bob@example.org", bob.DeviceID, bundle, "", now, &repeatReader{seed: 103}); err != nil {
			t.Fatal(err)
		}
		return a3.EncryptKeyMaterial("bob@example.org", bob.DeviceID, km, now, &repeatReader{seed: 104})
	}()
	if _, _, err := bob.DecryptKeyMaterial("alice@example.org", alice.DeviceID, badWire, badKex, nil, now, &repeatReader{seed: 105}); err != ErrIdentityChanged {
		t.Fatalf("changed identity KEX err = %v, want ErrIdentityChanged", err)
	}
}

func TestSkippedKeyLimitAndPayloadTamper(t *testing.T) {
	now := time.Unix(1_700_000_000, 0).UTC()
	alice, _ := NewAccount(701, now, &repeatReader{seed: 111})
	bob, _ := NewAccount(702, now, &repeatReader{seed: 112})
	bundle, _ := bob.Bundle()
	if _, err := alice.BuildActiveSession("bob@example.org", bob.DeviceID, bundle, "", now, &repeatReader{seed: 113}); err != nil {
		t.Fatal(err)
	}
	_, km, _ := EncryptContent([]byte("x"), &repeatReader{seed: 114})
	wire, _, err := alice.EncryptKeyMaterial("bob@example.org", bob.DeviceID, km, now, &repeatReader{seed: 115})
	if err != nil {
		t.Fatal(err)
	}
	// First establish session.
	if _, _, err := bob.DecryptKeyMaterial("alice@example.org", alice.DeviceID, wire, true, alice.Identity.PublicKey(), now, &repeatReader{seed: 116}); err != nil {
		t.Fatal(err)
	}
	bobSession := bob.Sessions[sessionKey(Protocol2, "alice@example.org", alice.DeviceID)]
	// Craft a valid-looking authenticated message with an enormous counter; the
	// ratchet must refuse before attempting costly derivations or mutating state.
	m := OMEMOMessage{N: MaxSkippedKeys + 10, PN: 0, DHPub: append([]byte(nil), bobSession.Ratchet.DHr...), Ciphertext: []byte{1, 2, 3, 4}, HasCipher: true}
	auth := OMEMOAuthenticatedMessage{MAC: make([]byte, 16), Message: m.encode()}.encode()
	before, _ := bob.Marshal()
	if _, _, err := bob.DecryptKeyMaterial("alice@example.org", alice.DeviceID, auth, false, nil, now, &repeatReader{seed: 117}); err != ErrTooManySkipped {
		t.Fatalf("oversized skip err = %v, want ErrTooManySkipped", err)
	}
	after, _ := bob.Marshal()
	if !bytes.Equal(before, after) {
		t.Fatal("oversized skip mutated state")
	}
	// Payload authentication failure must not return plaintext.
	ciphertext, keyMaterial, _ := EncryptContent([]byte("secret"), &repeatReader{seed: 118})
	keyMaterial[20] ^= 1
	if _, err := DecryptContent(ciphertext, keyMaterial); err == nil {
		t.Fatal("tampered payload key material accepted")
	}
	if !IsEmptyKeyMaterial(EmptyKeyMaterial()) || IsEmptyKeyMaterial(make([]byte, 31)) {
		t.Fatal("empty key material detection is wrong")
	}
}

func TestAccountStateIntegrityAndLabels(t *testing.T) {
	now := time.Unix(1_700_000_000, 0).UTC()
	acct, _ := NewAccount(801, now, &repeatReader{seed: 121})
	data, err := acct.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	loaded, err := UnmarshalAccount(data)
	if err != nil {
		t.Fatal(err)
	}
	if err := loaded.Validate(); err != nil {
		t.Fatal(err)
	}
	// Corrupt signed prekey signature in stored JSON is rejected.
	loaded.SignedPreKey.Signature[0] ^= 1
	if err := loaded.Validate(); err == nil {
		t.Fatal("corrupted signed prekey signature accepted")
	}
	label := "mautrix-xmpp"
	sig, err := acct.Identity.Sign([]byte(label))
	if err != nil {
		t.Fatal(err)
	}
	if !VerifyLabel(acct.Identity.PublicKey(), label, sig) {
		t.Fatal("valid label signature rejected")
	}
	if VerifyLabel(acct.Identity.PublicKey(), label+"x", sig) || VerifyLabel(acct.Identity.PublicKey(), label, nil) {
		t.Fatal("invalid label signature accepted")
	}
	// Payload validation rejects truncated protobufs and duplicate fields.
	for _, raw := range [][]byte{
		{},
		{0x08, 0x80}, // truncated varint
		{0x08, 0x01, 0x08, 0x02, 0x10, 0, 0x1a, 32},                               // duplicate n and truncated dh_pub
		append([]byte{0x10, 0}, append([]byte{0x1a, 32}, make([]byte, 32)...)...), // missing n
	} {
		if _, err := decodeOMEMOMessage(raw); err == nil {
			t.Errorf("malformed protobuf accepted: %x", raw)
		}
	}
	if _, err := decodeAuthenticated([]byte{0x0a, 1, 0}); err == nil {
		t.Fatal("short authenticated MAC accepted")
	}
}

func FuzzDecodeWire(f *testing.F) {
	acct, _ := NewAccount(901, time.Unix(1, 0), &repeatReader{seed: 131})
	bundle, _ := acct.Bundle()
	if bundle != nil {
		f.Add(OMEMOMessage{N: 1, DHPub: make([]byte, 32), Ciphertext: []byte{1}, HasCipher: true}.encode())
		f.Add(OMEMOKeyExchange{PreKeyID: 1, SignedPreKeyID: 1, IdentityKey: make([]byte, 32), EphemeralKey: make([]byte, 32), Message: []byte{1}}.encode())
		f.Add(OMEMOAuthenticatedMessage{MAC: make([]byte, 16), Message: []byte{1}}.encode())
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		_, _ = decodeOMEMOMessage(data)
		_, _ = decodeAuthenticated(data)
		_, _ = decodeKeyExchange(data)
	})
}
