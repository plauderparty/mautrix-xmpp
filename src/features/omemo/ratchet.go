package omemo

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"fmt"
	"io"
)

const (
	rootChainInfo      = "OMEMO Root Chain"
	messageKeyInfo     = "OMEMO Message Key Material"
	payloadInfo        = "OMEMO Payload"
	payloadKeySize     = 32
	payloadTagSize     = 16
	ratchetMessageSize = 48
	ratchetEmptySize   = 32
	chainKeySize       = 32
	rootKeySize        = 32
	aeadIVSize         = 16
	aeadKeySize        = 32
	aeadAuthSize       = 32
	aeadMACSize        = 16
)

// SkippedKey is a retained message key for an out-of-order message.
type SkippedKey struct {
	DH  []byte `json:"dh"`
	N   uint32 `json:"n"`
	Key []byte `json:"key"`
}

// Ratchet is the serializable OMEMO Double Ratchet state for one peer device.
// All fields are encrypted at rest by the account store.
type Ratchet struct {
	RootKey []byte       `json:"root_key"`
	DHsPriv []byte       `json:"dhs_priv"`
	DHsPub  []byte       `json:"dhs_pub"`
	DHr     []byte       `json:"dhr,omitempty"`
	CKs     []byte       `json:"cks"`
	CKr     []byte       `json:"ckr,omitempty"`
	Ns      uint32       `json:"ns"`
	Nr      uint32       `json:"nr"`
	PNs     uint32       `json:"pns"`
	Skipped []SkippedKey `json:"skipped,omitempty"`
}

func (r *Ratchet) validate() error {
	if r == nil || len(r.RootKey) != rootKeySize || len(r.DHsPriv) != 32 || len(r.DHsPub) != 32 || len(r.CKs) != chainKeySize {
		return fmt.Errorf("%w: ratchet state", ErrMalformed)
	}
	if r.DHr != nil && len(r.DHr) != 32 || r.CKr != nil && len(r.CKr) != chainKeySize {
		return fmt.Errorf("%w: ratchet chains", ErrMalformed)
	}
	if len(r.Skipped) > MaxSkippedKeys {
		return fmt.Errorf("%w: too many skipped keys", ErrMalformed)
	}
	for _, sk := range r.Skipped {
		if len(sk.DH) != 32 || len(sk.Key) != 32 {
			return fmt.Errorf("%w: skipped key", ErrMalformed)
		}
	}
	return nil
}

func cloneRatchet(r *Ratchet) *Ratchet {
	if r == nil {
		return nil
	}
	out := *r
	out.RootKey = append([]byte(nil), r.RootKey...)
	out.DHsPriv = append([]byte(nil), r.DHsPriv...)
	out.DHsPub = append([]byte(nil), r.DHsPub...)
	out.DHr = append([]byte(nil), r.DHr...)
	out.CKs = append([]byte(nil), r.CKs...)
	out.CKr = append([]byte(nil), r.CKr...)
	out.Skipped = make([]SkippedKey, len(r.Skipped))
	for i, sk := range r.Skipped {
		out.Skipped[i] = SkippedKey{
			DH:  append([]byte(nil), sk.DH...),
			N:   sk.N,
			Key: append([]byte(nil), sk.Key...),
		}
	}
	return &out
}

func rootStep(rootKey, dhOutput []byte) (newRoot, chainKey []byte, err error) {
	out, err := hkdfSHA256(rootKey, dhOutput, rootChainInfo, rootKeySize+chainKeySize)
	if err != nil {
		return nil, nil, err
	}
	return out[:rootKeySize], out[rootKeySize:], nil
}

func chainStep(chainKey []byte) (nextChain, messageKey []byte) {
	return hmacSHA256(chainKey, []byte{0x02}), hmacSHA256(chainKey, []byte{0x01})
}

// newActiveRatchet initializes the initiator's ratchet. The recipient ratchet
// key is the responder's signed prekey public key.
func newActiveRatchet(sharedSecret, recipientRatchetPub []byte, random io.Reader) (*Ratchet, error) {
	if len(sharedSecret) != 32 || len(recipientRatchetPub) != 32 {
		return nil, fmt.Errorf("%w: ratchet init", ErrMalformed)
	}
	priv, pub, err := generateX25519(random)
	if err != nil {
		return nil, err
	}
	dh, err := x25519(priv, recipientRatchetPub)
	if err != nil {
		return nil, err
	}
	root, cks, err := rootStep(sharedSecret, dh)
	if err != nil {
		return nil, err
	}
	return &Ratchet{
		RootKey: root,
		DHsPriv: priv,
		DHsPub:  pub,
		DHr:     append([]byte(nil), recipientRatchetPub...),
		CKs:     cks,
	}, nil
}

// newPassiveRatchet initializes the responder's ratchet using its signed
// prekey private key and the initiator's ratchet public key.
func newPassiveRatchet(sharedSecret, ownSignedPreKeyPriv, initiatorRatchetPub []byte, random io.Reader) (*Ratchet, error) {
	if len(sharedSecret) != 32 || len(ownSignedPreKeyPriv) != 32 || len(initiatorRatchetPub) != 32 {
		return nil, fmt.Errorf("%w: passive ratchet init", ErrMalformed)
	}
	dh, err := x25519(ownSignedPreKeyPriv, initiatorRatchetPub)
	if err != nil {
		return nil, err
	}
	root, ckr, err := rootStep(sharedSecret, dh)
	if err != nil {
		return nil, err
	}
	priv, pub, err := generateX25519(random)
	if err != nil {
		return nil, err
	}
	dh, err = x25519(priv, initiatorRatchetPub)
	if err != nil {
		return nil, err
	}
	root, cks, err := rootStep(root, dh)
	if err != nil {
		return nil, err
	}
	return &Ratchet{
		RootKey: root,
		DHsPriv: priv,
		DHsPub:  pub,
		DHr:     append([]byte(nil), initiatorRatchetPub...),
		CKs:     cks,
		CKr:     ckr,
	}, nil
}

func (r *Ratchet) cloneForDecrypt() (*Ratchet, error) {
	if err := r.validate(); err != nil {
		return nil, err
	}
	return cloneRatchet(r), nil
}

func deriveMessageAEAD(messageKey []byte) (encKey, authKey, iv []byte, err error) {
	out, err := hkdfSHA256(make([]byte, 32), messageKey, messageKeyInfo, aeadKeySize+aeadAuthSize+aeadIVSize)
	if err != nil {
		return nil, nil, nil, err
	}
	return out[:aeadKeySize], out[aeadKeySize : aeadKeySize+aeadAuthSize], out[aeadKeySize+aeadAuthSize:], nil
}

func pkcs7Pad(data []byte, blockSize int) []byte {
	pad := blockSize - len(data)%blockSize
	out := make([]byte, len(data)+pad)
	copy(out, data)
	for i := len(data); i < len(out); i++ {
		out[i] = byte(pad)
	}
	return out
}

func pkcs7Unpad(data []byte, blockSize int) ([]byte, error) {
	if len(data) == 0 || len(data)%blockSize != 0 {
		return nil, fmt.Errorf("%w: invalid padding length", ErrMalformed)
	}
	pad := int(data[len(data)-1])
	if pad == 0 || pad > blockSize || pad > len(data) {
		return nil, fmt.Errorf("%w: invalid padding", ErrMalformed)
	}
	var diff byte
	for i := len(data) - pad; i < len(data); i++ {
		diff |= data[i] ^ byte(pad)
	}
	if diff != 0 {
		return nil, fmt.Errorf("%w: invalid padding", ErrMalformed)
	}
	return data[:len(data)-pad], nil
}

func aesCBCEncrypt(key, iv, plaintext []byte) ([]byte, error) {
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	if len(iv) != block.BlockSize() {
		return nil, fmt.Errorf("%w: IV length", ErrMalformed)
	}
	padded := pkcs7Pad(plaintext, block.BlockSize())
	out := make([]byte, len(padded))
	cipher.NewCBCEncrypter(block, iv).CryptBlocks(out, padded)
	return out, nil
}

func aesCBCDecrypt(key, iv, ciphertext []byte) ([]byte, error) {
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	if len(iv) != block.BlockSize() || len(ciphertext) == 0 || len(ciphertext)%block.BlockSize() != 0 {
		return nil, fmt.Errorf("%w: CBC input", ErrMalformed)
	}
	out := make([]byte, len(ciphertext))
	cipher.NewCBCDecrypter(block, iv).CryptBlocks(out, ciphertext)
	return pkcs7Unpad(out, block.BlockSize())
}

// encryptRatchetMessage encrypts plaintext with the next sending message key and
// returns the serialized authenticated message. The header (N, PN, DH) is built
// from the state before advancing the sending chain.
func (r *Ratchet) encryptMessage(plaintext, associatedData []byte) ([]byte, error) {
	if err := r.validate(); err != nil {
		return nil, err
	}
	next := cloneRatchet(r)
	messageKey := next.CKs
	nextChain, nextMessageKey := chainStep(messageKey)
	next.CKs = nextChain
	header := OMEMOMessage{N: next.Ns, PN: next.PNs, DHPub: append([]byte(nil), next.DHsPub...)}
	next.Ns++

	encKey, authKey, iv, err := deriveMessageAEAD(nextMessageKey)
	if err != nil {
		return nil, err
	}
	ciphertext, err := aesCBCEncrypt(encKey, iv, plaintext)
	if err != nil {
		return nil, err
	}
	message := OMEMOMessage{N: header.N, PN: header.PN, DHPub: header.DHPub, Ciphertext: ciphertext, HasCipher: true}
	messageBytes := message.encode()
	tagInput := make([]byte, 0, len(associatedData)+len(messageBytes))
	tagInput = append(tagInput, associatedData...)
	tagInput = append(tagInput, messageBytes...)
	mac := hmacSHA256(authKey, tagInput)[:aeadMACSize]
	auth := OMEMOAuthenticatedMessage{MAC: mac, Message: messageBytes}
	out := auth.encode()
	if len(out) > MaxWireMessageSize {
		return nil, fmt.Errorf("%w: ratchet message too large", ErrMalformed)
	}
	*r = *next
	return out, nil
}

func (r *Ratchet) findSkipped(dh []byte, n uint32) int {
	for i := range r.Skipped {
		if r.Skipped[i].N == n && constantTimeEqual(r.Skipped[i].DH, dh) {
			return i
		}
	}
	return -1
}

func (r *Ratchet) storeSkipped(dh, key []byte, n uint32) {
	r.Skipped = append(r.Skipped, SkippedKey{DH: append([]byte(nil), dh...), N: n, Key: append([]byte(nil), key...)})
	if len(r.Skipped) > MaxSkippedKeys {
		r.Skipped = r.Skipped[len(r.Skipped)-MaxSkippedKeys:]
	}
}

func (r *Ratchet) decryptWithMessageKey(authenticated []byte, message OMEMOMessage, messageKey, associatedData []byte) ([]byte, error) {
	encKey, authKey, iv, err := deriveMessageAEAD(messageKey)
	if err != nil {
		return nil, err
	}
	raw, err := decodeAuthenticated(authenticated)
	if err != nil {
		return nil, err
	}
	if len(raw.MAC) != aeadMACSize {
		return nil, ErrMalformed
	}
	tagInput := make([]byte, 0, len(associatedData)+len(raw.Message))
	tagInput = append(tagInput, associatedData...)
	tagInput = append(tagInput, raw.Message...)
	expected := hmacSHA256(authKey, tagInput)[:aeadMACSize]
	if !constantTimeEqual(raw.MAC, expected) {
		return nil, fmt.Errorf("%w: message authentication failed", ErrMalformed)
	}
	// The parsed message must match the exact authenticated bytes. Parse the
	// authenticated inner bytes again instead of trusting an outer parse.
	message, err = decodeOMEMOMessage(raw.Message)
	if err != nil {
		return nil, err
	}
	if err := requireCiphertext(message); err != nil {
		return nil, err
	}
	if len(message.Ciphertext) > MaxWireMessageSize {
		return nil, ErrMalformed
	}
	return aesCBCDecrypt(encKey, iv, message.Ciphertext)
}

// decryptMessage authenticates and decrypts one Double Ratchet message. The
// receiver state is only updated when authentication and decryption succeed.
func (r *Ratchet) decryptMessage(authenticated, associatedData []byte) ([]byte, error) {
	next, err := r.cloneForDecrypt()
	if err != nil {
		return nil, err
	}
	outer, err := decodeAuthenticated(authenticated)
	if err != nil {
		return nil, err
	}
	message, err := decodeOMEMOMessage(outer.Message)
	if err != nil {
		return nil, err
	}
	if err := requireCiphertext(message); err != nil {
		return nil, err
	}

	if idx := next.findSkipped(message.DHPub, message.N); idx >= 0 {
		key := append([]byte(nil), next.Skipped[idx].Key...)
		plaintext, err := next.decryptWithMessageKey(authenticated, message, key, associatedData)
		if err != nil {
			return nil, err
		}
		next.Skipped = append(next.Skipped[:idx], next.Skipped[idx+1:]...)
		*r = *next
		return plaintext, nil
	}

	if len(next.DHr) == 0 {
		return nil, fmt.Errorf("%w: no receiving ratchet key", ErrMalformed)
	}
	if !constantTimeEqual(message.DHPub, next.DHr) {
		if len(next.CKr) == 0 {
			// Active initiator has a sending chain only, but knows the
			// responder's initial signed prekey as DHr. Its first incoming
			// header is a new ratchet key.
			if len(next.DHr) != 32 {
				return nil, fmt.Errorf("%w: missing ratchet key", ErrMalformed)
			}
		} else {
			// Preserve keys skipped on the old receiving chain up to the
			// sender's reported previous chain length, within bounds.
			var gap uint64
			if message.PN > next.Nr {
				gap = uint64(message.PN - next.Nr)
			}
			if gap <= MaxSkippedKeys {
				for i := uint64(0); i < gap; i++ {
					ck, mk := chainStep(next.CKr)
					next.storeSkipped(next.DHr, mk, next.Nr)
					next.CKr = ck
					next.Nr++
				}
			}
		}
		// DH ratchet step: derive the new receiving chain, then a fresh
		// sending key pair and chain.
		dh, err := x25519(next.DHsPriv, message.DHPub)
		if err != nil {
			return nil, err
		}
		root, ckr, err := rootStep(next.RootKey, dh)
		if err != nil {
			return nil, err
		}
		priv, pub, err := generateX25519(nil)
		if err != nil {
			return nil, err
		}
		dh, err = x25519(priv, message.DHPub)
		if err != nil {
			return nil, err
		}
		root, cks, err := rootStep(root, dh)
		if err != nil {
			return nil, err
		}
		next.DHr = append([]byte(nil), message.DHPub...)
		next.CKr = ckr
		next.Nr = 0
		next.DHsPriv = priv
		next.DHsPub = pub
		next.CKs = cks
		next.PNs = next.Ns
		next.Ns = 0
	}
	if message.N < next.Nr {
		return nil, ErrDuplicate
	}
	if len(next.CKr) != chainKeySize {
		// An active initiator has no receiving chain for its initial DHr
		// until a header with a new DH public key triggers the DH step.
		return nil, fmt.Errorf("%w: missing receiving chain", ErrMalformed)
	}
	gap := uint64(message.N - next.Nr)
	if gap > MaxSkippedKeys {
		return nil, ErrTooManySkipped
	}
	var messageKey []byte
	for i := uint64(0); i <= gap; i++ {
		ck, mk := chainStep(next.CKr)
		if i < gap {
			next.storeSkipped(next.DHr, mk, next.Nr)
		} else {
			messageKey = mk
		}
		next.CKr = ck
		next.Nr++
	}
	plaintext, err := next.decryptWithMessageKey(authenticated, message, messageKey, associatedData)
	if err != nil {
		return nil, err
	}
	*r = *next
	return plaintext, nil
}

// PayloadContent encrypts the SCE envelope (or legacy body) with a fresh
// 32-byte key. It returns the ciphertext and the key material (key || tag)
// that must be transported through the Double Ratchet.
func EncryptContent(plaintext []byte, random io.Reader) (ciphertext, keyMaterial []byte, err error) {
	if random == nil {
		random = rand.Reader
	}
	key := make([]byte, payloadKeySize)
	if _, err = io.ReadFull(random, key); err != nil {
		return nil, nil, err
	}
	out, err := hkdfSHA256(make([]byte, 32), key, payloadInfo, payloadKeySize+aeadAuthSize+aeadIVSize)
	if err != nil {
		return nil, nil, err
	}
	encKey, authKey, iv := out[:32], out[32:64], out[64:]
	ciphertext, err = aesCBCEncrypt(encKey, iv, plaintext)
	if err != nil {
		return nil, nil, err
	}
	tag := hmacSHA256(authKey, ciphertext)[:payloadTagSize]
	keyMaterial = make([]byte, 0, payloadKeySize+payloadTagSize)
	keyMaterial = append(keyMaterial, key...)
	keyMaterial = append(keyMaterial, tag...)
	return ciphertext, keyMaterial, nil
}

// DecryptContent authenticates and decrypts a payload encrypted by
// EncryptContent. keyMaterial must be 48 bytes (key || tag).
func DecryptContent(ciphertext, keyMaterial []byte) ([]byte, error) {
	if len(keyMaterial) != payloadKeySize+payloadTagSize {
		return nil, fmt.Errorf("%w: payload key material length", ErrMalformed)
	}
	key, tag := keyMaterial[:payloadKeySize], keyMaterial[payloadKeySize:]
	out, err := hkdfSHA256(make([]byte, 32), key, payloadInfo, payloadKeySize+aeadAuthSize+aeadIVSize)
	if err != nil {
		return nil, err
	}
	encKey, authKey, iv := out[:32], out[32:64], out[64:]
	expected := hmacSHA256(authKey, ciphertext)[:payloadTagSize]
	if !constantTimeEqual(tag, expected) {
		return nil, fmt.Errorf("%w: payload authentication failed", ErrMalformed)
	}
	return aesCBCDecrypt(encKey, iv, ciphertext)
}

// EmptyKeyMaterial is the ratchet plaintext of an empty OMEMO message: 32 zero
// bytes. The OMEMO element has no payload when this is sent.
func EmptyKeyMaterial() []byte { return make([]byte, ratchetEmptySize) }

// IsEmptyKeyMaterial reports whether decrypted ratchet plaintext represents an
// empty OMEMO message.
func IsEmptyKeyMaterial(plaintext []byte) bool {
	return len(plaintext) == ratchetEmptySize && allZero(plaintext)
}
