package omemo

import "fmt"

// Minimal strict protobuf codecs for the three tiny XEP-0384 message types.
// Hand-rolled decoding is bounded and rejects malformed wire types; the
// encoded bytes used for authentication are always the exact bytes received
// (or the exact bytes produced once by the encoder).

const (
	wireVarint = 0
	wireBytes  = 2
)

func appendVarint(dst []byte, v uint64) []byte {
	for v >= 0x80 {
		dst = append(dst, byte(v)|0x80)
		v >>= 7
	}
	return append(dst, byte(v))
}

func appendTag(dst []byte, field int, wire int) []byte {
	return appendVarint(dst, uint64(field)<<3|uint64(wire))
}

func appendBytesField(dst []byte, field int, value []byte) []byte {
	dst = appendTag(dst, field, wireBytes)
	dst = appendVarint(dst, uint64(len(value)))
	return append(dst, value...)
}

func appendUintField(dst []byte, field int, value uint32) []byte {
	dst = appendTag(dst, field, wireVarint)
	return appendVarint(dst, uint64(value))
}

type protoReader struct {
	b []byte
	i int
}

func (r *protoReader) done() bool { return r.i >= len(r.b) }

func (r *protoReader) varint() (uint64, error) {
	var v uint64
	for shift := uint(0); shift < 64; shift += 7 {
		if r.i >= len(r.b) {
			return 0, ErrMalformed
		}
		c := r.b[r.i]
		r.i++
		if shift == 63 && c > 1 {
			return 0, ErrMalformed
		}
		v |= uint64(c&0x7f) << shift
		if c < 0x80 {
			return v, nil
		}
	}
	return 0, ErrMalformed
}

func (r *protoReader) tag() (field int, wire int, err error) {
	v, err := r.varint()
	if err != nil {
		return 0, 0, err
	}
	field = int(v >> 3)
	wire = int(v & 7)
	if field <= 0 || field > 64 {
		return 0, 0, ErrMalformed
	}
	return field, wire, nil
}

func (r *protoReader) bytes() ([]byte, error) {
	n, err := r.varint()
	if err != nil {
		return nil, err
	}
	if n > uint64(len(r.b)-r.i) || n > MaxWireMessageSize {
		return nil, ErrMalformed
	}
	out := r.b[r.i : r.i+int(n)]
	r.i += int(n)
	return out, nil
}

func (r *protoReader) uint32() (uint32, error) {
	v, err := r.varint()
	if err != nil {
		return 0, err
	}
	if v > 0xffffffff {
		return 0, ErrMalformed
	}
	return uint32(v), nil
}

func (r *protoReader) skip(wire int) error {
	switch wire {
	case wireVarint:
		_, err := r.varint()
		return err
	case wireBytes:
		_, err := r.bytes()
		return err
	case 1:
		if len(r.b)-r.i < 8 {
			return ErrMalformed
		}
		r.i += 8
		return nil
	case 5:
		if len(r.b)-r.i < 4 {
			return ErrMalformed
		}
		r.i += 4
		return nil
	default:
		return ErrMalformed
	}
}

// OMEMOMessage is the Double Ratchet message structure. Ciphertext is omitted
// when this structure is used as the ratchet header in associated data.
type OMEMOMessage struct {
	N          uint32
	PN         uint32
	DHPub      []byte
	Ciphertext []byte
	HasCipher  bool
}

func (m OMEMOMessage) encode() []byte {
	out := make([]byte, 0, 16+len(m.DHPub)+len(m.Ciphertext))
	out = appendUintField(out, 1, m.N)
	out = appendUintField(out, 2, m.PN)
	out = appendBytesField(out, 3, m.DHPub)
	if m.HasCipher {
		out = appendBytesField(out, 4, m.Ciphertext)
	}
	return out
}

func decodeOMEMOMessage(b []byte) (OMEMOMessage, error) {
	var m OMEMOMessage
	if len(b) == 0 || len(b) > MaxWireMessageSize {
		return m, ErrMalformed
	}
	r := protoReader{b: b}
	seen1, seen2, seen3 := false, false, false
	for !r.done() {
		field, wire, err := r.tag()
		if err != nil {
			return m, err
		}
		switch field {
		case 1:
			if wire != wireVarint || seen1 {
				return m, ErrMalformed
			}
			m.N, err = r.uint32()
			if err != nil {
				return m, err
			}
			seen1 = true
		case 2:
			if wire != wireVarint || seen2 {
				return m, ErrMalformed
			}
			m.PN, err = r.uint32()
			if err != nil {
				return m, err
			}
			seen2 = true
		case 3:
			if wire != wireBytes || seen3 {
				return m, ErrMalformed
			}
			m.DHPub, err = r.bytes()
			if err != nil {
				return m, err
			}
			m.DHPub = append([]byte(nil), m.DHPub...)
			seen3 = true
		case 4:
			if wire != wireBytes || m.HasCipher {
				return m, ErrMalformed
			}
			m.Ciphertext, err = r.bytes()
			if err != nil {
				return m, err
			}
			m.Ciphertext = append([]byte(nil), m.Ciphertext...)
			m.HasCipher = true
		default:
			if err := r.skip(wire); err != nil {
				return m, err
			}
		}
	}
	if !seen1 || !seen2 || !seen3 || len(m.DHPub) != 32 {
		return m, ErrMalformed
	}
	return m, nil
}

// OMEMOAuthenticatedMessage wraps an OMEMOMessage with a truncated 16-byte
// HMAC-SHA256 tag.
type OMEMOAuthenticatedMessage struct {
	MAC     []byte
	Message []byte
}

func (m OMEMOAuthenticatedMessage) encode() []byte {
	out := make([]byte, 0, 16+len(m.Message)+8)
	out = appendBytesField(out, 1, m.MAC)
	out = appendBytesField(out, 2, m.Message)
	return out
}

func decodeAuthenticated(b []byte) (OMEMOAuthenticatedMessage, error) {
	var m OMEMOAuthenticatedMessage
	if len(b) == 0 || len(b) > MaxWireMessageSize {
		return m, ErrMalformed
	}
	r := protoReader{b: b}
	seenMAC, seenMsg := false, false
	for !r.done() {
		field, wire, err := r.tag()
		if err != nil {
			return m, err
		}
		switch field {
		case 1:
			if wire != wireBytes || seenMAC {
				return m, ErrMalformed
			}
			m.MAC, err = r.bytes()
			if err != nil {
				return m, err
			}
			m.MAC = append([]byte(nil), m.MAC...)
			seenMAC = true
		case 2:
			if wire != wireBytes || seenMsg {
				return m, ErrMalformed
			}
			m.Message, err = r.bytes()
			if err != nil {
				return m, err
			}
			m.Message = append([]byte(nil), m.Message...)
			seenMsg = true
		default:
			if err := r.skip(wire); err != nil {
				return m, err
			}
		}
	}
	if !seenMAC || !seenMsg || len(m.MAC) != 16 || len(m.Message) == 0 {
		return m, ErrMalformed
	}
	return m, nil
}

// OMEMOKeyExchange carries X3DH initiation data plus the first authenticated
// key material message.
type OMEMOKeyExchange struct {
	PreKeyID       uint32
	SignedPreKeyID uint32
	IdentityKey    []byte // Ed25519
	EphemeralKey   []byte // X25519
	Message        []byte // encoded OMEMOAuthenticatedMessage
}

func (m OMEMOKeyExchange) encode() []byte {
	out := make([]byte, 0, 32+32+32+len(m.Message)+24)
	out = appendUintField(out, 1, m.PreKeyID)
	out = appendUintField(out, 2, m.SignedPreKeyID)
	out = appendBytesField(out, 3, m.IdentityKey)
	out = appendBytesField(out, 4, m.EphemeralKey)
	out = appendBytesField(out, 5, m.Message)
	return out
}

func decodeKeyExchange(b []byte) (OMEMOKeyExchange, error) {
	var m OMEMOKeyExchange
	if len(b) == 0 || len(b) > MaxWireMessageSize {
		return m, ErrMalformed
	}
	r := protoReader{b: b}
	seen := [5]bool{}
	for !r.done() {
		field, wire, err := r.tag()
		if err != nil {
			return m, err
		}
		switch field {
		case 1:
			if wire != wireVarint || seen[0] {
				return m, ErrMalformed
			}
			m.PreKeyID, err = r.uint32()
			if err != nil {
				return m, err
			}
			seen[0] = true
		case 2:
			if wire != wireVarint || seen[1] {
				return m, ErrMalformed
			}
			m.SignedPreKeyID, err = r.uint32()
			if err != nil {
				return m, err
			}
			seen[1] = true
		case 3:
			if wire != wireBytes || seen[2] {
				return m, ErrMalformed
			}
			m.IdentityKey, err = r.bytes()
			if err != nil {
				return m, err
			}
			m.IdentityKey = append([]byte(nil), m.IdentityKey...)
			seen[2] = true
		case 4:
			if wire != wireBytes || seen[3] {
				return m, ErrMalformed
			}
			m.EphemeralKey, err = r.bytes()
			if err != nil {
				return m, err
			}
			m.EphemeralKey = append([]byte(nil), m.EphemeralKey...)
			seen[3] = true
		case 5:
			if wire != wireBytes || seen[4] {
				return m, ErrMalformed
			}
			m.Message, err = r.bytes()
			if err != nil {
				return m, err
			}
			m.Message = append([]byte(nil), m.Message...)
			seen[4] = true
		default:
			if err := r.skip(wire); err != nil {
				return m, err
			}
		}
	}
	if !seen[0] || !seen[1] || !seen[2] || !seen[3] || !seen[4] {
		return m, ErrMalformed
	}
	if !ValidDeviceID(m.PreKeyID) || !ValidDeviceID(m.SignedPreKeyID) || len(m.IdentityKey) != 32 || len(m.EphemeralKey) != 32 || len(m.Message) == 0 {
		return m, ErrMalformed
	}
	return m, nil
}

func requireCiphertext(m OMEMOMessage) error {
	if !m.HasCipher || len(m.Ciphertext) == 0 {
		return fmt.Errorf("%w: missing ciphertext", ErrMalformed)
	}
	return nil
}
