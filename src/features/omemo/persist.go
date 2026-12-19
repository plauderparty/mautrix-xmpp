package omemo

import (
	"errors"
	"time"
)

const (
	DesiredEnabled  = "enabled"
	DesiredDisabled = "disabled"

	StatusPending  = "pending"
	StatusActive   = "active"
	StatusDisabled = "disabled"

	ReasonNone         = ""
	ReasonUserDisabled = "user_disabled"
	ReasonUnsupported  = "unsupported"
	ReasonSetupFailed  = "setup_failed"
	ReasonIntegrity    = "integrity_failed"

	NoticeNone    = ""
	NoticePending = "pending"
	NoticeSent    = "sent"

	// ChatAuto encrypts when the peer advertises OMEMO devices and remains
	// encrypted after the first encrypted use. An empty stored value is auto.
	ChatAuto = ""
	// ChatPlaintext is an explicit per-chat choice to send cleartext.
	ChatPlaintext = "plain"
	// ChatEncrypted is a required encryption policy and the sticky state
	// reached after automatic encryption first succeeds.
	ChatEncrypted = "encrypted"
)

// StoredAccount is the persistent state row for one XMPP account's OMEMO
// configuration. Sealed contains the AES-GCM sealed JSON account state and is
// never written or logged without sealing.
type StoredAccount struct {
	Account    string
	Desired    string
	Status     string
	Reason     string
	Detail     string
	Generation uint64
	Notice     string
	DeviceID   uint32
	Protocols  string
	Sealed     string
	Revision   uint64
	UpdatedAt  time.Time
}

var ErrStoreConflict = errors.New("OMEMO account state changed concurrently")

func (r *StoredAccount) Normalize() {
	if r.Desired == "" {
		r.Desired = DesiredEnabled
	}
	if r.Status == "" {
		r.Status = StatusPending
	}
	if r.Reason == "" && r.Status == StatusDisabled && r.Desired == DesiredDisabled {
		r.Reason = ReasonUserDisabled
	}
}
