package connector

import (
	"strings"
	"testing"
	"time"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/engine"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/omemo"
)

func TestOMEMOStatusFormatting(t *testing.T) {
	now := time.Unix(1_700_000_000, 0).UTC()
	active := formatOMEMOStatusLine(engine.OMEMOStatus{
		Account: "alice@example.org", Status: omemo.StatusActive, DeviceID: 42,
		Protocols: "omemo2,omemo0", Fingerprint: "ABCD EF01",
	})
	if !strings.Contains(active, "OMEMO active") || !strings.Contains(active, "device 42") ||
		!strings.Contains(active, "ABCD EF01") || !strings.Contains(active, "omemo2") {
		t.Fatalf("active status = %q", active)
	}
	pending := formatOMEMOStatusLine(engine.OMEMOStatus{Account: "alice@example.org", Status: omemo.StatusPending})
	if !strings.Contains(pending, "pending") || !strings.Contains(pending, "alice@example.org") {
		t.Fatalf("pending status = %q", pending)
	}
	autoDisabled := formatOMEMOStatusLine(engine.OMEMOStatus{
		Account: "alice@example.org", Status: omemo.StatusDisabled, Reason: omemo.ReasonUnsupported,
		Detail: "missing feature", UpdatedAt: now,
	})
	if !strings.Contains(autoDisabled, "disabled") || !strings.Contains(autoDisabled, "PEP") ||
		!strings.Contains(autoDisabled, "try again") {
		t.Fatalf("disabled status = %q", autoDisabled)
	}
	userDisabled := formatOMEMOStatusLine(engine.OMEMOStatus{
		Account: "alice@example.org", Status: omemo.StatusDisabled, Reason: omemo.ReasonUserDisabled, UpdatedAt: now,
	})
	if !strings.Contains(userDisabled, "owner") || strings.Contains(userDisabled, "try again") {
		t.Fatalf("user-disabled status = %q", userDisabled)
	}
}

func TestOMEMONoticeContentAndIdempotencyKey(t *testing.T) {
	rec := &omemo.StoredAccount{Reason: omemo.ReasonSetupFailed, Generation: 3}
	body := omemoNoticeBody("alice@example.org", rec, "!bridge")
	for _, want := range []string{"alice@example.org", "!bridge omemo status", "!bridge omemo enable alice@example.org", "will not be decrypted", "plaintext"} {
		if !strings.Contains(body, want) {
			t.Errorf("notice body missing %q: %s", want, body)
		}
	}
	if strings.Contains(body, "ciphertext") || strings.Contains(body, "sealed") {
		t.Fatalf("notice leaked technical secret details: %s", body)
	}
	a := omemoNoticeTransactionID("alice@example.org", 3)
	if a != omemoNoticeTransactionID("alice@example.org", 3) {
		t.Fatal("notice transaction ID is not deterministic")
	}
	if a == omemoNoticeTransactionID("alice@example.org", 4) || a == omemoNoticeTransactionID("bob@example.org", 3) {
		t.Fatal("notice transaction IDs collide across generations or accounts")
	}
	if a == "" || len(a) > 255 {
		t.Fatalf("invalid Matrix transaction ID length %d", len(a))
	}
	if !strings.Contains(omemoReasonText(omemo.ReasonIntegrity), "decrypted") {
		t.Fatalf("integrity reason text = %q", omemoReasonText(omemo.ReasonIntegrity))
	}
}

func TestOMEMODeviceArgsValidation(t *testing.T) {
	jid, id, ok := omemoDeviceArgs([]string{"peer@example.org", "123"})
	if !ok || jid != "peer@example.org" || id != 123 {
		t.Fatalf("valid args = %q %d %v", jid, id, ok)
	}
	for _, args := range [][]string{
		{"peer@example.org"},
		{"peer@example.org/phone", "1"},
		{"peer@example.org", "0"},
		{"peer@example.org", "2147483648"},
		{"peer@example.org", "-1"},
	} {
		if _, _, ok := omemoDeviceArgs(args); ok {
			t.Errorf("invalid device args accepted: %v", args)
		}
	}
}
