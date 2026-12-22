package engine

import (
	"errors"
	"fmt"
	"testing"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/omemo"
)

func TestClassifySendFailure(t *testing.T) {
	parallelTest(t)
	tests := []struct {
		name string
		err  error
		want SendFailureKind
	}{
		{"blocked", ErrRecipientBlocked, SendFailureBlocked},
		{"omemo trust", fmt.Errorf("%w: approve legacy OMEMO device(s) first: peer@example.org/2073030849", omemo.ErrUntrusted), SendFailureOMEMOTrust},
		{"omemo identity", fmt.Errorf("%w: peer@example.org device 1", omemo.ErrIdentityChanged), SendFailureOMEMOIdentity},
		{"omemo pending", ErrOMEMOSetupPending, SendFailureOMEMOUnavailable},
		{"omemo inactive", fmt.Errorf("%w (unsupported)", ErrOMEMONotActive), SendFailureOMEMOUnavailable},
		{"omemo no devices", ErrOMEMONoDevices, SendFailureOMEMONoDevices},
		{"omemo unsupported", fmt.Errorf("%w: encrypted group chats are not supported", ErrOMEMOUnsupportedContent), SendFailureOMEMOUnsupported},
		{"room", ErrRoomNotJoined, SendFailureRoomUnavailable},
		{"occupant", ErrRoomOccupantGone, SendFailureOccupantUnavailable},
		{"expired", ErrMessageExpired, SendFailureExpired},
		{"unknown", errors.New("network broke"), SendFailureUnknown},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := ClassifySendFailure(tc.err); got != tc.want {
				t.Fatalf("ClassifySendFailure(%v) = %q, want %q", tc.err, got, tc.want)
			}
		})
	}
}
