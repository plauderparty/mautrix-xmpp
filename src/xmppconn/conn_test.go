package xmppconn

import (
	"errors"
	"fmt"
	"testing"
)

func TestPermanentErrorWrapsCauseAndSurvivesWrapping(t *testing.T) {
	cause := errors.New("credentials rejected")
	err := Permanent("XMPP credentials rejected", cause)
	if err.Error() != "XMPP credentials rejected: credentials rejected" {
		t.Fatalf("Error() = %q", err.Error())
	}
	if !errors.Is(err, cause) {
		t.Fatal("PermanentError does not unwrap to its cause")
	}
	if !IsPermanent(err) || !IsPermanent(fmt.Errorf("login failed: %w", err)) {
		t.Fatal("permanent error was not recognized through wrapping")
	}
	if IsPermanent(cause) || IsPermanent(nil) {
		t.Fatal("non-permanent error was misclassified")
	}
	withoutCause, ok := Permanent("account disabled", nil).(*PermanentError)
	if !ok || withoutCause.Error() != "account disabled" || withoutCause.Unwrap() != nil {
		t.Fatalf("Permanent without cause = %#v", withoutCause)
	}
}
