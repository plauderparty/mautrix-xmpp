package xmppclient

import (
	"context"
	"crypto/tls"
	"strings"
	"testing"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
)

func TestDialerRejectsUnsafeOrMismatchedConfigBeforeNetwork(t *testing.T) {
	account := identity.MustParseJID("alice@example.org")
	d := &Dialer{Creds: Credentials{Account: account, Password: "secret"}}

	if _, err := d.Dial(context.Background(), identity.MustParseJID("bob@example.org")); err == nil {
		t.Fatal("mismatched account accepted")
	}
	d.Creds.Password = ""
	if _, err := d.Dial(context.Background(), account); err == nil {
		t.Fatal("empty password accepted")
	}
	d.Creds.Password = "secret"
	d.Creds.TLSConfig = &tls.Config{InsecureSkipVerify: true}
	if _, err := d.Dial(context.Background(), account); err == nil || !strings.Contains(err.Error(), "verification") {
		t.Fatalf("insecure TLS config error = %v", err)
	}
}
