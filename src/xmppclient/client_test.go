package xmppclient

import (
	"context"
	"crypto/tls"
	"errors"
	"strings"
	"testing"

	"mellium.im/sasl"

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

func TestPermanentAuthClassification(t *testing.T) {
	for _, err := range []error{errors.New("not-authorized"), sasl.ErrAuthn} {
		if !isPermanentAuthError(err) {
			t.Fatalf("%v was not classified as permanent", err)
		}
	}
	if isPermanentAuthError(errors.New("connection reset by peer")) {
		t.Fatal("transient network error was classified as permanent authentication failure")
	}
}

func TestOutboundAcknowledgementIsCumulativeAndMonotonic(t *testing.T) {
	c := &connection{smWaiters: make(map[uint64]chan struct{})}
	w1, w2, w3 := make(chan struct{}), make(chan struct{}), make(chan struct{})
	c.smWaiters[1], c.smWaiters[2], c.smWaiters[3] = w1, w2, w3
	c.applyOutboundAck(2)
	for seq, ch := range map[uint64]chan struct{}{1: w1, 2: w2} {
		select {
		case <-ch:
		default:
			t.Fatalf("sequence %d was not acknowledged", seq)
		}
	}
	select {
	case <-w3:
		t.Fatal("sequence 3 was acknowledged too early")
	default:
	}
	c.applyOutboundAck(1)
	if len(c.smWaiters) != 1 {
		t.Fatalf("a delayed acknowledgement removed the wrong waiters: %v", c.smWaiters)
	}
	c.applyOutboundAck(3)
	select {
	case <-w3:
	default:
		t.Fatal("sequence 3 was not acknowledged")
	}
}
