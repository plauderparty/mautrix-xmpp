package engine

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/messaging"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/omemo"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/reliability"
)

func TestOMEMOAutoRecoveryDecryptsDeferredFirstMessage(t *testing.T) {
	parallelTest(t)
	server := newOMEMOTestServer()
	connA := newOMEMOTestConn(server, account.String())
	connB := newOMEMOTestConn(server, peer.String())
	engA, storeA, sinkA, _ := newOMEMOTestEngine(t, account, connA)
	engB, _, _, _ := newOMEMOTestEngine(t, peer, connB)
	startEngine(t, engA)
	startEngine(t, engB)

	var stA OMEMOStatus
	waitFor(t, 3*time.Second, "both OMEMO accounts active", func() bool {
		a, _ := engA.OMEMOStatus(context.Background())
		b, _ := engB.OMEMOStatus(context.Background())
		stA = a
		return a.Status == omemo.StatusActive && b.Status == omemo.StatusActive
	})
	message := func(origin, body string) *messaging.Event {
		return &messaging.Event{
			Account: peer, Chat: messaging.DirectChat(account), Sender: peer,
			OriginID: origin, Kind: messaging.EventMessage, Body: body, Timestamp: time.Now().UTC(),
		}
	}
	// The first send pins the bridge device as untrusted; approve it so the
	// peer can encrypt subsequent messages to the bridge account.
	pinJob, err := engB.Enqueue(context.Background(), message("pin-1", "pin"))
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, 3*time.Second, "peer pins bridge OMEMO device", func() bool {
		job, err := engB.store.(*testOMEMOStore).Get(context.Background(), pinJob)
		return err == nil && job.State == reliability.JobBlocked && strings.Contains(job.LastError, "trust")
	})
	if err := engB.SetOMEMOTrustProtocol(context.Background(), account.String(), stA.DeviceID, omemo.Protocol2, omemo.TrustTrusted); err != nil {
		t.Fatal(err)
	}

	// Simulate the bridge account being auto-disabled while its identity keys
	// are still published. The next encrypted message triggers recovery.
	rec, err := storeA.LoadOMEMOAccount(context.Background(), account)
	if err != nil || rec == nil {
		t.Fatalf("load bridge OMEMO state: %+v, %v", rec, err)
	}
	rec.Status = omemo.StatusDisabled
	rec.Reason = omemo.ReasonUnsupported
	rec.Generation = 1
	rec.Notice = omemo.NoticeNone
	rec.Detail = ""
	if _, err := storeA.SaveOMEMOAccount(context.Background(), *rec, rec.Revision); err != nil {
		t.Fatal(err)
	}

	if _, err := engB.Enqueue(context.Background(), message("deferred-1", "first secret")); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 5*time.Second, "deferred first message decrypted and delivered", func() bool {
		return sinkA.count() == 1
	})
	sinkA.mu.Lock()
	first := sinkA.events[0]
	sinkA.mu.Unlock()
	if first.Body != "first secret" || len(first.Unsupported) != 0 {
		t.Fatalf("first delivered event = %+v", first)
	}
	waitFor(t, 3*time.Second, "chat-enabled notice after deferred message", func() bool {
		return len(sinkA.chatNoticeSnapshot()) == 1
	})
	items, err := storeA.ListDeferredInbound(context.Background(), account, 10)
	if err != nil || len(items) != 0 {
		t.Fatalf("deferred items after recovery = %+v, err=%v", items, err)
	}

	if _, err := engB.Enqueue(context.Background(), message("deferred-2", "second secret")); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 5*time.Second, "subsequent OMEMO message delivered", func() bool {
		return sinkA.count() == 2
	})
	sinkA.mu.Lock()
	second := sinkA.events[1]
	sinkA.mu.Unlock()
	if second.Body != "second secret" {
		t.Fatalf("second delivered event = %+v", second)
	}
	if got := len(sinkA.chatNoticeSnapshot()); got != 1 {
		t.Fatalf("chat-enabled notices = %d, want 1", got)
	}
}

func TestOMEMOPendingSetupDecryptsDeferredMessage(t *testing.T) {
	parallelTest(t)
	server := newOMEMOTestServer()
	connA := newOMEMOTestConn(server, account.String())
	connB := newOMEMOTestConn(server, peer.String())
	engA, storeA, sinkA, _ := newOMEMOTestEngine(t, account, connA)
	engB, _, _, _ := newOMEMOTestEngine(t, peer, connB)
	startEngine(t, engA)
	startEngine(t, engB)

	var stA OMEMOStatus
	waitFor(t, 3*time.Second, "both OMEMO accounts active", func() bool {
		a, _ := engA.OMEMOStatus(context.Background())
		b, _ := engB.OMEMOStatus(context.Background())
		stA = a
		return a.Status == omemo.StatusActive && b.Status == omemo.StatusActive
	})
	message := func(origin, body string) *messaging.Event {
		return &messaging.Event{
			Account: peer, Chat: messaging.DirectChat(account), Sender: peer,
			OriginID: origin, Kind: messaging.EventMessage, Body: body, Timestamp: time.Now().UTC(),
		}
	}
	pinJob, err := engB.Enqueue(context.Background(), message("pin-1", "pin"))
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, 3*time.Second, "peer pins bridge OMEMO device", func() bool {
		job, err := engB.store.(*testOMEMOStore).Get(context.Background(), pinJob)
		return err == nil && job.State == reliability.JobBlocked && strings.Contains(job.LastError, "trust")
	})
	if err := engB.SetOMEMOTrustProtocol(context.Background(), account.String(), stA.DeviceID, omemo.Protocol2, omemo.TrustTrusted); err != nil {
		t.Fatal(err)
	}
	rec, err := storeA.LoadOMEMOAccount(context.Background(), account)
	if err != nil || rec == nil {
		t.Fatalf("load bridge OMEMO state: %+v, %v", rec, err)
	}
	rec.Status = omemo.StatusPending
	rec.Reason = omemo.ReasonNone
	rec.Detail = ""
	if _, err := storeA.SaveOMEMOAccount(context.Background(), *rec, rec.Revision); err != nil {
		t.Fatal(err)
	}

	if _, err := engB.Enqueue(context.Background(), message("pending-1", "while pending")); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 3*time.Second, "message deferred while setup pending", func() bool {
		items, err := storeA.ListDeferredInbound(context.Background(), account, 10)
		return err == nil && len(items) == 1
	})
	time.Sleep(30 * time.Millisecond)
	if sinkA.count() != 0 {
		t.Fatalf("pending message delivered as placeholder before setup completed: %d", sinkA.count())
	}
	if err := engA.bootstrapOMEMO(context.Background(), true); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 3*time.Second, "deferred message delivered after setup", func() bool {
		return sinkA.count() == 1
	})
	sinkA.mu.Lock()
	got := sinkA.events[0]
	sinkA.mu.Unlock()
	if got.Body != "while pending" || len(got.Unsupported) != 0 {
		t.Fatalf("delivered event = %+v", got)
	}
}
