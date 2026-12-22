package engine

import (
	"context"
	"testing"
	"time"

	"github.com/rs/zerolog"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/messaging"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/reliability"
)

func TestRequeuedBlockedJobGetsFreshOutboundTimeout(t *testing.T) {
	parallelTest(t)
	ctx := context.Background()
	now := time.Unix(1000, 0).UTC()
	conn := newFakeConn()
	store := reliability.NewMemoryStore()
	e := New(Config{
		Account:         account,
		OutboundTimeout: 2 * time.Minute,
		ClaimInterval:   time.Millisecond,
		Reconnect:       reliability.BackoffConfig{Base: time.Millisecond, Max: 2 * time.Millisecond},
		Now:             func() time.Time { return now },
		RandomFloat:     func() float64 { return 0.5 },
		AllowHTTP:       true,
	}, &fakeDialer{}, store, newSink(), zerolog.Nop())

	jobID, err := e.Enqueue(ctx, &messaging.Event{
		Kind: messaging.EventMessage, Account: account, Chat: messaging.DirectChat(peer),
		Sender: account, OriginID: "blocked-expiry", Body: "after approval", Timestamp: now,
	})
	if err != nil {
		t.Fatal(err)
	}
	claimed, err := store.ClaimDue(ctx, account, now, 1)
	if err != nil || len(claimed) != 1 {
		t.Fatalf("claim = %#v, err=%v", claimed, err)
	}
	if err := store.Block(ctx, jobID, claimed[0].Attempts, "approval needed"); err != nil {
		t.Fatal(err)
	}
	// The user answers well after the initial outbound timeout.
	approval := now.Add(10 * time.Minute)
	if err := store.RequeueBlocked(ctx, jobID, approval); err != nil {
		t.Fatal(err)
	}
	now = approval
	requeued, err := store.ClaimDue(ctx, account, now, 1)
	if err != nil || len(requeued) != 1 || requeued[0].RequeuedAt != approval {
		t.Fatalf("requeued claim = %#v, err=%v", requeued, err)
	}
	e.sendClaimed(ctx, conn, requeued[0])
	job, err := store.Get(ctx, jobID)
	if err != nil || job.State != reliability.JobSent {
		t.Fatalf("job after approval send = %#v, err=%v", job, err)
	}
}

func TestRequeueBlockedExpiredJobIsDiscarded(t *testing.T) {
	parallelTest(t)
	ctx := context.Background()
	now := time.Unix(1000, 0).UTC()
	store := reliability.NewMemoryStore()
	e := New(Config{
		Account: account, OutboundTimeout: 2 * time.Minute, ClaimInterval: time.Millisecond,
		Reconnect: reliability.BackoffConfig{Base: time.Millisecond, Max: 2 * time.Millisecond},
		Now:       func() time.Time { return now }, RandomFloat: func() float64 { return 0.5 },
		AllowHTTP: true,
	}, &fakeDialer{}, store, newSink(), zerolog.Nop())
	jobID, err := e.Enqueue(ctx, &messaging.Event{
		Kind: messaging.EventMessage, Account: account, Chat: messaging.DirectChat(peer),
		Sender: account, OriginID: "expired-blocked", Body: "expired", Timestamp: now,
	})
	if err != nil {
		t.Fatal(err)
	}
	claimed, err := store.ClaimDue(ctx, account, now, 1)
	if err != nil || len(claimed) != 1 {
		t.Fatalf("claim = %#v, err=%v", claimed, err)
	}
	if err := store.Block(ctx, jobID, claimed[0].Attempts, "approval needed"); err != nil {
		t.Fatal(err)
	}
	now = now.Add(reliability.BlockedMessageRetention)
	requeued, err := e.RequeueBlocked(ctx, messaging.DirectChat(peer).PortalID())
	if err != nil || requeued != 0 {
		t.Fatalf("expired requeue = %d, err=%v", requeued, err)
	}
	job, err := store.Get(ctx, jobID)
	if err != nil || job.State != reliability.JobDead || len(job.Payload) != 0 {
		t.Fatalf("expired blocked job = %#v, err=%v", job, err)
	}
}
