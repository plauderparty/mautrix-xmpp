package reliability

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
)

var testAccount = identity.MustParseJID("me@example.com")

func newJob(id string, at time.Time) Job {
	return Job{
		ID: id, Account: identity.MustParseJID("me@example.com"), Kind: "message",
		DedupKey: "origin-" + id, Portal: "portal-" + id, Payload: []byte(`{"body":"hi"}`),
		State: JobQueued, NextAttempt: at, CreatedAt: at, UpdatedAt: at,
	}
}

func TestOutboxClaimCompleteIsIdempotent(t *testing.T) {
	ctx := context.Background()
	s := NewMemoryStore()
	now := time.Unix(1000, 0)
	if err := s.Enqueue(ctx, newJob("a", now)); err != nil {
		t.Fatal(err)
	}
	if err := s.Enqueue(ctx, newJob("a", now)); err != nil {
		t.Fatal(err)
	}

	claimed, err := s.ClaimDue(ctx, testAccount, now, 10)
	if err != nil || len(claimed) != 1 || claimed[0].Attempts != 1 {
		t.Fatalf("claimed = %#v, err = %v", claimed, err)
	}
	if again, _ := s.ClaimDue(ctx, testAccount, now, 10); len(again) != 0 {
		t.Fatalf("active claim was stolen: %#v", again)
	}
	if err := s.Complete(ctx, "a", claimed[0].Attempts, "archive-1"); err != nil {
		t.Fatal(err)
	}
	if err := s.Complete(ctx, "a", claimed[0].Attempts, "archive-1"); err != nil {
		t.Fatalf("idempotent complete failed: %v", err)
	}
	job, _ := s.Get(ctx, "a")
	if job.State != JobSent || job.Receipt != "archive-1" || len(job.Payload) != 0 {
		t.Fatalf("unexpected final job: %#v", job)
	}
}

func TestExpiredClaimIsRecovered(t *testing.T) {
	ctx := context.Background()
	s := NewMemoryStore()
	now := time.Unix(1000, 0)
	_ = s.Enqueue(ctx, newJob("a", now))
	if _, err := s.ClaimDue(ctx, testAccount, now, 10); err != nil {
		t.Fatal(err)
	}
	claimed, err := s.ClaimDue(ctx, testAccount, now.Add(ClaimDuration+time.Second), 10)
	if err != nil || len(claimed) != 1 || claimed[0].Attempts != 2 {
		t.Fatalf("expired claim not recovered: %#v, %v", claimed, err)
	}
	if err := s.Retry(ctx, "a", claimed[0].Attempts, now.Add(10*time.Minute), "temporary"); err != nil {
		t.Fatal(err)
	}
	if got, _ := s.ClaimDue(ctx, testAccount, now.Add(time.Minute), 10); len(got) != 0 {
		t.Fatal("retry was claimed before its scheduled time")
	}
	got, _ := s.ClaimDue(ctx, testAccount, now.Add(11*time.Minute), 10)
	if len(got) != 1 || got[0].Attempts != 3 || got[0].LastError != "temporary" {
		t.Fatalf("unexpected retried job: %#v", got)
	}
}

func TestTerminalJobsCannotBeReopened(t *testing.T) {
	ctx := context.Background()
	s := NewMemoryStore()
	now := time.Unix(1000, 0)
	_ = s.Enqueue(ctx, newJob("a", now))
	claimed, _ := s.ClaimDue(ctx, testAccount, now, 1)
	attempt := claimed[0].Attempts
	if err := s.DeadLetter(ctx, "a", attempt, "forbidden"); err != nil {
		t.Fatal(err)
	}
	if job, _ := s.Get(ctx, "a"); len(job.Payload) != 0 {
		t.Fatalf("dead job retained payload: %#v", job)
	}
	if err := s.Retry(ctx, "a", attempt, now, "later"); !errors.Is(err, ErrJobFinished) {
		t.Fatalf("retry of dead job = %v, want ErrJobFinished", err)
	}
	if err := s.DeadLetter(ctx, "missing", 1, "x"); !errors.Is(err, ErrJobNotFound) {
		t.Fatalf("missing job = %v", err)
	}
}

func TestMarkUncertainIsAttemptScopedAndClearsPayload(t *testing.T) {
	ctx := context.Background()
	s := NewMemoryStore()
	now := time.Unix(1000, 0)
	if err := s.Enqueue(ctx, newJob("a", now)); err != nil {
		t.Fatal(err)
	}
	claimed, err := s.ClaimDue(ctx, testAccount, now, 1)
	if err != nil || len(claimed) != 1 {
		t.Fatalf("claim = %#v, %v", claimed, err)
	}
	attempt := claimed[0].Attempts
	if err := s.MarkUncertain(ctx, "a", attempt+1, "wrong attempt"); !errors.Is(err, ErrJobFinished) {
		t.Fatalf("wrong-attempt uncertain error = %v", err)
	}
	if err := s.MarkUncertain(ctx, "a", attempt, "unknown outcome"); err != nil {
		t.Fatal(err)
	}
	if err := s.MarkUncertain(ctx, "a", attempt, "unknown outcome"); err != nil {
		t.Fatalf("idempotent uncertain update: %v", err)
	}
	job, _ := s.Get(ctx, "a")
	if job.State != JobUncertain || job.LastError != "unknown outcome" || len(job.Payload) != 0 || !job.LeaseUntil.IsZero() {
		t.Fatalf("uncertain job = %#v", job)
	}
	if err := s.Complete(ctx, "a", attempt, "late"); !errors.Is(err, ErrJobFinished) {
		t.Fatalf("completed uncertain job: %v", err)
	}
}

func TestClaimOrdersByTimeThenCreation(t *testing.T) {
	ctx := context.Background()
	s := NewMemoryStore()
	base := time.Unix(100, 0)
	for _, j := range []Job{
		newJob("z", base),
		newJob("a", base),
		newJob("early", base.Add(-time.Second)),
	} {
		if err := s.Enqueue(ctx, j); err != nil {
			t.Fatal(err)
		}
	}
	claimed, _ := s.ClaimDue(ctx, testAccount, base, 2)
	if len(claimed) != 2 || claimed[0].ID != "early" || claimed[1].ID != "a" {
		t.Fatalf("unexpected order: %#v", claimed)
	}
}

func TestEnqueueWithEchoIsAtomic(t *testing.T) {
	ctx := context.Background()
	s := NewMemoryStore()
	now := time.Unix(100, 0)
	job := newJob("with-echo", now)
	job.Portal = "portal-with-echo"
	if err := s.EnqueueWithEcho(ctx, job, testAccount, "portal-with-echo", "origin-with-echo"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Get(ctx, job.ID); err != nil {
		t.Fatalf("job missing after atomic enqueue: %v", err)
	}
	ok, err := s.IsBridgeOrigin(ctx, testAccount, "portal-with-echo", "origin-with-echo")
	if err != nil || !ok {
		t.Fatalf("echo marker missing after atomic enqueue: %v, %v", ok, err)
	}
	bad := newJob("bad-echo", now)
	if err := s.EnqueueWithEcho(ctx, bad, testAccount, "", "origin"); err == nil {
		t.Fatal("invalid echo marker was accepted")
	}
	if _, err := s.Get(ctx, bad.ID); !errors.Is(err, ErrJobNotFound) {
		t.Fatalf("rejected atomic enqueue persisted a job: %v", err)
	}
}

func TestDeduperTwoPhaseClaim(t *testing.T) {
	ctx := context.Background()
	s := NewMemoryStore()
	now := time.Now()
	keys := []string{"origin:1", "stanza:1", "origin:1"}
	first, err := s.Claim(ctx, keys, now)
	if err != nil || !first {
		t.Fatalf("first Claim = %v, %v", first, err)
	}
	// A pending claim can be retried after a failed handoff to Matrix.
	if again, _ := s.Claim(ctx, keys, now); !again {
		t.Fatal("pending claim must be retryable")
	}
	if err := s.Commit(ctx, keys); err != nil {
		t.Fatal(err)
	}
	if duplicate, _ := s.Claim(ctx, []string{"archive:1", "origin:1"}, now); duplicate {
		t.Fatal("committed duplicate was not rejected")
	}
	// The archive key from the rejected duplicate is not committed.
	if first, _ := s.Claim(ctx, []string{"archive:1"}, now); !first {
		t.Fatal("rejected duplicate unexpectedly committed its new key")
	}
	if first, _ := s.Claim(ctx, nil, now); !first {
		t.Fatal("event without identifiers should not be treated as a duplicate")
	}
}

func TestReleaseKeepsCommittedClaims(t *testing.T) {
	ctx := context.Background()
	s := NewMemoryStore()
	now := time.Now()
	_, _ = s.Claim(ctx, []string{"a", "b"}, now)
	_ = s.Commit(ctx, []string{"a"})
	_ = s.Release(ctx, []string{"a", "b"})
	if first, _ := s.Claim(ctx, []string{"a"}, now); first {
		t.Fatal("release removed a committed key")
	}
	if first, _ := s.Claim(ctx, []string{"b"}, now); !first {
		t.Fatal("release did not remove a pending key")
	}
}

func TestBackoffIsCappedAndJittered(t *testing.T) {
	cfg := BackoffConfig{Base: time.Second, Max: 10 * time.Second, Jitter: 0.2}
	if got := cfg.Delay(1, nil); got != time.Second {
		t.Fatalf("attempt 1 = %v", got)
	}
	if got := cfg.Delay(4, nil); got != 8*time.Second {
		t.Fatalf("attempt 4 = %v", got)
	}
	if got := cfg.Delay(100, nil); got != 10*time.Second {
		t.Fatalf("capped = %v", got)
	}
	low := cfg.Delay(4, func() float64 { return 0 })
	high := cfg.Delay(4, func() float64 { return 0.999999 })
	if low < 6400*time.Millisecond || high > 10*time.Second {
		t.Fatalf("jitter bounds wrong: low=%v high=%v", low, high)
	}
}

func TestCursorRoundsRoundTrip(t *testing.T) {
	ctx := context.Background()
	s := NewMemoryStore()
	acc := identity.MustParseJID("me@example.com")
	if err := s.SetCursor(ctx, acc, "mam:dm:peer@example.org", "page-2"); err != nil {
		t.Fatal(err)
	}
	value, ok, err := s.GetCursor(ctx, identity.MustParseJID("ME@example.com/other"), "mam:dm:peer@example.org")
	if err != nil || !ok || value != "page-2" {
		t.Fatalf("cursor = %q, %v, %v", value, ok, err)
	}
}

func TestOutboxBlockedStateRetainsPayloadAndOrdering(t *testing.T) {
	ctx := context.Background()
	s := NewMemoryStore()
	now := time.Unix(1000, 0)
	for _, id := range []string{"b1", "b2"} {
		job := newJob(id, now)
		job.Portal = "portal-shared"
		job.Payload = []byte(`{"body":"` + id + `"}`)
		if err := s.Enqueue(ctx, job); err != nil {
			t.Fatal(err)
		}
	}
	// A second portal remains independent.
	otherJob := newJob("other", now.Add(time.Hour))
	otherJob.Portal = "portal-other"
	if err := s.Enqueue(ctx, otherJob); err != nil {
		t.Fatal(err)
	}
	claimed, err := s.ClaimDue(ctx, testAccount, now, 1)
	if err != nil || len(claimed) != 1 || claimed[0].ID != "b1" {
		t.Fatalf("first claim = %#v, %v", claimed, err)
	}
	if err := s.Block(ctx, "b1", claimed[0].Attempts, "approval needed"); err != nil {
		t.Fatal(err)
	}
	job, _ := s.Get(ctx, "b1")
	if job.State != JobBlocked || job.LastError != "approval needed" || string(job.Payload) != `{"body":"b1"}` {
		t.Fatalf("blocked job = %#v", job)
	}
	// Blocked jobs are not claimable and do not hide the next job.
	next, err := s.ClaimDue(ctx, testAccount, now, 1)
	if err != nil || len(next) != 1 || next[0].ID != "b2" {
		t.Fatalf("claim after block = %#v, %v", next, err)
	}
	if err := s.Block(ctx, "b2", next[0].Attempts, "approval needed"); err != nil {
		t.Fatal(err)
	}
	blocked, err := s.ListBlocked(ctx, testAccount, "portal-shared")
	if err != nil || len(blocked) != 2 || blocked[0].ID != "b1" || blocked[1].ID != "b2" {
		t.Fatalf("blocked list = %#v, %v", blocked, err)
	}
	if otherBlocked, _ := s.ListBlocked(ctx, testAccount, "portal-other"); len(otherBlocked) != 0 {
		t.Fatalf("blocked list leaked across portals: %#v", otherBlocked)
	}
	// Requeue preserves payload and clears attempts.
	if err := s.RequeueBlocked(ctx, "b1", now.Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	if err := s.RequeueBlocked(ctx, "b1", now); err != nil {
		t.Fatalf("requeue is not idempotent: %v", err)
	}
	requeued, _ := s.Get(ctx, "b1")
	if requeued.State != JobQueued || requeued.Attempts != 0 || string(requeued.Payload) != `{"body":"b1"}` {
		t.Fatalf("requeued job = %#v", requeued)
	}
	if !requeued.RequeuedAt.Equal(now.Add(time.Minute)) {
		t.Fatalf("requeued_at = %v, want %v", requeued.RequeuedAt, now.Add(time.Minute))
	}
	// Discard clears the payload and makes the job terminal.
	if err := s.DiscardBlocked(ctx, "b2", "rejected"); err != nil {
		t.Fatal(err)
	}
	if err := s.DiscardBlocked(ctx, "b2", "again"); err != nil {
		t.Fatalf("discard is not idempotent: %v", err)
	}
	discarded, _ := s.Get(ctx, "b2")
	if discarded.State != JobDead || len(discarded.Payload) != 0 || discarded.LastError != "rejected" {
		t.Fatalf("discarded job = %#v", discarded)
	}
	if err := s.RequeueBlocked(ctx, "b2", now); !errors.Is(err, ErrJobFinished) {
		t.Fatalf("requeue of discarded job = %v, want ErrJobFinished", err)
	}
	if err := s.DiscardBlocked(ctx, "missing", "x"); !errors.Is(err, ErrJobNotFound) {
		t.Fatalf("discard missing job = %v", err)
	}
}
