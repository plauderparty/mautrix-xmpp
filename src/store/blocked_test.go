package store

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/reliability"
)

func TestSQLOutboxBlockedLifecycle(t *testing.T) {
	ctx := context.Background()
	s, _ := newSQLStore(t)
	now := time.Unix(1000, 0).UTC()
	first := testJob("blocked-1", acct, now)
	first.Portal = "dm:peer@example.org"
	first.Payload = []byte(`{"body":"first"}`)
	second := testJob("blocked-2", acct, now)
	second.Portal = "dm:peer@example.org"
	second.Payload = []byte(`{"body":"second"}`)
	otherAccount := testJob("blocked-3", other, now)
	otherAccount.Portal = "dm:peer@example.org"
	for _, job := range []reliability.Job{first, second, otherAccount} {
		if err := s.Enqueue(ctx, job); err != nil {
			t.Fatal(err)
		}
	}
	claimed, err := s.ClaimDue(ctx, acct, now, 1)
	if err != nil || len(claimed) != 1 || claimed[0].ID != "blocked-1" {
		t.Fatalf("first claim = %#v, %v", claimed, err)
	}
	if err := s.Block(ctx, "blocked-1", claimed[0].Attempts, "approval needed"); err != nil {
		t.Fatal(err)
	}
	if err := s.Block(ctx, "blocked-1", claimed[0].Attempts, "approval needed"); err != nil {
		t.Fatalf("idempotent block failed: %v", err)
	}
	got, _ := s.Get(ctx, "blocked-1")
	if got.State != reliability.JobBlocked || got.LastError != "approval needed" || string(got.Payload) != `{"body":"first"}` {
		t.Fatalf("blocked job = %#v", got)
	}
	// Blocked jobs are skipped by the claim predicate and do not block the
	// next job for the same portal.
	next, err := s.ClaimDue(ctx, acct, now, 1)
	if err != nil || len(next) != 1 || next[0].ID != "blocked-2" {
		t.Fatalf("claim after block = %#v, %v", next, err)
	}
	if err := s.Block(ctx, "blocked-2", next[0].Attempts, "approval needed"); err != nil {
		t.Fatal(err)
	}
	blocked, err := s.ListBlocked(ctx, acct, "dm:peer@example.org")
	if err != nil || len(blocked) != 2 || blocked[0].ID != "blocked-1" || blocked[1].ID != "blocked-2" {
		t.Fatalf("blocked list = %#v, %v", blocked, err)
	}
	if cross, _ := s.ListBlocked(ctx, other, "dm:peer@example.org"); len(cross) != 0 {
		t.Fatalf("account isolation failed: %#v", cross)
	}
	if err := s.RequeueBlocked(ctx, "blocked-1", now.Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	if err := s.RequeueBlocked(ctx, "blocked-1", now); err != nil {
		t.Fatalf("idempotent requeue failed: %v", err)
	}
	requeued, _ := s.Get(ctx, "blocked-1")
	if requeued.State != reliability.JobQueued || requeued.Attempts != 0 || string(requeued.Payload) != `{"body":"first"}` {
		t.Fatalf("requeued job = %#v", requeued)
	}
	if !requeued.RequeuedAt.Equal(now.Add(time.Minute)) {
		t.Fatalf("requeued_at = %v, want %v", requeued.RequeuedAt, now.Add(time.Minute))
	}
	if due, _ := s.ClaimDue(ctx, acct, now.Add(2*time.Minute), 10); len(due) != 1 || due[0].ID != "blocked-1" {
		t.Fatalf("requeued job was not claimable: %#v", due)
	}
	if err := s.DiscardBlocked(ctx, "blocked-2", "rejected"); err != nil {
		t.Fatal(err)
	}
	if err := s.DiscardBlocked(ctx, "blocked-2", "again"); err != nil {
		t.Fatalf("idempotent discard failed: %v", err)
	}
	discarded, _ := s.Get(ctx, "blocked-2")
	if discarded.State != reliability.JobDead || len(discarded.Payload) != 0 {
		t.Fatalf("discarded job = %#v", discarded)
	}
	if err := s.RequeueBlocked(ctx, "blocked-2", now); !errors.Is(err, reliability.ErrJobFinished) {
		t.Fatalf("requeue of discarded job = %v", err)
	}
	if err := s.DiscardBlocked(ctx, "missing", "x"); !errors.Is(err, reliability.ErrJobNotFound) {
		t.Fatalf("discard missing job = %v", err)
	}
}

func TestSQLBlockedSendPersistenceAndCleanup(t *testing.T) {
	ctx := context.Background()
	s, _ := newSQLStore(t)
	now := time.Now().UTC().Truncate(time.Second)
	rec := BlockedSend{
		OriginID: "origin-1", Login: "me@example.com", Portal: "dm:peer@example.org",
		JobID: "job-1", MatrixEventID: "$event1:test", RoomID: "!room:test",
		Content: []byte(`{"msgtype":"m.text","body":"secret"}`), CreatedAt: now, UpdatedAt: now,
	}
	if err := s.SaveBlockedSend(ctx, BlockedSend{}); err == nil {
		t.Fatal("incomplete blocked send was accepted")
	}
	if err := s.SaveBlockedSend(ctx, rec); err != nil {
		t.Fatal(err)
	}
	loaded, err := s.GetBlockedSend(ctx, "origin-1")
	if err != nil || loaded == nil || loaded.JobID != rec.JobID || string(loaded.Content) != string(rec.Content) || loaded.Redacted {
		t.Fatalf("loaded blocked send = %#v, err=%v", loaded, err)
	}
	if missing, err := s.GetBlockedSend(ctx, "missing"); err != nil || missing != nil {
		t.Fatalf("missing blocked send = %#v, err=%v", missing, err)
	}
	// Saving without the redacted flag must not clear an existing redaction.
	if err := s.MarkBlockedSendRedacted(ctx, "origin-1"); err != nil {
		t.Fatal(err)
	}
	rec.Content = []byte(`{"msgtype":"m.text","body":"updated"}`)
	rec.UpdatedAt = now.Add(time.Second)
	if err := s.SaveBlockedSend(ctx, rec); err != nil {
		t.Fatal(err)
	}
	loaded, _ = s.GetBlockedSend(ctx, "origin-1")
	if !loaded.Redacted || string(loaded.Content) != `{"msgtype":"m.text","body":"updated"}` {
		t.Fatalf("blocked send after upsert = %#v", loaded)
	}

	second := rec
	second.OriginID = "origin-2"
	second.JobID = "job-2"
	second.Portal = "dm:other@example.org"
	second.CreatedAt = now.Add(time.Second)
	if err := s.SaveBlockedSend(ctx, second); err != nil {
		t.Fatal(err)
	}
	portalRows, err := s.ListBlockedSendsForPortal(ctx, "me@example.com", "dm:peer@example.org")
	if err != nil || len(portalRows) != 1 || portalRows[0].OriginID != "origin-1" {
		t.Fatalf("portal blocked sends = %#v, %v", portalRows, err)
	}
	loginRows, err := s.ListBlockedSendsByLogin(ctx, "me@example.com")
	if err != nil || len(loginRows) != 2 || loginRows[0].OriginID != "origin-1" || loginRows[1].OriginID != "origin-2" {
		t.Fatalf("login blocked sends = %#v, %v", loginRows, err)
	}

	// Portal deletion removes rows for that conversation only.
	if err := s.DeletePortalData(ctx, acct, "dm:peer@example.org"); err != nil {
		t.Fatal(err)
	}
	if row, _ := s.GetBlockedSend(ctx, "origin-1"); row != nil {
		t.Fatalf("portal cleanup kept blocked send: %#v", row)
	}
	if row, _ := s.GetBlockedSend(ctx, "origin-2"); row == nil {
		t.Fatal("portal cleanup deleted another conversation's blocked send")
	}

	// Account deletion removes remaining rows.
	if err := s.DeleteAccountData(ctx, acct); err != nil {
		t.Fatal(err)
	}
	if rows, _ := s.ListBlockedSendsByLogin(ctx, "me@example.com"); len(rows) != 0 {
		t.Fatalf("account cleanup kept blocked sends: %#v", rows)
	}
}

func TestSQLCleanupExpiresBlockedSendsAndJobs(t *testing.T) {
	ctx := context.Background()
	s, _ := newSQLStore(t)
	now := time.Now().UTC().Truncate(time.Second)
	old := now.Add(-reliability.QueuedOutboxRetention - time.Hour)
	job := testJob("old-blocked", acct, old)
	job.Portal = "dm:peer@example.org"
	job.Payload = []byte(`{"body":"old"}`)
	if err := s.Enqueue(ctx, job); err != nil {
		t.Fatal(err)
	}
	claimed, err := s.ClaimDue(ctx, acct, old, 1)
	if err != nil || len(claimed) != 1 {
		t.Fatalf("claim = %#v, %v", claimed, err)
	}
	if err := s.Block(ctx, job.ID, claimed[0].Attempts, "approval needed"); err != nil {
		t.Fatal(err)
	}
	if err := s.SaveBlockedSend(ctx, BlockedSend{
		OriginID: "old-origin", Login: "me@example.com", Portal: job.Portal, JobID: job.ID,
		MatrixEventID: "$old:test", RoomID: "!room:test", Content: []byte(`{"body":"old"}`),
		CreatedAt: old, UpdatedAt: old,
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.CleanupExpired(ctx, now); err != nil {
		t.Fatal(err)
	}
	got, err := s.Get(ctx, job.ID)
	if err != nil || got.State != reliability.JobDead || len(got.Payload) != 0 {
		t.Fatalf("expired blocked job = %#v, err=%v", got, err)
	}
	if row, _ := s.GetBlockedSend(ctx, "old-origin"); row != nil {
		t.Fatalf("expired blocked send was retained: %#v", row)
	}

	// A recent blocked job and snapshot survive cleanup until terminal
	// retention has elapsed.
	freshJob := testJob("fresh-blocked", acct, now)
	freshJob.Portal = "dm:fresh@example.org"
	if err := s.Enqueue(ctx, freshJob); err != nil {
		t.Fatal(err)
	}
	claimedFresh, _ := s.ClaimDue(ctx, acct, now, 1)
	if err := s.Block(ctx, freshJob.ID, claimedFresh[0].Attempts, "approval needed"); err != nil {
		t.Fatal(err)
	}
	if err := s.SaveBlockedSend(ctx, BlockedSend{
		OriginID: "fresh-origin", Login: "me@example.com", Portal: freshJob.Portal, JobID: freshJob.ID,
		MatrixEventID: "$fresh:test", RoomID: "!room:test", Content: []byte(`{"body":"fresh"}`),
		CreatedAt: now, UpdatedAt: now,
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.CleanupExpired(ctx, now); err != nil {
		t.Fatal(err)
	}
	if got, _ := s.Get(ctx, freshJob.ID); got.State != reliability.JobBlocked {
		t.Fatalf("fresh blocked job was changed: %#v", got)
	}
	if row, _ := s.GetBlockedSend(ctx, "fresh-origin"); row == nil {
		t.Fatal("fresh blocked send was deleted")
	}
}
