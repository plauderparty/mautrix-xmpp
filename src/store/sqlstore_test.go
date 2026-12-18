package store

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"go.mau.fi/util/dbutil"
	_ "modernc.org/sqlite"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/reliability"
)

func openTestDB(t *testing.T) *dbutil.Database {
	t.Helper()
	path := filepath.Join(t.TempDir(), "store.db")
	raw, err := sql.Open("sqlite", "file:"+path+"?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)")
	if err != nil {
		t.Fatal(err)
	}
	db, err := dbutil.NewWithDB(raw, "sqlite")
	if err != nil {
		_ = raw.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func newSQLStore(t *testing.T) (*SQLStore, *dbutil.Database) {
	t.Helper()
	db := openTestDB(t)
	s := New(db, zerolog.Nop())
	if err := s.Upgrade(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := s.Upgrade(context.Background()); err != nil {
		t.Fatalf("schema upgrade is not idempotent: %v", err)
	}
	return s, db
}

var (
	acct  = identity.MustParseJID("me@example.com")
	other = identity.MustParseJID("other@example.com")
)

func testJob(id string, account identity.JID, at time.Time) reliability.Job {
	return reliability.Job{
		ID: id, Account: account, Kind: "message", DedupKey: "dedup-" + id, Portal: "portal-" + id,
		Payload: []byte(`{"body":"hello"}`), State: reliability.JobQueued,
		NextAttempt: at, CreatedAt: at, UpdatedAt: at,
	}
}

func TestSQLOutboxLifecycleAndDurability(t *testing.T) {
	ctx := context.Background()
	s, db := newSQLStore(t)
	now := time.Unix(1000, 0).UTC()
	job := testJob("job-1", acct, now)
	if err := s.Enqueue(ctx, job); err != nil {
		t.Fatal(err)
	}
	if err := s.Enqueue(ctx, job); err != nil {
		t.Fatalf("idempotent enqueue failed: %v", err)
	}
	if got, err := s.ClaimDue(ctx, other, now, 10); err != nil || len(got) != 0 {
		t.Fatalf("account isolation failed: %#v, %v", got, err)
	}
	claimed, err := s.ClaimDue(ctx, acct, now, 10)
	if err != nil || len(claimed) != 1 || claimed[0].Attempts != 1 {
		t.Fatalf("claim = %#v, %v", claimed, err)
	}
	// A new store on the same database sees the leased job and does not steal it.
	s2 := New(db, zerolog.Nop())
	if again, _ := s2.ClaimDue(ctx, acct, now.Add(time.Second), 10); len(again) != 0 {
		t.Fatalf("active lease was stolen: %#v", again)
	}
	expired := now.Add(reliability.ClaimDuration + time.Second)
	reclaimed, err := s2.ClaimDue(ctx, acct, expired, 10)
	if err != nil || len(reclaimed) != 1 || reclaimed[0].Attempts != 2 {
		t.Fatalf("expired claim = %#v, %v", reclaimed, err)
	}
	if err := s2.Complete(ctx, "job-1", "receipt-1"); err != nil {
		t.Fatal(err)
	}
	got, err := s.Get(ctx, "job-1")
	if err != nil {
		t.Fatal(err)
	}
	if got.State != reliability.JobSent || got.Receipt != "receipt-1" || got.Attempts != 2 {
		t.Fatalf("job = %#v", got)
	}
	if err := s2.Retry(ctx, "job-1", now, "no"); !errors.Is(err, reliability.ErrJobFinished) {
		t.Fatalf("retry terminal job = %v", err)
	}
}

func TestSQLOutboxRetryDeadAndOrdering(t *testing.T) {
	ctx := context.Background()
	s, _ := newSQLStore(t)
	now := time.Unix(1000, 0).UTC()
	for _, job := range []reliability.Job{
		testJob("b", acct, now), testJob("a", acct, now), testJob("early", acct, now.Add(-time.Second)),
	} {
		if err := s.Enqueue(ctx, job); err != nil {
			t.Fatal(err)
		}
	}
	claimed, err := s.ClaimDue(ctx, acct, now, 2)
	if err != nil || len(claimed) != 2 || claimed[0].ID != "early" || claimed[1].ID != "a" {
		t.Fatalf("claim order = %#v, %v", claimed, err)
	}
	if err := s.Retry(ctx, "early", now.Add(time.Minute), "temporary"); err != nil {
		t.Fatal(err)
	}
	if due, _ := s.ClaimDue(ctx, acct, now.Add(time.Second), 10); len(due) != 1 || due[0].ID != "b" {
		t.Fatalf("only the unclaimed job should be due: %#v", due)
	}
	if due, _ := s.ClaimDue(ctx, acct, now.Add(30*time.Second), 10); len(due) != 0 {
		t.Fatalf("retry job was due too early: %#v", due)
	}
	if err := s.DeadLetter(ctx, "a", "permanent"); err != nil {
		t.Fatal(err)
	}
	if got, _ := s.Get(ctx, "a"); got.State != reliability.JobDead || got.LastError != "permanent" {
		t.Fatalf("dead job = %#v", got)
	}
	if err := s.DeadLetter(ctx, "a", "again"); err != nil {
		t.Fatalf("dead-letter is not idempotent: %v", err)
	}
}

func TestSQLDedupEchoAndCursors(t *testing.T) {
	ctx := context.Background()
	s, _ := newSQLStore(t)
	now := time.Now()
	keys := []string{"o1", "s1", "o1"}
	if first, err := s.Claim(ctx, keys, now); err != nil || !first {
		t.Fatalf("claim = %v, %v", first, err)
	}
	if err := s.Release(ctx, []string{"o1"}); err != nil {
		t.Fatal(err)
	}
	// o1 was released but s1 is still pending and claimable.
	if first, _ := s.Claim(ctx, []string{"o1", "s1"}, now); !first {
		t.Fatal("released key did not become claimable")
	}
	if err := s.Commit(ctx, keys); err != nil {
		t.Fatal(err)
	}
	if first, _ := s.Claim(ctx, []string{"archive-1", "o1"}, now); first {
		t.Fatal("committed duplicate was accepted")
	}
	if first, _ := s.Claim(ctx, []string{"archive-1"}, now); !first {
		t.Fatal("rejected duplicate committed a new key")
	}

	if err := s.MarkBridgeOrigin(ctx, acct, "muc:room@example.com", "origin-1"); err != nil {
		t.Fatal(err)
	}
	ok, err := s.IsBridgeOrigin(ctx, acct, "muc:room@example.com", "origin-1")
	if err != nil || !ok {
		t.Fatalf("bridge origin = %v, %v", ok, err)
	}
	if ok, _ := s.IsBridgeOrigin(ctx, acct, "dm:peer@example.com", "origin-1"); ok {
		t.Fatal("bridge origin matched the wrong chat")
	}

	if err := s.SetCursor(ctx, acct, "mam:dm:peer@example.com", "page-2"); err != nil {
		t.Fatal(err)
	}
	if err := s.SetCursor(ctx, acct, "mam:dm:peer@example.com", "page-3"); err != nil {
		t.Fatal(err)
	}
	value, ok, err := s.GetCursor(ctx, acct, "mam:dm:peer@example.com")
	if err != nil || !ok || value != "page-3" {
		t.Fatalf("cursor = %q, %v, %v", value, ok, err)
	}
}

func TestSQLMessageReferences(t *testing.T) {
	ctx := context.Background()
	s, _ := newSQLStore(t)
	login, chat := "me@example.com", "dm:peer@example.org"
	if err := s.PutRef(ctx, login, chat, "raw-1", "peer@example.org", "bridge-1"); err != nil {
		t.Fatal(err)
	}
	if err := s.PutRef(ctx, login, chat, "raw-1", "other@example.org", "bridge-2"); err != nil {
		t.Fatal(err)
	}
	if got, err := s.ResolveRef(ctx, login, chat, "raw-1", "peer@example.org"); err != nil || got != "bridge-1" {
		t.Fatalf("exact ref = %q, %v", got, err)
	}
	if got, _ := s.ResolveRef(ctx, login, chat, "raw-1", "missing@example.org"); got == "" {
		t.Fatal("fallback lookup did not find a raw ID")
	}
	if got, _ := s.ResolveRef(ctx, login, "dm:elsewhere@example.org", "raw-1", ""); got != "" {
		t.Fatalf("reference leaked across chats: %q", got)
	}
	if err := s.PutRef(ctx, login, chat, "raw-1", "peer@example.org", "bridge-3"); err != nil {
		t.Fatal(err)
	}
	if got, _ := s.ResolveRef(ctx, login, chat, "raw-1", "peer@example.org"); got != "bridge-3" {
		t.Fatalf("updated ref = %q", got)
	}
}

func TestSQLConcurrentClaimNeverDuplicates(t *testing.T) {
	ctx := context.Background()
	s, db := newSQLStore(t)
	now := time.Unix(1000, 0).UTC()
	for i := 0; i < 20; i++ {
		if err := s.Enqueue(ctx, testJob("job-"+string(rune('a'+i)), acct, now)); err != nil {
			t.Fatal(err)
		}
	}
	var wg sync.WaitGroup
	var mu sync.Mutex
	counts := map[string]int{}
	for worker := 0; worker < 8; worker++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			store := New(db, zerolog.Nop())
			claimed, err := store.ClaimDue(ctx, acct, now, 3)
			if err != nil {
				return // SQLite may return busy; that must never produce a duplicate.
			}
			mu.Lock()
			for _, job := range claimed {
				counts[job.ID]++
			}
			mu.Unlock()
		}()
	}
	wg.Wait()
	if len(counts) == 0 {
		t.Fatal("no concurrent worker made progress")
	}
	for id, count := range counts {
		if count != 1 {
			t.Fatalf("job %s claimed %d times", id, count)
		}
	}
}

func TestSQLMUCSubscriptions(t *testing.T) {
	ctx := context.Background()
	s, _ := newSQLStore(t)
	room := identity.MustParseJID("room@conference.example.com")
	sub := reliability.MUCSubscription{Room: room, Nick: "alice"}
	if err := s.PutMUC(ctx, acct, sub); err != nil {
		t.Fatal(err)
	}
	if err := s.PutMUC(ctx, other, reliability.MUCSubscription{Room: room, Nick: "other"}); err != nil {
		t.Fatal(err)
	}
	sub.Nick = "alicia"
	if err := s.PutMUC(ctx, acct, sub); err != nil {
		t.Fatal(err)
	}
	list, err := s.ListMUCs(ctx, acct)
	if err != nil || len(list) != 1 || list[0].Nick != "alicia" || !list[0].Room.EqualBare(room) {
		t.Fatalf("list = %#v, %v", list, err)
	}
	if err := s.DeleteMUC(ctx, acct, room); err != nil {
		t.Fatal(err)
	}
	if list, _ := s.ListMUCs(ctx, acct); len(list) != 0 {
		t.Fatalf("deleted subscription still listed: %#v", list)
	}
	if list, _ := s.ListMUCs(ctx, other); len(list) != 1 {
		t.Fatalf("other account subscription affected: %#v", list)
	}
}

func TestSQLOutboxKeepsPortalOrderAndQuarantinesRestart(t *testing.T) {
	ctx := context.Background()
	s, _ := newSQLStore(t)
	now := time.Unix(2000, 0).UTC()
	first := testJob("portal-1", acct, now)
	first.Portal = "dm:a@example.org"
	second := testJob("portal-2", acct, now.Add(time.Second))
	second.Portal = "dm:a@example.org"
	other := testJob("other-1", acct, now.Add(2*time.Second))
	other.Portal = "dm:b@example.org"
	for _, job := range []reliability.Job{first, second, other} {
		if err := s.Enqueue(ctx, job); err != nil {
			t.Fatal(err)
		}
	}
	claimed, err := s.ClaimDue(ctx, acct, now.Add(3*time.Second), 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(claimed) != 2 {
		t.Fatalf("claimed %d jobs, want one per portal", len(claimed))
	}
	for _, job := range claimed {
		if job.ID == second.ID {
			t.Fatal("second job overtook the first job in the same portal")
		}
	}
	abandoned, err := s.AbandonUnfinished(ctx, acct, "restart")
	if err != nil {
		t.Fatal(err)
	}
	if len(abandoned) != 3 {
		t.Fatalf("abandoned %d jobs, want 3", len(abandoned))
	}
	for _, id := range []string{first.ID, second.ID, other.ID} {
		job, err := s.Get(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		if job.State != reliability.JobAbandoned {
			t.Fatalf("job %s state = %s", id, job.State)
		}
	}
}

func TestSQLInboxIsDurableAndIdempotent(t *testing.T) {
	ctx := context.Background()
	s, _ := newSQLStore(t)
	now := time.Unix(3000, 0).UTC()
	item := reliability.InboxItem{
		ID: "in-1", Account: acct, Portal: "dm:a@example.org",
		Payload: []byte(`{"body":"hello"}`), NextAttempt: now, CreatedAt: now,
	}
	if inserted, err := s.PutInbox(ctx, item); err != nil || !inserted {
		t.Fatalf("first insert = %v, %v", inserted, err)
	}
	if inserted, err := s.PutInbox(ctx, item); err != nil || inserted {
		t.Fatalf("duplicate insert = %v, %v", inserted, err)
	}
	items, err := s.ListInboxDue(ctx, acct, now, 10)
	if err != nil || len(items) != 1 || string(items[0].Payload) != string(item.Payload) {
		t.Fatalf("list = %#v, %v", items, err)
	}
	if err := s.RetryInbox(ctx, item.ID, now.Add(time.Minute), "bridge unavailable"); err != nil {
		t.Fatal(err)
	}
	if items, err := s.ListInboxDue(ctx, acct, now, 10); err != nil || len(items) != 0 {
		t.Fatalf("retried item was immediately due: %#v, %v", items, err)
	}
	if err := s.DeleteInbox(ctx, item.ID); err != nil {
		t.Fatal(err)
	}
	if items, err := s.ListInboxDue(ctx, acct, now.Add(2*time.Minute), 10); err != nil || len(items) != 0 {
		t.Fatalf("deleted item returned: %#v, %v", items, err)
	}
}

func TestPendingInviteAndStreamSessionStorage(t *testing.T) {
	s, _ := newSQLStore(t)
	ctx := context.Background()
	room := identity.MustParseJID("room@conference.example.org")
	inviter := identity.MustParseJID("alice@example.org")
	if err := s.SaveInvite(ctx, PendingInvite{Login: acct.String(), Room: room, Inviter: inviter, Password: "v1:sealed"}); err != nil {
		t.Fatal(err)
	}
	inv, err := s.GetInvite(ctx, acct.String(), room)
	if err != nil || inv == nil || inv.Password != "v1:sealed" || inv.Inviter.String() != inviter.String() {
		t.Fatalf("invite = %#v, %v", inv, err)
	}
	if err := s.DeleteInvite(ctx, acct.String(), room); err != nil {
		t.Fatal(err)
	}
	if inv, err := s.GetInvite(ctx, acct.String(), room); err != nil || inv != nil {
		t.Fatalf("deleted invite still present: %#v, %v", inv, err)
	}

	expiry := time.Now().UTC().Add(time.Minute)
	if err := s.SaveStreamSession(ctx, acct.String(), "sealed-session", expiry); err != nil {
		t.Fatal(err)
	}
	sealed, gotExpiry, err := s.LoadStreamSession(ctx, acct.String(), time.Now().UTC())
	if err != nil || sealed != "sealed-session" || !gotExpiry.Equal(expiry) {
		t.Fatalf("session = %q %v %v", sealed, gotExpiry, err)
	}
	if sealed, _, err := s.LoadStreamSession(ctx, acct.String(), expiry.Add(time.Second)); err != nil || sealed != "" {
		t.Fatalf("expired session returned: %q %v", sealed, err)
	}
	if err := s.DeleteStreamSession(ctx, acct.String()); err != nil {
		t.Fatal(err)
	}
	if sealed, _, _ := s.LoadStreamSession(ctx, acct.String(), time.Now().UTC()); sealed != "" {
		t.Fatal("deleted session returned")
	}
}
