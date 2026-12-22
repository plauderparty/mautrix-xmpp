package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/rs/zerolog"
	"go.mau.fi/util/dbutil"
	_ "modernc.org/sqlite"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/blocking"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/capabilities"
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

func TestSchemaUpgradesIdempotently(t *testing.T) {
	ctx := context.Background()
	s := New(openTestDB(t), zerolog.Nop())
	if err := s.Upgrade(ctx); err != nil {
		t.Fatalf("create schema: %v", err)
	}
	if err := s.Upgrade(ctx); err != nil {
		t.Fatalf("repeat schema upgrade: %v", err)
	}
	var version, compat int
	if err := s.QueryRow(ctx, `SELECT version, compat FROM mautrix_xmpp_version`).Scan(&version, &compat); err != nil {
		t.Fatalf("read schema version: %v", err)
	}
	if version != 6 || compat != 6 {
		t.Fatalf("schema version = %d/%d, want 6/6", version, compat)
	}
	for _, table := range []string{
		"mautrix_xmpp_outbox",
		"mautrix_xmpp_seen",
		"mautrix_xmpp_bridge_origins",
		"mautrix_xmpp_mucs",
		"mautrix_xmpp_refs",
		"mautrix_xmpp_cursors",
		"mautrix_xmpp_inbox",
		"mautrix_xmpp_caps",
		"mautrix_xmpp_invites",
		"mautrix_xmpp_stream_sessions",
		"mautrix_xmpp_omemo_accounts",
		"mautrix_xmpp_omemo_prepared",
		"mautrix_xmpp_omemo_chats",
		"mautrix_xmpp_blocks",
		"mautrix_xmpp_contacts",
		"mautrix_xmpp_spaces",
		"mautrix_xmpp_channels",
		"mautrix_xmpp_cleanup_jobs",
		"mautrix_xmpp_deferred_inbound",
		"mautrix_xmpp_decision_request",
		"mautrix_xmpp_user_preference",
		"mautrix_xmpp_blocked_sends",
	} {
		exists, err := s.TableExists(ctx, table)
		if err != nil {
			t.Fatalf("check table %s: %v", table, err)
		}
		if !exists {
			t.Errorf("v1 schema is missing table %s", table)
		}
	}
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

func TestSQLEnqueueWithEchoIsAtomic(t *testing.T) {
	ctx := context.Background()
	s, _ := newSQLStore(t)
	now := time.Unix(1000, 0).UTC()
	job := testJob("atomic-job", acct, now)
	job.Portal = "dm:peer@example.org"
	if err := s.EnqueueWithEcho(ctx, job, acct, "dm:peer@example.org", "atomic-origin"); err != nil {
		t.Fatal(err)
	}
	if got, err := s.Get(ctx, job.ID); err != nil || got.State != reliability.JobQueued {
		t.Fatalf("job after atomic enqueue = %#v, %v", got, err)
	}
	ok, err := s.IsBridgeOrigin(ctx, acct, "dm:peer@example.org", "atomic-origin")
	if err != nil || !ok {
		t.Fatalf("echo marker after atomic enqueue = %v, %v", ok, err)
	}
	// Repeating the call is idempotent for both records.
	if err := s.EnqueueWithEcho(ctx, job, acct, "dm:peer@example.org", "atomic-origin"); err != nil {
		t.Fatalf("idempotent atomic enqueue failed: %v", err)
	}
	bad := testJob("invalid-atomic", acct, now)
	if err := s.EnqueueWithEcho(ctx, bad, acct, "", "origin"); err == nil {
		t.Fatal("invalid atomic enqueue was accepted")
	}
	if _, err := s.Get(ctx, bad.ID); !errors.Is(err, reliability.ErrJobNotFound) {
		t.Fatalf("rejected atomic enqueue persisted a job: %v", err)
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
	if err := s2.Complete(ctx, "job-1", reclaimed[0].Attempts, "receipt-1"); err != nil {
		t.Fatal(err)
	}
	got, err := s.Get(ctx, "job-1")
	if err != nil {
		t.Fatal(err)
	}
	if got.State != reliability.JobSent || got.Receipt != "receipt-1" || got.Attempts != 2 {
		t.Fatalf("job = %#v", got)
	}
	if err := s2.Retry(ctx, "job-1", reclaimed[0].Attempts, now, "no"); !errors.Is(err, reliability.ErrJobFinished) {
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
	if err := s.Retry(ctx, "early", claimed[0].Attempts, now.Add(time.Minute), "temporary"); err != nil {
		t.Fatal(err)
	}
	if due, _ := s.ClaimDue(ctx, acct, now.Add(time.Second), 10); len(due) != 1 || due[0].ID != "b" {
		t.Fatalf("only the unclaimed job should be due: %#v", due)
	}
	if due, _ := s.ClaimDue(ctx, acct, now.Add(30*time.Second), 10); len(due) != 0 {
		t.Fatalf("retry job was due too early: %#v", due)
	}
	if err := s.DeadLetter(ctx, "a", claimed[1].Attempts, "permanent"); err != nil {
		t.Fatal(err)
	}
	if got, _ := s.Get(ctx, "a"); got.State != reliability.JobDead || got.LastError != "permanent" {
		t.Fatalf("dead job = %#v", got)
	}
	if err := s.DeadLetter(ctx, "a", claimed[1].Attempts, "again"); err != nil {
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

	echoJob := testJob("echo-marker", acct, now)
	echoJob.Portal = "muc:room@example.com"
	if err := s.EnqueueWithEcho(ctx, echoJob, acct, "muc:room@example.com", "origin-1"); err != nil {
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

func TestSQLDedupKeysUsePortableStorageEncoding(t *testing.T) {
	ctx := context.Background()
	s, _ := newSQLStore(t)
	now := time.Unix(1000, 0).UTC()
	nulKeys := []string{
		"kalle@arkon.space\x00dm:peer@example.com\x00message\x00origin:peer@example.com/phone:origin-1",
		"kalle@arkon.space\x00dm:peer@example.com\x00message\x00stanza:example.com:sid-1",
	}
	// The in-memory key is intentionally not valid for PostgreSQL TEXT.
	if _, err := s.Claim(ctx, nulKeys, now); err != nil {
		t.Fatalf("claim NUL dedup keys: %v", err)
	}
	rows, err := s.Query(ctx, `SELECT dedup_key FROM mautrix_xmpp_seen ORDER BY dedup_key`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var stored []string
	for rows.Next() {
		var key string
		if err := rows.Scan(&key); err != nil {
			t.Fatal(err)
		}
		stored = append(stored, key)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if len(stored) != len(nulKeys) {
		t.Fatalf("stored %d keys, want %d", len(stored), len(nulKeys))
	}
	for _, key := range stored {
		if strings.ContainsRune(key, '\x00') || !utf8.ValidString(key) {
			t.Fatalf("stored dedup key is not PostgreSQL-safe UTF-8: %q", key)
		}
	}
	if seen, err := s.HasSeen(ctx, nulKeys); err != nil || seen {
		t.Fatalf("pending keys reported as seen: seen=%v err=%v", seen, err)
	}
	if err := s.Release(ctx, nulKeys[:1]); err != nil {
		t.Fatalf("release NUL dedup key: %v", err)
	}
	if first, err := s.Claim(ctx, nulKeys[:1], now); err != nil || !first {
		t.Fatalf("released NUL key could not be reclaimed: first=%v err=%v", first, err)
	}
	if err := s.Commit(ctx, nulKeys); err != nil {
		t.Fatalf("commit NUL dedup keys: %v", err)
	}
	if seen, err := s.HasSeen(ctx, nulKeys); err != nil || !seen {
		t.Fatalf("committed keys not reported as seen: seen=%v err=%v", seen, err)
	}
	if first, err := s.Claim(ctx, nulKeys, now); err != nil || first {
		t.Fatalf("committed duplicate accepted: first=%v err=%v", first, err)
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
	if got, _ := s.ResolveRef(ctx, login, chat, "raw-1", "missing@example.org"); got != "" {
		t.Fatalf("sender-scoped lookup fell back to another sender: %q", got)
	}
	if got, _ := s.ResolveRef(ctx, login, chat, "raw-1", ""); got == "" {
		t.Fatal("unscoped lookup did not find a raw ID")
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

func TestSQLResolveRefUnique(t *testing.T) {
	ctx := context.Background()
	s, _ := newSQLStore(t)
	login, chat := "me@example.com", "dm:peer@example.org"
	if err := s.PutRef(ctx, login, chat, "raw-1", "peer@example.org", "bridge-1"); err != nil {
		t.Fatal(err)
	}
	if got, err := s.ResolveRefUnique(ctx, login, chat, "raw-1"); err != nil || got != "bridge-1" {
		t.Fatalf("unique ref = %q, %v", got, err)
	}
	// Copying the same bridge ID under another sender alias stays unambiguous.
	if err := s.PutRef(ctx, login, chat, "raw-1", "other@example.org", "bridge-1"); err != nil {
		t.Fatal(err)
	}
	if got, err := s.ResolveRefUnique(ctx, login, chat, "raw-1"); err != nil || got != "bridge-1" {
		t.Fatalf("aliased unique ref = %q, %v", got, err)
	}
	// Different messages using one raw ID across senders must not be guessed.
	if err := s.PutRef(ctx, login, chat, "raw-1", "third@example.org", "bridge-2"); err != nil {
		t.Fatal(err)
	}
	if got, err := s.ResolveRefUnique(ctx, login, chat, "raw-1"); err != nil || got != "" {
		t.Fatalf("ambiguous ref = %q, %v", got, err)
	}
	if got, err := s.ResolveRefUnique(ctx, login, chat, "missing"); err != nil || got != "" {
		t.Fatalf("missing ref = %q, %v", got, err)
	}
}

func TestSQLAliasBridgeOriginRefs(t *testing.T) {
	ctx := context.Background()
	s, _ := newSQLStore(t)
	account := acct
	chat := "dm:peer@example.org"
	if err := s.PutRef(ctx, account.Bare().String(), chat, "origin-1", account.Bare().String(), "bridge-1"); err != nil {
		t.Fatal(err)
	}
	if err := s.AliasBridgeOriginRefs(ctx, account, chat, "origin-1", []string{"stanza-1", "raw-1", ""}); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"stanza-1", "raw-1"} {
		if got, err := s.ResolveRef(ctx, account.Bare().String(), chat, id, account.Bare().String()); err != nil || got != "bridge-1" {
			t.Fatalf("alias %q resolved to %q, %v", id, got, err)
		}
	}
	// Aliasing an unknown origin must not create references.
	if err := s.AliasBridgeOriginRefs(ctx, account, chat, "missing-origin", []string{"unknown-alias"}); err != nil {
		t.Fatal(err)
	}
	if got, _ := s.ResolveRef(ctx, account.Bare().String(), chat, "unknown-alias", account.Bare().String()); got != "" {
		t.Fatalf("unknown origin created alias reference: %q", got)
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
	if err := s.SaveInvite(ctx, PendingInvite{Login: acct.String(), Room: room, Inviter: inviter, Password: "v1:sealed", Direct: true}); err != nil {
		t.Fatal(err)
	}
	inv, err := s.GetInvite(ctx, acct.String(), room)
	if err != nil || inv == nil || inv.Password != "v1:sealed" || inv.Inviter.String() != inviter.String() || !inv.Direct {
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

func countRows(t *testing.T, s *SQLStore, query string, args ...any) int {
	t.Helper()
	var n int
	if err := s.QueryRow(context.Background(), query, args...).Scan(&n); err != nil {
		t.Fatalf("count rows: %v", err)
	}
	return n
}

func TestSQLPortalCleanupIsScopedAndComplete(t *testing.T) {
	ctx := context.Background()
	s, _ := newSQLStore(t)
	now := time.Now().UTC()
	portal, otherPortal := "muc:room@example.com", "dm:peer@example.org"
	room := identity.MustParseJID("room@example.com")
	otherRoom := identity.MustParseJID("other@example.com")

	for _, id := range []string{"p", "o"} {
		p := portal
		if id == "o" {
			p = otherPortal
		}
		job := testJob("job-"+id, acct, now)
		job.Portal = p
		if err := s.EnqueueWithEcho(ctx, job, acct, p, "origin"); err != nil {
			t.Fatal(err)
		}
		if _, err := s.PutInbox(ctx, reliability.InboxItem{
			ID: "inbox-" + id, Account: acct, Portal: p, Payload: []byte("x"), CreatedAt: now, NextAttempt: now,
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := s.ClaimScoped(ctx, acct, p, []string{"key-" + id}, now); err != nil {
			t.Fatal(err)
		}
		if err := s.CommitScoped(ctx, acct, p, []string{"key-" + id}); err != nil {
			t.Fatal(err)
		}
		if err := s.PutRef(ctx, acct.String(), p, "raw", "sender", "bridge"); err != nil {
			t.Fatal(err)
		}
		if err := s.SetCursor(ctx, acct, "mam:"+p, "cursor"); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.PutMUC(ctx, acct, reliability.MUCSubscription{Room: room, Nick: "me"}); err != nil {
		t.Fatal(err)
	}
	if err := s.PutMUC(ctx, acct, reliability.MUCSubscription{Room: otherRoom, Nick: "me"}); err != nil {
		t.Fatal(err)
	}
	if err := s.SaveInvite(ctx, PendingInvite{Login: acct.String(), Room: room, Inviter: identity.MustParseJID("inviter@example.org"), Password: "sealed"}); err != nil {
		t.Fatal(err)
	}
	for _, entity := range []string{room.String(), otherRoom.String()} {
		if err := s.SaveCapabilities(ctx, acct, capabilities.Set{Entity: entity, ExpiresAt: now.Add(time.Hour)}); err != nil {
			t.Fatal(err)
		}
	}

	if err := s.DeletePortalData(ctx, acct, portal); err != nil {
		t.Fatal(err)
	}
	checks := []struct {
		query string
		args  []any
		want  int
	}{
		{`SELECT count(*) FROM mautrix_xmpp_outbox WHERE id = 'job-p'`, nil, 0},
		{`SELECT count(*) FROM mautrix_xmpp_outbox WHERE id = 'job-o'`, nil, 1},
		{`SELECT count(*) FROM mautrix_xmpp_inbox WHERE id = 'inbox-p'`, nil, 0},
		{`SELECT count(*) FROM mautrix_xmpp_inbox WHERE id = 'inbox-o'`, nil, 1},
		{`SELECT count(*) FROM mautrix_xmpp_seen WHERE dedup_key = $1`, []any{seenStorageKey("key-p")}, 0},
		{`SELECT count(*) FROM mautrix_xmpp_seen WHERE dedup_key = $1`, []any{seenStorageKey("key-o")}, 1},
		{`SELECT count(*) FROM mautrix_xmpp_bridge_origins WHERE chat = $1`, []any{portal}, 0},
		{`SELECT count(*) FROM mautrix_xmpp_bridge_origins WHERE chat = $1`, []any{otherPortal}, 1},
		{`SELECT count(*) FROM mautrix_xmpp_refs WHERE chat = $1`, []any{portal}, 0},
		{`SELECT count(*) FROM mautrix_xmpp_refs WHERE chat = $1`, []any{otherPortal}, 1},
		{`SELECT count(*) FROM mautrix_xmpp_cursors WHERE scope = $1`, []any{"mam:" + portal}, 0},
		{`SELECT count(*) FROM mautrix_xmpp_cursors WHERE scope = $1`, []any{"mam:" + otherPortal}, 1},
		{`SELECT count(*) FROM mautrix_xmpp_mucs WHERE room = $1`, []any{room.String()}, 0},
		{`SELECT count(*) FROM mautrix_xmpp_mucs WHERE room = $1`, []any{otherRoom.String()}, 1},
		{`SELECT count(*) FROM mautrix_xmpp_invites WHERE room = $1`, []any{room.String()}, 0},
		{`SELECT count(*) FROM mautrix_xmpp_caps WHERE entity = $1`, []any{room.String()}, 0},
		{`SELECT count(*) FROM mautrix_xmpp_caps WHERE entity = $1`, []any{otherRoom.String()}, 1},
	}
	for _, check := range checks {
		if got := countRows(t, s, check.query, check.args...); got != check.want {
			t.Errorf("%s: got %d, want %d", check.query, got, check.want)
		}
	}
}

func TestSQLAccountCleanupRemovesOnlyThatAccount(t *testing.T) {
	ctx := context.Background()
	s, _ := newSQLStore(t)
	now := time.Now().UTC()
	for i, a := range []identity.JID{acct, other} {
		portal := "dm:peer@example.org"
		job := testJob(fmt.Sprintf("job-%d", i), a, now)
		job.Portal = portal
		if err := s.EnqueueWithEcho(ctx, job, a, portal, "origin"); err != nil {
			t.Fatal(err)
		}
		if _, err := s.PutInbox(ctx, reliability.InboxItem{ID: fmt.Sprintf("inbox-%d", i), Account: a, Portal: portal, Payload: []byte("x"), CreatedAt: now, NextAttempt: now}); err != nil {
			t.Fatal(err)
		}
		if _, err := s.ClaimScoped(ctx, a, portal, []string{fmt.Sprintf("key-%d", i)}, now); err != nil {
			t.Fatal(err)
		}
		if err := s.PutRef(ctx, a.String(), portal, "raw", "sender", "bridge"); err != nil {
			t.Fatal(err)
		}
		if err := s.SetCursor(ctx, a, "mam:"+portal, "cursor"); err != nil {
			t.Fatal(err)
		}
		if err := s.PutMUC(ctx, a, reliability.MUCSubscription{Room: identity.MustParseJID("room@example.com"), Nick: "me"}); err != nil {
			t.Fatal(err)
		}
		if err := s.SaveInvite(ctx, PendingInvite{Login: a.String(), Room: identity.MustParseJID("room@example.com"), Inviter: identity.MustParseJID("inviter@example.org")}); err != nil {
			t.Fatal(err)
		}
		if err := s.SaveCapabilities(ctx, a, capabilities.Set{Entity: "entity", ExpiresAt: now.Add(time.Hour)}); err != nil {
			t.Fatal(err)
		}
		if err := s.SaveStreamSession(ctx, a.String(), "sealed", now.Add(time.Hour)); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.DeleteAccountData(ctx, acct); err != nil {
		t.Fatal(err)
	}
	for _, table := range []string{
		"mautrix_xmpp_outbox", "mautrix_xmpp_inbox", "mautrix_xmpp_seen", "mautrix_xmpp_bridge_origins",
		"mautrix_xmpp_refs", "mautrix_xmpp_cursors", "mautrix_xmpp_mucs", "mautrix_xmpp_invites",
		"mautrix_xmpp_caps", "mautrix_xmpp_stream_sessions",
	} {
		column := "account"
		if table == "mautrix_xmpp_refs" || table == "mautrix_xmpp_invites" || table == "mautrix_xmpp_stream_sessions" {
			column = "login"
		}
		if got := countRows(t, s, `SELECT count(*) FROM `+table+` WHERE `+column+` = $1`, acct.String()); got != 0 {
			t.Errorf("%s retained %d rows for deleted account", table, got)
		}
		if got := countRows(t, s, `SELECT count(*) FROM `+table+` WHERE `+column+` = $1`, other.String()); got != 1 {
			t.Errorf("%s other-account rows = %d, want 1", table, got)
		}
	}
}

func TestSQLCleanupExpiredPreservesActiveWork(t *testing.T) {
	ctx := context.Background()
	s, _ := newSQLStore(t)
	base := time.Now().UTC().Add(200 * 24 * time.Hour)
	old := base.Add(-120 * 24 * time.Hour)

	if err := s.Enqueue(ctx, testJob("queued-old", acct, old)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Exec(ctx, `UPDATE mautrix_xmpp_outbox SET next_attempt = $1 WHERE id = 'queued-old'`, timeToDB(base)); err != nil {
		t.Fatal(err)
	}
	if err := s.Enqueue(ctx, testJob("queued-fresh", acct, base.Add(-time.Hour))); err != nil {
		t.Fatal(err)
	}
	if err := s.Enqueue(ctx, testJob("terminal-old", acct, old)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.ClaimDue(ctx, acct, old, 10); err != nil {
		t.Fatal(err)
	}
	if err := s.Complete(ctx, "terminal-old", 1, "receipt"); err != nil {
		t.Fatal(err)
	}
	job, err := s.Get(ctx, "terminal-old")
	if err != nil || string(job.Payload) != "" {
		t.Fatalf("terminal payload was retained: %#v, %v", job, err)
	}
	if _, err := s.Exec(ctx, `UPDATE mautrix_xmpp_outbox SET updated_at = $1 WHERE id = $2`, timeToDB(old), "terminal-old"); err != nil {
		t.Fatal(err)
	}
	if err := s.Enqueue(ctx, testJob("sending-stale", acct, old)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.ClaimDue(ctx, acct, old, 10); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Exec(ctx, `UPDATE mautrix_xmpp_outbox SET lease_until = $1 WHERE id = $2`, timeToDB(base.Add(-2*24*time.Hour)), "sending-stale"); err != nil {
		t.Fatal(err)
	}

	for _, item := range []reliability.InboxItem{
		{ID: "inbox-old", Account: acct, Portal: "dm:p", Payload: []byte("secret"), CreatedAt: old, NextAttempt: old},
		{ID: "inbox-fresh", Account: acct, Portal: "dm:p", Payload: []byte("keep"), CreatedAt: base.Add(-time.Hour), NextAttempt: base.Add(-time.Hour)},
	} {
		if _, err := s.PutInbox(ctx, item); err != nil {
			t.Fatal(err)
		}
	}
	room := identity.MustParseJID("room@example.com")
	if err := s.SaveInvite(ctx, PendingInvite{Login: acct.String(), Room: room, Inviter: identity.MustParseJID("inviter@example.org"), Password: "sealed"}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Exec(ctx, `UPDATE mautrix_xmpp_invites SET updated_at = $1 WHERE room = $2`, timeToDB(old), room.String()); err != nil {
		t.Fatal(err)
	}
	if err := s.SaveCapabilities(ctx, acct, capabilities.Set{Entity: "old", ExpiresAt: base.Add(-time.Hour)}); err != nil {
		t.Fatal(err)
	}
	if err := s.SaveCapabilities(ctx, acct, capabilities.Set{Entity: "fresh", ExpiresAt: base.Add(time.Hour)}); err != nil {
		t.Fatal(err)
	}
	if err := s.SaveStreamSession(ctx, acct.String(), "sealed", base.Add(-time.Hour)); err != nil {
		t.Fatal(err)
	}
	if err := s.SaveStreamSession(ctx, other.String(), "sealed", base.Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Claim(ctx, []string{"pending-old"}, old); err != nil {
		t.Fatal(err)
	}
	if _, err := s.ClaimScoped(ctx, acct, "dm:active", []string{"committed-active"}, old); err != nil {
		t.Fatal(err)
	}
	if err := s.CommitScoped(ctx, acct, "dm:active", []string{"committed-active"}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Exec(ctx, `UPDATE mautrix_xmpp_seen SET updated_at = $1`, timeToDB(old)); err != nil {
		t.Fatal(err)
	}
	echoJob := testJob("echo-expiry", acct, base.Add(-time.Hour))
	echoJob.Portal = "dm:p"
	if err := s.EnqueueWithEcho(ctx, echoJob, acct, "dm:p", "old-origin"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Exec(ctx, `UPDATE mautrix_xmpp_bridge_origins SET created_at = $1`, timeToDB(old)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Exec(ctx, `INSERT INTO mautrix_xmpp_bridge_origins (account, chat, origin_id, created_at)
		VALUES ($1, 'dm:idle', 'idle-origin', $2)`, acct.String(), timeToDB(old)); err != nil {
		t.Fatal(err)
	}

	if err := s.CleanupExpired(ctx, base); err != nil {
		t.Fatal(err)
	}
	checkJob := func(id, state string) {
		got, err := s.Get(ctx, id)
		if err != nil && !errors.Is(err, reliability.ErrJobNotFound) {
			t.Fatal(err)
		}
		if state == "gone" {
			if !errors.Is(err, reliability.ErrJobNotFound) {
				t.Fatalf("%s was not deleted: %#v", id, got)
			}
			return
		}
		if err != nil || string(got.State) != state || (state != "queued" && len(got.Payload) != 0) {
			t.Fatalf("%s = %#v, %v", id, got, err)
		}
	}
	checkJob("queued-old", "dead")
	checkJob("queued-fresh", "queued")
	checkJob("terminal-old", "gone")
	checkJob("sending-stale", "abandoned")
	if countRows(t, s, `SELECT count(*) FROM mautrix_xmpp_inbox WHERE id = 'inbox-old'`) != 1 ||
		countRows(t, s, `SELECT count(*) FROM mautrix_xmpp_inbox WHERE id = 'inbox-fresh'`) != 1 {
		t.Fatal("inbox age cleanup removed active delivery work")
	}
	if countRows(t, s, `SELECT count(*) FROM mautrix_xmpp_invites`) != 0 {
		t.Fatal("expired invitation retained")
	}
	if countRows(t, s, `SELECT count(*) FROM mautrix_xmpp_caps WHERE entity = 'old'`) != 0 ||
		countRows(t, s, `SELECT count(*) FROM mautrix_xmpp_caps WHERE entity = 'fresh'`) != 1 {
		t.Fatal("capability expiry cleanup was incorrect")
	}
	if countRows(t, s, `SELECT count(*) FROM mautrix_xmpp_stream_sessions WHERE login = $1`, acct.String()) != 0 ||
		countRows(t, s, `SELECT count(*) FROM mautrix_xmpp_stream_sessions WHERE login = $1`, other.String()) != 1 {
		t.Fatal("stream-session expiry cleanup was incorrect")
	}
	if countRows(t, s, `SELECT count(*) FROM mautrix_xmpp_seen WHERE dedup_key = $1`, seenStorageKey("pending-old")) != 0 ||
		countRows(t, s, `SELECT count(*) FROM mautrix_xmpp_seen WHERE dedup_key = $1`, seenStorageKey("committed-active")) != 1 {
		t.Fatal("dedup expiry cleanup was incorrect")
	}
	if countRows(t, s, `SELECT count(*) FROM mautrix_xmpp_bridge_origins WHERE chat = 'dm:p'`) != 1 ||
		countRows(t, s, `SELECT count(*) FROM mautrix_xmpp_bridge_origins WHERE chat = 'dm:idle'`) != 0 {
		t.Fatal("echo-marker cleanup did not preserve active conversation state")
	}
}

func TestSQLOutboxAttemptFencingRejectsStaleWorker(t *testing.T) {
	ctx := context.Background()
	s, _ := newSQLStore(t)
	now := time.Unix(1700000000, 0)
	job := testJob("fenced", acct, now)
	if err := s.Enqueue(ctx, job); err != nil {
		t.Fatal(err)
	}
	first, err := s.ClaimDue(ctx, acct, now, 1)
	if err != nil || len(first) != 1 || first[0].Attempts != 1 {
		t.Fatalf("first claim = %+v, err=%v", first, err)
	}
	if _, err := s.Exec(ctx, `UPDATE mautrix_xmpp_outbox SET lease_until = $1 WHERE id = $2`,
		timeToDB(now.Add(-time.Second)), job.ID); err != nil {
		t.Fatal(err)
	}
	second, err := s.ClaimDue(ctx, acct, now, 1)
	if err != nil || len(second) != 1 || second[0].Attempts != 2 {
		t.Fatalf("second claim = %+v, err=%v", second, err)
	}
	if err := s.Complete(ctx, job.ID, first[0].Attempts, "stale"); !errors.Is(err, reliability.ErrJobFinished) {
		t.Fatalf("stale completion error = %v, want ErrJobFinished", err)
	}
	got, err := s.Get(ctx, job.ID)
	if err != nil || got.State != reliability.JobSending || got.Attempts != 2 {
		t.Fatalf("job after stale completion = %+v, err=%v", got, err)
	}
	if err := s.Complete(ctx, job.ID, second[0].Attempts, "current"); err != nil {
		t.Fatal(err)
	}
}

func TestSQLBlockStatesPersistAndCleanup(t *testing.T) {
	ctx := context.Background()
	s, _ := newSQLStore(t)
	peer := identity.MustParseJID("Peer@Example.org")
	full := identity.MustParseJID("domain@example.net/resource")
	if err := s.PutBlockState(ctx, acct, blocking.Entry{JID: peer, Blocked: true}); err != nil {
		t.Fatal(err)
	}
	if err := s.PutBlockState(ctx, acct, blocking.Entry{JID: full, Blocked: true, Dirty: true}); err != nil {
		t.Fatal(err)
	}
	if err := s.PutBlockState(ctx, other, blocking.Entry{JID: peer, Blocked: true}); err != nil {
		t.Fatal(err)
	}
	if err := s.PutBlockState(ctx, acct, blocking.Entry{JID: peer}); err == nil {
		t.Fatal("clean unblocked block state was persisted")
	}
	entries, err := s.ListBlockStates(ctx, acct)
	if err != nil || len(entries) != 2 {
		t.Fatalf("block states = %#v, %v", entries, err)
	}
	if entries[0].JID.String() != full.String() || entries[1].JID.String() != peer.String() {
		t.Fatalf("block state ordering = %#v", entries)
	}
	if err := s.PutBlockState(ctx, acct, blocking.Entry{JID: full, Blocked: false, Dirty: true}); err != nil {
		t.Fatal(err)
	}
	if err := s.DeleteBlockState(ctx, acct, peer); err != nil {
		t.Fatal(err)
	}
	if err := s.DeleteBlockState(ctx, acct, peer); err != nil {
		t.Fatalf("block delete is not idempotent: %v", err)
	}
	entries, err = s.ListBlockStates(ctx, acct)
	if err != nil || len(entries) != 1 || entries[0].JID.String() != full.String() || entries[0].Blocked || !entries[0].Dirty {
		t.Fatalf("updated block states = %#v, %v", entries, err)
	}
	if entries, err := s.ListBlockStates(ctx, other); err != nil || len(entries) != 1 {
		t.Fatalf("other account block states = %#v, %v", entries, err)
	}
	if err := s.DeleteAccountData(ctx, acct); err != nil {
		t.Fatal(err)
	}
	if entries, err := s.ListBlockStates(ctx, acct); err != nil || len(entries) != 0 {
		t.Fatalf("block states survived account cleanup: %#v, %v", entries, err)
	}
	if entries, err := s.ListBlockStates(ctx, other); err != nil || len(entries) != 1 {
		t.Fatalf("account cleanup removed another account's block: %#v, %v", entries, err)
	}
}

func TestSQLMarkUncertainIsAttemptScopedAndIdempotent(t *testing.T) {
	ctx := context.Background()
	s, _ := newSQLStore(t)
	now := time.Unix(2000, 0).UTC()
	job := testJob("uncertain-job", acct, now)
	if err := s.Enqueue(ctx, job); err != nil {
		t.Fatal(err)
	}
	claimed, err := s.ClaimDue(ctx, acct, now, 1)
	if err != nil || len(claimed) != 1 {
		t.Fatalf("claim = %#v, %v", claimed, err)
	}
	attempt := claimed[0].Attempts
	if err := s.MarkUncertain(ctx, job.ID, attempt+1, "wrong attempt"); !errors.Is(err, reliability.ErrJobFinished) {
		t.Fatalf("wrong-attempt uncertain error = %v", err)
	}
	if err := s.MarkUncertain(ctx, job.ID, attempt, "acknowledgement failed"); err != nil {
		t.Fatal(err)
	}
	if err := s.MarkUncertain(ctx, job.ID, attempt, "acknowledgement failed"); err != nil {
		t.Fatalf("idempotent uncertain update: %v", err)
	}
	got, err := s.Get(ctx, job.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.State != reliability.JobUncertain || got.LastError != "acknowledgement failed" || len(got.Payload) != 0 {
		t.Fatalf("uncertain job = %#v", got)
	}
	if err := s.Complete(ctx, job.ID, attempt, "late receipt"); !errors.Is(err, reliability.ErrJobFinished) {
		t.Fatalf("completed uncertain job: %v", err)
	}
}

func TestCapabilitiesLoadFiltersExpiredAndCorruptRows(t *testing.T) {
	ctx := context.Background()
	s, _ := newSQLStore(t)
	now := time.Now().UTC()
	fresh := capabilities.Set{
		Entity: "room@conference.example.org", Features: []capabilities.Feature{capabilities.MUC, capabilities.MAM},
		Source: "disco", Observed: now, ExpiresAt: now.Add(time.Hour),
	}
	if err := s.SaveCapabilities(ctx, acct, fresh); err != nil {
		t.Fatal(err)
	}
	if err := s.SaveCapabilities(ctx, acct, capabilities.Set{
		Entity: "expired@example.org", ExpiresAt: now.Add(-time.Hour),
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Database.Exec(ctx, `INSERT INTO mautrix_xmpp_caps (account, entity, snapshot, expires_at)
		VALUES ($1, $2, $3, $4)`, acct.String(), "corrupt@example.org", "{not-json", timeToDB(now.Add(time.Hour))); err != nil {
		t.Fatal(err)
	}
	if err := s.SaveCapabilities(ctx, other, fresh); err != nil {
		t.Fatal(err)
	}
	loaded, err := s.LoadCapabilities(ctx, acct)
	if err != nil || len(loaded) != 1 || loaded[0].Entity != fresh.Entity || !loaded[0].Has(capabilities.MUC) {
		t.Fatalf("loaded capabilities = %#v, %v", loaded, err)
	}
}
