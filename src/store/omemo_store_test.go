package store

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/omemo"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/reliability"
)

func TestSQLOMEMOAccountLifecycleAndNoticeState(t *testing.T) {
	ctx := context.Background()
	s, _ := newSQLStore(t)
	rec := omemo.StoredAccount{
		Account: acct.String(), Desired: omemo.DesiredEnabled, Status: omemo.StatusPending,
		Notice: omemo.NoticeNone, UpdatedAt: time.Now().UTC(),
	}
	rev, err := s.CreateOMEMOAccount(ctx, rec)
	if err != nil || rev != 1 {
		t.Fatalf("create: rev=%d err=%v", rev, err)
	}
	if _, err := s.CreateOMEMOAccount(ctx, rec); !errors.Is(err, omemo.ErrStoreConflict) {
		t.Fatalf("duplicate create err = %v", err)
	}
	loaded, err := s.LoadOMEMOAccount(ctx, acct)
	if err != nil || loaded == nil || loaded.Revision != 1 || loaded.Desired != omemo.DesiredEnabled {
		t.Fatalf("load = %+v err=%v", loaded, err)
	}
	otherRec := rec
	otherRec.Account = other.String()
	if _, err := s.CreateOMEMOAccount(ctx, otherRec); err != nil {
		t.Fatal(err)
	}
	listed, err := s.ListOMEMOAccounts(ctx)
	if err != nil || len(listed) != 2 || listed[0].Account != acct.String() || listed[1].Account != other.String() {
		t.Fatalf("listed OMEMO accounts = %+v err=%v", listed, err)
	}
	loaded.Status = omemo.StatusDisabled
	loaded.Reason = omemo.ReasonUnsupported
	loaded.Generation = 1
	loaded.Notice = omemo.NoticePending
	loaded.Sealed = "sealed-v1"
	rev, err = s.SaveOMEMOAccount(ctx, *loaded, 1)
	if err != nil || rev != 2 {
		t.Fatalf("save: rev=%d err=%v", rev, err)
	}
	if _, err := s.SaveOMEMOAccount(ctx, *loaded, 1); !errors.Is(err, omemo.ErrStoreConflict) {
		t.Fatalf("stale save err = %v", err)
	}
	if err := s.SetOMEMONoticeState(ctx, acct, 1, omemo.NoticeSent); err != nil {
		t.Fatal(err)
	}
	// Saving the same generation must not overwrite the independent notice state.
	loaded.Revision = rev
	loaded.Detail = "updated detail"
	loaded.Notice = omemo.NoticeNone
	rev, err = s.SaveOMEMOAccount(ctx, *loaded, rev)
	if err != nil {
		t.Fatal(err)
	}
	loaded, _ = s.LoadOMEMOAccount(ctx, acct)
	if loaded.Notice != omemo.NoticeSent || loaded.Detail != "updated detail" || loaded.Sealed != "sealed-v1" {
		t.Fatalf("notice overwritten or state lost: %+v", loaded)
	}
	// A new generation may set a new pending notice.
	loaded.Revision = rev
	loaded.Generation = 2
	loaded.Notice = omemo.NoticePending
	if _, err := s.SaveOMEMOAccount(ctx, *loaded, rev); err != nil {
		t.Fatal(err)
	}
	loaded, _ = s.LoadOMEMOAccount(ctx, acct)
	if loaded.Notice != omemo.NoticePending || loaded.Generation != 2 {
		t.Fatalf("new generation notice not stored: %+v", loaded)
	}
}

func TestSQLOMEMOAtomicPreparedAndInbox(t *testing.T) {
	ctx := context.Background()
	s, _ := newSQLStore(t)
	rec := omemo.StoredAccount{Account: acct.String(), Desired: omemo.DesiredEnabled, Status: omemo.StatusActive, UpdatedAt: time.Now().UTC()}
	rev, err := s.CreateOMEMOAccount(ctx, rec)
	if err != nil {
		t.Fatal(err)
	}
	// A stale revision must roll back both account and prepared updates.
	if _, err := s.SaveOMEMOAccountWithPrepared(ctx, rec, rev+99, "job1", []byte(`{"x":1}`)); !errors.Is(err, omemo.ErrStoreConflict) {
		t.Fatalf("stale prepared save err = %v", err)
	}
	if raw, _ := s.LoadOMEMOPrepared(ctx, "job1"); raw != nil {
		t.Fatal("prepared payload committed despite revision conflict")
	}
	rec.Revision = rev
	rec.Sealed = "state-1"
	rev, err = s.SaveOMEMOAccountWithPrepared(ctx, rec, rec.Revision, "job1", []byte(`{"x":2}`))
	if err != nil || rev != 2 {
		t.Fatalf("prepared save rev=%d err=%v", rev, err)
	}
	if raw, err := s.LoadOMEMOPrepared(ctx, "job1"); err != nil || string(raw) != `{"x":2}` {
		t.Fatalf("prepared = %q err=%v", raw, err)
	}
	if err := s.DeleteOMEMOPrepared(ctx, "job1"); err != nil {
		t.Fatal(err)
	}
	if raw, _ := s.LoadOMEMOPrepared(ctx, "job1"); raw != nil {
		t.Fatal("prepared payload not deleted")
	}

	now := time.Now().UTC()
	item := reliability.InboxItem{
		ID: "inb1", Account: acct, Portal: "dm:peer@example.org", Payload: []byte(`{"body":"decrypted"}`),
		NextAttempt: now, CreatedAt: now,
	}
	rec.Revision = rev
	rec.Sealed = "state-2"
	rev, inserted, err := s.SaveOMEMOAccountWithInbox(ctx, rec, rec.Revision, item)
	if err != nil || !inserted || rev != 3 {
		t.Fatalf("inbox save rev=%d inserted=%v err=%v", rev, inserted, err)
	}
	loaded, _ := s.LoadOMEMOAccount(ctx, acct)
	if loaded.Sealed != "state-2" || loaded.Revision != 3 {
		t.Fatalf("state not committed with inbox: %+v", loaded)
	}
	rec.Revision = rev
	rec.Sealed = "state-3"
	rev, inserted, err = s.SaveOMEMOAccountWithInbox(ctx, rec, rec.Revision, item)
	if err != nil || inserted || rev != 4 {
		t.Fatalf("duplicate inbox rev=%d inserted=%v err=%v", rev, inserted, err)
	}
	// Stale account state must not insert the inbox row.
	rec.Revision = rev
	item2 := item
	item2.ID = "inb2"
	if _, _, err := s.SaveOMEMOAccountWithInbox(ctx, rec, rev-1, item2); !errors.Is(err, omemo.ErrStoreConflict) {
		t.Fatalf("stale inbox save err = %v", err)
	}
	items, err := s.ListInboxDue(ctx, acct, now.Add(time.Second), 10)
	if err != nil || len(items) != 1 || items[0].ID != "inb1" {
		t.Fatalf("inbox after atomic tests = %+v err=%v", items, err)
	}
}

func TestSQLOMEMOScopedCleanupAndChatModes(t *testing.T) {
	ctx := context.Background()
	s, _ := newSQLStore(t)
	for _, j := range []identity.JID{acct, other} {
		if _, err := s.CreateOMEMOAccount(ctx, omemo.StoredAccount{Account: j.String(), Desired: omemo.DesiredEnabled, Status: omemo.StatusActive, UpdatedAt: time.Now().UTC()}); err != nil {
			t.Fatal(err)
		}
		if err := s.SetOMEMOChatMode(ctx, j, "dm:peer@example.org", omemo.ChatEncrypted); err != nil {
			t.Fatal(err)
		}
	}
	if mode, _ := s.GetOMEMOChatMode(ctx, acct, "dm:peer@example.org"); mode != omemo.ChatEncrypted {
		t.Fatalf("chat mode = %q", mode)
	}
	if err := s.SetOMEMOChatMode(ctx, acct, "dm:peer@example.org", omemo.ChatPlaintext); err != nil {
		t.Fatal(err)
	}
	if mode, _ := s.GetOMEMOChatMode(ctx, acct, "dm:peer@example.org"); mode != omemo.ChatPlaintext {
		t.Fatalf("plaintext chat mode = %q", mode)
	}
	if err := s.SetOMEMOChatMode(ctx, acct, "dm:peer@example.org", omemo.ChatEncrypted); err != nil {
		t.Fatal(err)
	}
	if err := s.SetOMEMOChatMode(ctx, acct, "dm:peer@example.org", "invalid"); err == nil {
		t.Fatal("invalid chat mode was accepted")
	}
	now := time.Now()
	job := testJob("job-portal", acct, now)
	job.Portal = "dm:peer@example.org"
	if err := s.Enqueue(ctx, job); err != nil {
		t.Fatal(err)
	}
	rec, _ := s.LoadOMEMOAccount(ctx, acct)
	rec.Revision = 1
	if _, err := s.SaveOMEMOAccountWithPrepared(ctx, *rec, 1, job.ID, []byte("prepared")); err != nil {
		t.Fatal(err)
	}
	// Deleting a portal removes its prepared payload and chat mode but keeps account-wide session state.
	if err := s.DeletePortalData(ctx, acct, job.Portal); err != nil {
		t.Fatal(err)
	}
	if raw, _ := s.LoadOMEMOPrepared(ctx, job.ID); raw != nil {
		t.Fatal("prepared send survived portal deletion")
	}
	if mode, _ := s.GetOMEMOChatMode(ctx, acct, job.Portal); mode != "" {
		t.Fatal("chat mode survived portal deletion")
	}
	if rec, _ := s.LoadOMEMOAccount(ctx, acct); rec == nil {
		t.Fatal("portal deletion removed account OMEMO state")
	}
	if mode, _ := s.GetOMEMOChatMode(ctx, other, job.Portal); mode != omemo.ChatEncrypted {
		t.Fatal("portal deletion affected another account")
	}
	// Account deletion removes all OMEMO rows only for that account.
	if err := s.DeleteAccountData(ctx, acct); err != nil {
		t.Fatal(err)
	}
	if rec, _ := s.LoadOMEMOAccount(ctx, acct); rec != nil {
		t.Fatal("account deletion left OMEMO state")
	}
	if rec, _ := s.LoadOMEMOAccount(ctx, other); rec == nil {
		t.Fatal("account deletion removed another account's OMEMO state")
	}
	if mode, _ := s.GetOMEMOChatMode(ctx, other, job.Portal); mode != omemo.ChatEncrypted {
		t.Fatal("account deletion removed another account's chat mode")
	}
}

func TestSQLOMEMOCleanupRemovesOrphanPrepared(t *testing.T) {
	ctx := context.Background()
	s, _ := newSQLStore(t)
	rec := omemo.StoredAccount{Account: acct.String(), Desired: omemo.DesiredEnabled, Status: omemo.StatusActive, UpdatedAt: time.Now().UTC()}
	rev, _ := s.CreateOMEMOAccount(ctx, rec)
	rec.Revision = rev
	if _, err := s.SaveOMEMOAccountWithPrepared(ctx, rec, rev, "orphan", []byte("x")); err != nil {
		t.Fatal(err)
	}
	if err := s.CleanupExpired(ctx, time.Now().Add(48*time.Hour)); err != nil {
		t.Fatal(err)
	}
	if raw, _ := s.LoadOMEMOPrepared(ctx, "orphan"); raw != nil {
		t.Fatal("orphan prepared payload was not cleaned up")
	}
}

func TestSQLOMEMOCleanupPreservesPreparedForActiveJob(t *testing.T) {
	ctx := context.Background()
	s, _ := newSQLStore(t)
	now := time.Now().UTC()
	rec := omemo.StoredAccount{Account: acct.String(), Desired: omemo.DesiredEnabled, Status: omemo.StatusActive, UpdatedAt: now}
	rev, err := s.CreateOMEMOAccount(ctx, rec)
	if err != nil {
		t.Fatal(err)
	}
	rec.Revision = rev
	job := testJob("prepared-active", acct, now.Add(8*24*time.Hour))
	if err := s.Enqueue(ctx, job); err != nil {
		t.Fatal(err)
	}
	if _, err := s.SaveOMEMOAccountWithPrepared(ctx, rec, rev, job.ID, []byte("exact-stanza")); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Exec(ctx, `UPDATE mautrix_xmpp_omemo_prepared SET created_at = $1 WHERE job_id = $2`,
		timeToDB(now.Add(-8*24*time.Hour)), job.ID); err != nil {
		t.Fatal(err)
	}
	if err := s.CleanupExpired(ctx, now.Add(8*24*time.Hour)); err != nil {
		t.Fatal(err)
	}
	if raw, err := s.LoadOMEMOPrepared(ctx, job.ID); err != nil || string(raw) != "exact-stanza" {
		t.Fatalf("active prepared stanza = %q, err=%v", raw, err)
	}
}

func TestSQLDeferredInboundLifecycleAndCleanup(t *testing.T) {
	ctx := context.Background()
	s, _ := newSQLStore(t)
	now := time.Now().UTC()
	item := reliability.DeferredInboundItem{
		ID: "def1", Account: acct, Portal: "dm:peer@example.org",
		Payload: []byte(`{"stanza":"encrypted"}`), CreatedAt: now,
	}
	inserted, err := s.PutDeferredInbound(ctx, item)
	if err != nil || !inserted {
		t.Fatalf("put deferred: inserted=%v err=%v", inserted, err)
	}
	if inserted, err := s.PutDeferredInbound(ctx, item); err != nil || inserted {
		t.Fatalf("duplicate deferred: inserted=%v err=%v", inserted, err)
	}
	item2 := item
	item2.ID = "def2"
	item2.Account = other
	item2.CreatedAt = now.Add(time.Second)
	if inserted, err := s.PutDeferredInbound(ctx, item2); err != nil || !inserted {
		t.Fatalf("put other deferred: inserted=%v err=%v", inserted, err)
	}
	items, err := s.ListDeferredInbound(ctx, acct, 10)
	if err != nil || len(items) != 1 || items[0].ID != "def1" || string(items[0].Payload) != `{"stanza":"encrypted"}` {
		t.Fatalf("deferred items = %+v err=%v", items, err)
	}
	if err := s.DeletePortalData(ctx, acct, item.Portal); err != nil {
		t.Fatal(err)
	}
	if items, _ := s.ListDeferredInbound(ctx, acct, 10); len(items) != 0 {
		t.Fatalf("portal cleanup left deferred items: %+v", items)
	}
	if items, _ := s.ListDeferredInbound(ctx, other, 10); len(items) != 1 {
		t.Fatalf("portal cleanup affected another account: %+v", items)
	}
	if err := s.DeleteAccountData(ctx, other); err != nil {
		t.Fatal(err)
	}
	if items, _ := s.ListDeferredInbound(ctx, other, 10); len(items) != 0 {
		t.Fatalf("account cleanup left deferred items: %+v", items)
	}
	old := item
	old.ID = "old"
	old.CreatedAt = now.Add(-31 * 24 * time.Hour)
	if inserted, err := s.PutDeferredInbound(ctx, old); err != nil || !inserted {
		t.Fatalf("put expired deferred: inserted=%v err=%v", inserted, err)
	}
	if err := s.CleanupExpired(ctx, now); err != nil {
		t.Fatal(err)
	}
	if items, _ := s.ListDeferredInbound(ctx, acct, 10); len(items) != 1 || items[0].ID != "old" {
		t.Fatalf("active deferred item was removed by age cleanup: %+v", items)
	}
	if err := s.DeleteDeferredInbound(ctx, "old"); err != nil {
		t.Fatal(err)
	}
	if items, _ := s.ListDeferredInbound(ctx, acct, 10); len(items) != 0 {
		t.Fatalf("direct deferred delete left items: %+v", items)
	}
	// Deleting an empty or missing ID is a no-op.
	if err := s.DeleteDeferredInbound(ctx, ""); err != nil {
		t.Fatal(err)
	}
	if err := s.DeleteDeferredInbound(ctx, "missing"); err != nil {
		t.Fatal(err)
	}
}
