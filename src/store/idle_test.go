package store

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"go.mau.fi/util/dbutil"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/contacts"
)

type countingDBLogger struct {
	dbutil.DatabaseLogger
	mu      sync.Mutex
	methods map[string]int
}

func newCountingDBLogger() *countingDBLogger {
	return &countingDBLogger{
		DatabaseLogger: dbutil.ZeroLogger(zerolog.Nop()),
		methods:        make(map[string]int),
	}
}

func (l *countingDBLogger) QueryTiming(_ context.Context, method, _ string, _ []any, _ int, _ time.Duration, _ error) {
	l.mu.Lock()
	l.methods[method]++
	l.mu.Unlock()
}

func (l *countingDBLogger) count(method string) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.methods[method]
}

func (l *countingDBLogger) reset() {
	l.mu.Lock()
	clear(l.methods)
	l.mu.Unlock()
}

func newLoggedSQLStore(t *testing.T, logger *countingDBLogger) *SQLStore {
	t.Helper()
	db := openTestDB(t)
	db.Log = logger
	s := New(db, zerolog.Nop())
	if err := s.Upgrade(context.Background()); err != nil {
		t.Fatal(err)
	}
	logger.reset()
	return s
}

func TestSQLIdleClaimsDoNotOpenWriteTransactions(t *testing.T) {
	ctx := context.Background()
	logger := newCountingDBLogger()
	s := newLoggedSQLStore(t, logger)
	now := time.Unix(1000, 0).UTC()

	if jobs, err := s.ClaimDue(ctx, acct, now, 10); err != nil || len(jobs) != 0 {
		t.Fatalf("empty outbox claim = %#v, %v", jobs, err)
	}
	if jobs, err := s.ClaimCleanupJobs(ctx, now, 4); err != nil || len(jobs) != 0 {
		t.Fatalf("empty cleanup claim = %#v, %v", jobs, err)
	}
	if begins := logger.count("Begin"); begins != 0 {
		t.Fatalf("empty claims opened %d transactions", begins)
	}

	if err := s.Enqueue(ctx, testJob("due-job", acct, now)); err != nil {
		t.Fatal(err)
	}
	if jobs, err := s.ClaimDue(ctx, acct, now, 10); err != nil || len(jobs) != 1 {
		t.Fatalf("due outbox claim = %#v, %v", jobs, err)
	}
	if begins := logger.count("Begin"); begins == 0 {
		t.Fatal("claiming a due job did not open the required transaction")
	}
	logger.reset()
	if jobs, err := s.ClaimDue(ctx, acct, now, 10); err != nil || len(jobs) != 0 {
		t.Fatalf("leased outbox claim = %#v, %v", jobs, err)
	}
	if begins := logger.count("Begin"); begins != 0 {
		t.Fatalf("checking leased outbox job opened %d transactions", begins)
	}
	if err := s.EnqueueCleanupJob(ctx, CleanupJob{ID: "cleanup-1", LoginID: "login", Payload: []byte(`{}`)}); err != nil {
		t.Fatal(err)
	}
	if jobs, err := s.ClaimCleanupJobs(ctx, time.Now().UTC(), 4); err != nil || len(jobs) != 1 || jobs[0].ID != "cleanup-1" {
		t.Fatalf("due cleanup claim = %#v, %v", jobs, err)
	}
}

func TestSQLNoOpLifecycleWritesAreSkipped(t *testing.T) {
	ctx := context.Background()
	logger := newCountingDBLogger()
	s := newLoggedSQLStore(t, logger)
	if err := s.EnsureSpace(ctx, "login", "!space:test"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.MutateSpace(ctx, "login", "!space:test", func(st *SpaceState) {
		st.EverJoined = true
		st.Generation++
	}); err != nil {
		t.Fatal(err)
	}

	spaceUpdatedAt := func() int64 {
		t.Helper()
		var updated int64
		if err := s.QueryRow(ctx, `SELECT updated_at FROM mautrix_xmpp_spaces WHERE login_id = $1`, "login").Scan(&updated); err != nil {
			t.Fatal(err)
		}
		return updated
	}
	beforeSpace := spaceUpdatedAt()
	logger.reset()
	time.Sleep(time.Millisecond)
	if _, err := s.MutateSpace(ctx, "login", "!space:test", func(st *SpaceState) {
		// Deliberately make no change; reconciliation does this every 10s.
		_ = st
	}); err != nil {
		t.Fatal(err)
	}
	if got := spaceUpdatedAt(); got != beforeSpace {
		t.Fatalf("unchanged space mutation rewrote timestamp: before=%d after=%d", beforeSpace, got)
	}
	if execs := logger.count("Exec"); execs != 0 {
		t.Fatalf("unchanged space mutation executed %d writes", execs)
	}
	if _, err := s.MutateSpace(ctx, "login", "!newspace:test", func(st *SpaceState) {
		_ = st
	}); err != nil {
		t.Fatal(err)
	}
	st, err := s.GetSpace(ctx, "login")
	if err != nil || st == nil || st.RoomID != "!newspace:test" {
		t.Fatalf("space room change was not persisted: space=%+v err=%v", st, err)
	}
	if err := s.EnsureSpace(ctx, "login", "!space:test"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.MutateContact(ctx, acct, other, func(rec *contacts.Record) {
		*rec = contacts.NewFromRoster(other)
		rec.AppliedRosterItem("both", "", true)
	}); err != nil {
		t.Fatal(err)
	}
	logger.reset()
	if _, err := s.MutateContact(ctx, acct, other, func(rec *contacts.Record) {
		rec.AppliedRosterItem("both", "", true)
	}); err != nil {
		t.Fatal(err)
	}
	if execs := logger.count("Exec"); execs != 0 {
		t.Fatalf("unchanged contact mutation executed %d writes", execs)
	}
	if _, err := s.MutateContact(ctx, acct, other, func(rec *contacts.Record) {
		rec.Remove()
	}); err != nil {
		t.Fatal(err)
	}

	if err := s.SaveChannel(ctx, Channel{LoginID: "login", PortalID: "dm:peer@example.org"}); err != nil {
		t.Fatal(err)
	}
	channelUpdatedAt := func() int64 {
		t.Helper()
		var updated int64
		if err := s.QueryRow(ctx, `SELECT updated_at FROM mautrix_xmpp_channels WHERE login_id = $1 AND portal_id = $2`,
			"login", "dm:peer@example.org").Scan(&updated); err != nil {
			t.Fatal(err)
		}
		return updated
	}
	beforeChannel := channelUpdatedAt()
	time.Sleep(time.Millisecond)
	if err := s.SaveChannel(ctx, Channel{LoginID: "login", PortalID: "dm:peer@example.org"}); err != nil {
		t.Fatal(err)
	}
	if got := channelUpdatedAt(); got != beforeChannel {
		t.Fatalf("saving an existing channel rewrote timestamp: before=%d after=%d", beforeChannel, got)
	}
	if err := s.SetChannelInSpace(ctx, "login", "dm:peer@example.org", true); err != nil {
		t.Fatal(err)
	}
	beforeMembership := channelUpdatedAt()
	time.Sleep(time.Millisecond)
	if err := s.SetChannelInSpace(ctx, "login", "dm:peer@example.org", true); err != nil {
		t.Fatal(err)
	}
	if got := channelUpdatedAt(); got != beforeMembership {
		t.Fatalf("unchanged channel membership rewrote timestamp: before=%d after=%d", beforeMembership, got)
	}
	if err := s.SetChannelInSpace(ctx, "login", "dm:peer@example.org", false); err != nil {
		t.Fatal(err)
	}
	if got := channelUpdatedAt(); got == beforeMembership {
		t.Fatal("changed channel membership did not update timestamp")
	}
}
