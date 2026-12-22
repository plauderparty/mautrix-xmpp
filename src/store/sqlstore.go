// Package store implements the engine's persistence contract on the bridge's
// SQL database. It deliberately uses portable SQL and the database handle
// owned by bridgev2 rather than opening a second connection pool.
package store

import (
	"context"
	"database/sql"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/rs/zerolog"
	"go.mau.fi/util/dbutil"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/blocking"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/capabilities"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/reliability"
	_ "github.com/mautrix-xmpp/mautrix-xmpp/src/internal/logsafe"
)

//go:embed schema.sql schema_v2.sql schema_v3.sql schema_v4.sql schema_v5.sql schema_v6.sql
var schemaFS embed.FS

var upgradeTable = dbutil.BuildUpgradeTable().
	WithFS(schemaFS).
	Finish()

// seenStorageKey maps an internal deduplication key to a bounded UTF-8 string
// safe for PostgreSQL TEXT columns. Internal keys may contain NUL separators,
// which PostgreSQL rejects even though SQLite accepts them.
func seenStorageKey(key string) string {
	return "seen_v1_" + identity.StableID("mautrix-xmpp-seen", key)
}

func seenStorageKeys(keys []string) []string {
	stored := make([]string, len(keys))
	for i, key := range keys {
		stored[i] = seenStorageKey(key)
	}
	return stored
}

// SQLStore embeds the connector's child database so Upgrade manages its own
// schema version without touching the bridgev2 version table.
type SQLStore struct {
	*dbutil.Database
}

var (
	_ reliability.EchoOutbox           = (*SQLStore)(nil)
	_ reliability.ScopedDeduper        = (*SQLStore)(nil)
	_ reliability.DeferredInboundStore = (*SQLStore)(nil)
	_ reliability.PortalCleanup        = (*SQLStore)(nil)
	_ reliability.AccountCleanup       = (*SQLStore)(nil)
	_ reliability.ExpiredCleanup       = (*SQLStore)(nil)
)

func New(db *dbutil.Database, log zerolog.Logger) *SQLStore {
	db = db.Child("mautrix_xmpp_version", upgradeTable, dbutil.ZeroLogger(log))
	return &SQLStore{Database: db}
}

func timeToDB(t time.Time) int64 {
	if t.IsZero() {
		return 0
	}
	return t.UTC().UnixNano()
}

func timeFromDB(v int64) time.Time {
	if v == 0 {
		return time.Time{}
	}
	return time.Unix(0, v).UTC()
}

func (s *SQLStore) Enqueue(ctx context.Context, job reliability.Job) error {
	if err := job.Validate(); err != nil {
		return err
	}
	_, err := s.Exec(ctx, `INSERT INTO mautrix_xmpp_outbox
		(id, account, kind, dedup_key, portal, payload, state, attempts, next_attempt, lease_until, last_error, receipt, created_at, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)
		ON CONFLICT (id) DO NOTHING`,
		job.ID, job.Account.Bare().String(), job.Kind, job.DedupKey, job.Portal, string(job.Payload), string(job.State), job.Attempts,
		timeToDB(job.NextAttempt), timeToDB(job.LeaseUntil), job.LastError, job.Receipt, timeToDB(job.CreatedAt), timeToDB(job.UpdatedAt))
	if err != nil {
		return fmt.Errorf("enqueue outbox job: %w", err)
	}
	return nil
}

// EnqueueWithEcho writes the outbox job and its bridge-origin marker in one
// transaction. Both rows are idempotent, so a caller retry after an ambiguous
// commit is safe.
func (s *SQLStore) EnqueueWithEcho(ctx context.Context, job reliability.Job, account identity.JID, chat, originID string) error {
	if err := job.Validate(); err != nil {
		return err
	}
	if account.IsZero() || chat == "" || originID == "" {
		return errors.New("outbox echo requires account, chat and origin ID")
	}
	if !account.Bare().EqualBare(job.Account) || chat != job.Portal {
		return errors.New("outbox echo marker does not match job account and portal")
	}
	err := s.DoTxn(ctx, nil, func(ctx context.Context) error {
		if _, err := s.Exec(ctx, `INSERT INTO mautrix_xmpp_outbox
			(id, account, kind, dedup_key, portal, payload, state, attempts, next_attempt, lease_until, last_error, receipt, created_at, updated_at)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)
			ON CONFLICT (id) DO NOTHING`,
			job.ID, job.Account.Bare().String(), job.Kind, job.DedupKey, job.Portal, string(job.Payload), string(job.State), job.Attempts,
			timeToDB(job.NextAttempt), timeToDB(job.LeaseUntil), job.LastError, job.Receipt, timeToDB(job.CreatedAt), timeToDB(job.UpdatedAt)); err != nil {
			return fmt.Errorf("insert outbox job: %w", err)
		}
		if _, err := s.Exec(ctx, `INSERT INTO mautrix_xmpp_bridge_origins (account, chat, origin_id, created_at)
			VALUES ($1, $2, $3, $4) ON CONFLICT (account, chat, origin_id) DO NOTHING`,
			account.Bare().String(), chat, originID, timeToDB(time.Now())); err != nil {
			return fmt.Errorf("insert bridge origin marker: %w", err)
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("enqueue outbox job with echo marker: %w", err)
	}
	return nil
}

type rowScanner interface {
	Scan(dest ...any) error
}

const outboxColumns = `id, account, kind, dedup_key, portal, payload, state, attempts, next_attempt, lease_until, last_error, receipt, created_at, updated_at, requeued_at`

func scanJob(row rowScanner) (reliability.Job, error) {
	var job reliability.Job
	var account, payload, state, portal string
	var next, lease, created, updated, requeued int64
	err := row.Scan(&job.ID, &account, &job.Kind, &job.DedupKey, &portal, &payload, &state, &job.Attempts,
		&next, &lease, &job.LastError, &job.Receipt, &created, &updated, &requeued)
	if err != nil {
		return job, err
	}
	job.Account, err = identity.ParseJID(account)
	if err != nil {
		return job, fmt.Errorf("outbox job has invalid account: %w", err)
	}
	job.Portal = portal
	job.Payload = []byte(payload)
	job.State = reliability.JobState(state)
	job.NextAttempt, job.LeaseUntil = timeFromDB(next), timeFromDB(lease)
	job.CreatedAt, job.UpdatedAt = timeFromDB(created), timeFromDB(updated)
	job.RequeuedAt = timeFromDB(requeued)
	return job, nil
}

const outboxClaimPredicate = `FROM mautrix_xmpp_outbox j
	WHERE j.account = $1 AND j.state IN ('queued', 'sending')
	  AND NOT EXISTS (
		SELECT 1 FROM mautrix_xmpp_outbox older
		WHERE older.account = j.account AND older.portal = j.portal
		  AND older.state IN ('queued', 'sending')
		  AND (older.created_at < j.created_at OR (older.created_at = j.created_at AND older.id < j.id))
	  )
	  AND ((j.state = 'queued' AND j.next_attempt <= $2) OR (j.state = 'sending' AND j.lease_until <= $3))`

func (s *SQLStore) ClaimDue(ctx context.Context, account identity.JID, now time.Time, limit int) ([]reliability.Job, error) {
	if limit <= 0 {
		return nil, nil
	}
	nowNanos := timeToDB(now)
	leaseUntil := timeToDB(now.Add(reliability.ClaimDuration))
	// Avoid opening a write transaction for every empty poll. The preflight
	// query is read-only; a row appearing after it is picked up by the next
	// poll, while the transactional query below remains the atomic authority.
	var one int
	err := s.QueryRow(ctx, `SELECT 1 `+outboxClaimPredicate+` LIMIT 1`,
		account.Bare().String(), nowNanos, nowNanos).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	} else if err != nil {
		return nil, fmt.Errorf("check due outbox jobs: %w", err)
	}
	var claimed []reliability.Job
	err = s.DoTxn(ctx, nil, func(ctx context.Context) error {
		// Only the oldest unfinished job of a portal may be claimed. This keeps
		// per-portal order even when that job is waiting for a retry: a later
		// message must not overtake it.
		query := `SELECT ` + outboxColumns + ` ` + outboxClaimPredicate + `
			ORDER BY j.created_at, j.id LIMIT $4`
		if s.Dialect == dbutil.Postgres {
			query += ` FOR UPDATE SKIP LOCKED`
		}
		rows, err := s.Query(ctx, query, account.Bare().String(), nowNanos, nowNanos, limit)
		if err != nil {
			return err
		}
		var candidates []reliability.Job
		for rows.Next() {
			job, err := scanJob(rows)
			if err != nil {
				_ = rows.Close()
				return fmt.Errorf("scan due outbox job: %w", err)
			}
			candidates = append(candidates, job)
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			return err
		}
		_ = rows.Close()
		for _, job := range candidates {
			res, err := s.Exec(ctx, `UPDATE mautrix_xmpp_outbox
				SET state = 'sending', attempts = attempts + 1, lease_until = $1, updated_at = $2
				WHERE id = $3 AND ((state = 'queued' AND next_attempt <= $4) OR (state = 'sending' AND lease_until <= $5))`,
				leaseUntil, nowNanos, job.ID, nowNanos, nowNanos)
			if err != nil {
				return err
			}
			affected, err := res.RowsAffected()
			if err != nil {
				return err
			}
			if affected != 1 {
				continue
			}
			job.State = reliability.JobSending
			job.Attempts++
			job.LeaseUntil = timeFromDB(leaseUntil)
			job.UpdatedAt = timeFromDB(nowNanos)
			claimed = append(claimed, job)
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("claim outbox jobs: %w", err)
	}
	return claimed, nil
}

// AbandonUnfinished quarantines initial sends left by another process. A new
// process cannot complete bridgev2's in-memory pending entry for them, and
// sending without that entry would create an unmapped remote message.
func (s *SQLStore) AbandonUnfinished(ctx context.Context, account identity.JID, cause string) ([]reliability.Job, error) {
	var abandoned []reliability.Job
	err := s.DoTxn(ctx, nil, func(ctx context.Context) error {
		rows, err := s.Query(ctx, `SELECT `+outboxColumns+` FROM mautrix_xmpp_outbox
			WHERE account = $1 AND state IN ('queued', 'sending') ORDER BY created_at, id`, account.Bare().String())
		if err != nil {
			return err
		}
		for rows.Next() {
			job, err := scanJob(rows)
			if err != nil {
				_ = rows.Close()
				return fmt.Errorf("scan unfinished outbox job: %w", err)
			}
			abandoned = append(abandoned, job)
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			return err
		}
		_ = rows.Close()
		now := timeToDB(time.Now())
		if _, err := s.Exec(ctx, `UPDATE mautrix_xmpp_outbox
			SET state = 'abandoned', payload = '', last_error = $1, lease_until = 0, updated_at = $2
			WHERE account = $3 AND state IN ('queued', 'sending')`, cause, now, account.Bare().String()); err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("abandon unfinished outbox jobs: %w", err)
	}
	return abandoned, nil
}

// MarkUncertain terminates a job that was written without an acknowledgement.
// Retrying it automatically could duplicate the stanza.
func (s *SQLStore) MarkUncertain(ctx context.Context, id string, attempt int, cause string) error {
	res, err := s.Exec(ctx, `UPDATE mautrix_xmpp_outbox
		SET state = 'uncertain', payload = '', last_error = $1, lease_until = 0, updated_at = $2
		WHERE id = $3 AND state = 'sending' AND attempts = $4`,
		cause, timeToDB(time.Now()), id, attempt)
	if err != nil {
		return fmt.Errorf("mark outbox job uncertain: %w", err)
	}
	if n, err := res.RowsAffected(); err != nil {
		return fmt.Errorf("check uncertain outbox job: %w", err)
	} else if n == 1 {
		return nil
	}
	job, err := s.Get(ctx, id)
	if err != nil {
		return err
	}
	if job.State == reliability.JobUncertain && job.Attempts == attempt {
		return nil
	}
	return reliability.ErrJobFinished
}

func (s *SQLStore) Complete(ctx context.Context, id string, attempt int, receipt string) error {
	res, err := s.Exec(ctx, `UPDATE mautrix_xmpp_outbox
		SET state = 'sent', payload = '', receipt = $1, last_error = '', lease_until = 0, updated_at = $2
		WHERE id = $3 AND state = 'sending' AND attempts = $4`,
		receipt, timeToDB(time.Now()), id, attempt)
	if err != nil {
		return fmt.Errorf("complete outbox job: %w", err)
	}
	if n, err := res.RowsAffected(); err != nil {
		return fmt.Errorf("check completed outbox job: %w", err)
	} else if n == 1 {
		return nil
	}
	job, err := s.Get(ctx, id)
	if err != nil {
		return err
	}
	if job.State == reliability.JobSent && job.Attempts == attempt {
		return nil
	}
	return reliability.ErrJobFinished
}

func (s *SQLStore) Retry(ctx context.Context, id string, attempt int, at time.Time, cause string) error {
	res, err := s.Exec(ctx, `UPDATE mautrix_xmpp_outbox
		SET state = 'queued', next_attempt = $1, lease_until = 0, last_error = $2, updated_at = $3
		WHERE id = $4 AND state = 'sending' AND attempts = $5`,
		timeToDB(at), cause, timeToDB(time.Now()), id, attempt)
	if err != nil {
		return fmt.Errorf("retry outbox job: %w", err)
	}
	if n, err := res.RowsAffected(); err != nil {
		return fmt.Errorf("check retried outbox job: %w", err)
	} else if n == 1 {
		return nil
	}
	job, err := s.Get(ctx, id)
	if err != nil {
		return err
	}
	if job.State == reliability.JobQueued && job.Attempts == attempt {
		return nil
	}
	return reliability.ErrJobFinished
}

func (s *SQLStore) DeadLetter(ctx context.Context, id string, attempt int, cause string) error {
	res, err := s.Exec(ctx, `UPDATE mautrix_xmpp_outbox
		SET state = 'dead', payload = '', last_error = $1, lease_until = 0, updated_at = $2
		WHERE id = $3 AND state IN ('queued', 'sending') AND attempts = $4`,
		cause, timeToDB(time.Now()), id, attempt)
	if err != nil {
		return fmt.Errorf("dead-letter outbox job: %w", err)
	}
	if n, err := res.RowsAffected(); err != nil {
		return fmt.Errorf("check dead-lettered outbox job: %w", err)
	} else if n == 1 {
		return nil
	}
	job, err := s.Get(ctx, id)
	if err != nil {
		return err
	}
	if job.State == reliability.JobDead && job.Attempts == attempt {
		return nil
	}
	return reliability.ErrJobFinished
}

// Block parks a claimed job awaiting an explicit user decision while keeping
// its payload durable for a later replay.
func (s *SQLStore) Block(ctx context.Context, id string, attempt int, cause string) error {
	res, err := s.Exec(ctx, `UPDATE mautrix_xmpp_outbox
		SET state = 'blocked', last_error = $1, lease_until = 0, updated_at = $2
		WHERE id = $3 AND state IN ('queued', 'sending') AND attempts = $4`,
		cause, timeToDB(time.Now()), id, attempt)
	if err != nil {
		return fmt.Errorf("block outbox job: %w", err)
	}
	if n, err := res.RowsAffected(); err != nil {
		return fmt.Errorf("check blocked outbox job: %w", err)
	} else if n == 1 {
		return nil
	}
	job, err := s.Get(ctx, id)
	if err != nil {
		return err
	}
	if job.State == reliability.JobBlocked && job.Attempts == attempt {
		return nil
	}
	return reliability.ErrJobFinished
}

// ListBlocked returns blocked jobs for one portal in creation order.
func (s *SQLStore) ListBlocked(ctx context.Context, account identity.JID, portal string) ([]reliability.Job, error) {
	rows, err := s.Query(ctx, `SELECT `+outboxColumns+` FROM mautrix_xmpp_outbox
		WHERE account = $1 AND portal = $2 AND state = 'blocked' ORDER BY created_at, id`,
		account.Bare().String(), portal)
	if err != nil {
		return nil, fmt.Errorf("list blocked outbox jobs: %w", err)
	}
	defer rows.Close()
	var out []reliability.Job
	for rows.Next() {
		job, err := scanJob(rows)
		if err != nil {
			return nil, fmt.Errorf("scan blocked outbox job: %w", err)
		}
		out = append(out, job)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate blocked outbox jobs: %w", err)
	}
	return out, nil
}

// RequeueBlocked makes a parked job claimable while preserving its payload.
func (s *SQLStore) RequeueBlocked(ctx context.Context, id string, at time.Time) error {
	res, err := s.Exec(ctx, `UPDATE mautrix_xmpp_outbox
		SET state = 'queued', attempts = 0, next_attempt = $1, last_error = '', lease_until = 0,
			requeued_at = $1, updated_at = $2
		WHERE id = $3 AND state = 'blocked'`, timeToDB(at), timeToDB(time.Now()), id)
	if err != nil {
		return fmt.Errorf("requeue blocked outbox job: %w", err)
	}
	if n, err := res.RowsAffected(); err != nil {
		return fmt.Errorf("check requeued outbox job: %w", err)
	} else if n == 1 {
		return nil
	}
	job, err := s.Get(ctx, id)
	if err != nil {
		return err
	}
	if job.State == reliability.JobQueued {
		return nil
	}
	return reliability.ErrJobFinished
}

// DiscardBlocked terminates a parked job and clears its payload.
func (s *SQLStore) DiscardBlocked(ctx context.Context, id string, cause string) error {
	res, err := s.Exec(ctx, `UPDATE mautrix_xmpp_outbox
		SET state = 'dead', payload = '', last_error = $1, lease_until = 0, updated_at = $2
		WHERE id = $3 AND state = 'blocked'`, cause, timeToDB(time.Now()), id)
	if err != nil {
		return fmt.Errorf("discard blocked outbox job: %w", err)
	}
	if n, err := res.RowsAffected(); err != nil {
		return fmt.Errorf("check discarded outbox job: %w", err)
	} else if n == 1 {
		return nil
	}
	job, err := s.Get(ctx, id)
	if err != nil {
		return err
	}
	if job.State == reliability.JobDead {
		return nil
	}
	return reliability.ErrJobFinished
}

func (s *SQLStore) Get(ctx context.Context, id string) (reliability.Job, error) {
	row := s.QueryRow(ctx, `SELECT `+outboxColumns+` FROM mautrix_xmpp_outbox WHERE id = $1`, id)
	job, err := scanJob(row)
	if errors.Is(err, sql.ErrNoRows) {
		return job, reliability.ErrJobNotFound
	}
	return job, err
}

func uniqueNonEmpty(keys []string) []string {
	out := make([]string, 0, len(keys))
	seen := make(map[string]struct{}, len(keys))
	for _, key := range keys {
		if key == "" {
			continue
		}
		if _, ok := seen[key]; ok {
			continue
		}
		seen[key] = struct{}{}
		out = append(out, key)
	}
	return out
}

func placeholders(n int) string {
	if n <= 0 {
		return ""
	}
	var b strings.Builder
	for i := 1; i <= n; i++ {
		if i > 1 {
			b.WriteByte(',')
		}
		fmt.Fprintf(&b, "$%d", i)
	}
	return b.String()
}

func (s *SQLStore) Claim(ctx context.Context, keys []string, now time.Time) (bool, error) {
	return s.claim(ctx, "", "", keys, now)
}

func (s *SQLStore) ClaimScoped(ctx context.Context, account identity.JID, portal string, keys []string, now time.Time) (bool, error) {
	return s.claim(ctx, account.Bare().String(), portal, keys, now)
}

var errClaimAlreadyDelivered = errors.New("inbound identifier is already delivered")

func (s *SQLStore) claim(ctx context.Context, account, portal string, keys []string, now time.Time) (bool, error) {
	keys = seenStorageKeys(uniqueNonEmpty(keys))
	if len(keys) == 0 {
		return true, nil
	}
	args := make([]any, len(keys))
	for i, key := range keys {
		args[i] = key
	}
	var first bool
	err := s.DoTxn(ctx, nil, func(ctx context.Context) error {
		rows, err := s.Query(ctx, `SELECT state FROM mautrix_xmpp_seen WHERE dedup_key IN (`+placeholders(len(keys))+`)`, args...)
		if err != nil {
			return err
		}
		for rows.Next() {
			var state int
			if err := rows.Scan(&state); err != nil {
				_ = rows.Close()
				return err
			}
			if state == 2 {
				_ = rows.Close()
				first = false
				return nil
			}
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			return err
		}
		_ = rows.Close()
		nowNanos := timeToDB(now)
		for _, key := range keys {
			res, err := s.Exec(ctx, `INSERT INTO mautrix_xmpp_seen (dedup_key, state, updated_at, account, portal)
				VALUES ($1, 1, $2, $3, $4)
				ON CONFLICT (dedup_key) DO UPDATE SET
					state = 1, updated_at = excluded.updated_at, account = excluded.account, portal = excluded.portal
				WHERE mautrix_xmpp_seen.state <> 2`,
				key, nowNanos, account, portal)
			if err != nil {
				return err
			}
			// A concurrent Commit may have delivered this identifier after the
			// snapshot read. The conditional upsert then changes no row; abort
			// the transaction so no earlier key in this batch stays claimed.
			if affected, err := res.RowsAffected(); err != nil {
				return err
			} else if affected == 0 {
				return errClaimAlreadyDelivered
			}
		}
		first = true
		return nil
	})
	if errors.Is(err, errClaimAlreadyDelivered) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("claim inbound identifiers: %w", err)
	}
	return first, nil
}

func (s *SQLStore) Commit(ctx context.Context, keys []string) error {
	return s.commit(ctx, "", "", keys)
}

func (s *SQLStore) CommitScoped(ctx context.Context, account identity.JID, portal string, keys []string) error {
	return s.commit(ctx, account.Bare().String(), portal, keys)
}

func (s *SQLStore) commit(ctx context.Context, account, portal string, keys []string) error {
	keys = seenStorageKeys(uniqueNonEmpty(keys))
	if len(keys) == 0 {
		return nil
	}
	now := timeToDB(time.Now())
	err := s.DoTxn(ctx, nil, func(ctx context.Context) error {
		for _, key := range keys {
			if _, err := s.Exec(ctx, `INSERT INTO mautrix_xmpp_seen (dedup_key, state, updated_at, account, portal)
				VALUES ($1, 2, $2, $3, $4)
				ON CONFLICT (dedup_key) DO UPDATE SET
					state = 2, updated_at = excluded.updated_at, account = excluded.account, portal = excluded.portal`,
				key, now, account, portal); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("commit inbound identifiers: %w", err)
	}
	return nil
}

func (s *SQLStore) Release(ctx context.Context, keys []string) error {
	keys = seenStorageKeys(uniqueNonEmpty(keys))
	if len(keys) == 0 {
		return nil
	}
	err := s.DoTxn(ctx, nil, func(ctx context.Context) error {
		for _, key := range keys {
			if _, err := s.Exec(ctx, `DELETE FROM mautrix_xmpp_seen WHERE dedup_key = $1 AND state = 1`, key); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("release inbound identifiers: %w", err)
	}
	return nil
}

func (s *SQLStore) IsBridgeOrigin(ctx context.Context, account identity.JID, chat, originID string) (bool, error) {
	var one int
	err := s.QueryRow(ctx, `SELECT 1 FROM mautrix_xmpp_bridge_origins WHERE account = $1 AND chat = $2 AND origin_id = $3`,
		account.Bare().String(), chat, originID).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("check bridge origin: %w", err)
	}
	return true, nil
}

// PutRef records the bridge message ID for an XMPP stanza ID. senderKey
// scopes direct-chat stanza IDs to their sender; group reactions may resolve
// without a sender key when the target's author is another occupant.
func (s *SQLStore) PutRef(ctx context.Context, loginID, chatID, rawID, senderKey, bridgeID string) error {
	if rawID == "" || bridgeID == "" {
		return nil
	}
	_, err := s.Exec(ctx, `INSERT INTO mautrix_xmpp_refs (login, chat, raw_id, sender_key, bridge_id, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6)
		ON CONFLICT (login, chat, raw_id, sender_key) DO UPDATE SET bridge_id = excluded.bridge_id, updated_at = excluded.updated_at`,
		loginID, chatID, rawID, senderKey, bridgeID, timeToDB(time.Now()))
	if err != nil {
		return fmt.Errorf("save XMPP message reference: %w", err)
	}
	return nil
}

// AliasBridgeOriginRefs copies the reference stored under the bridge origin ID
// to additional server-issued identifiers (for example XEP-0359 stanza IDs) so
// later receipts or chat markers referencing them resolve to the same bridge
// message. It is idempotent and does nothing when the origin reference is not
// stored for this login/chat.
func (s *SQLStore) AliasBridgeOriginRefs(ctx context.Context, account identity.JID, chatID, originID string, aliases []string) error {
	if account.IsZero() || chatID == "" || originID == "" || len(aliases) == 0 {
		return nil
	}
	loginID := account.Bare().String()
	now := timeToDB(time.Now())
	for _, alias := range aliases {
		if alias == "" || alias == originID {
			continue
		}
		_, err := s.Exec(ctx, `INSERT INTO mautrix_xmpp_refs (login, chat, raw_id, sender_key, bridge_id, updated_at)
			SELECT login, chat, $4, sender_key, bridge_id, $5
			FROM mautrix_xmpp_refs
			WHERE login = $1 AND chat = $2 AND raw_id = $3 AND sender_key = $6
			ON CONFLICT (login, chat, raw_id, sender_key) DO UPDATE
			SET bridge_id = excluded.bridge_id, updated_at = excluded.updated_at`,
			loginID, chatID, originID, alias, now, loginID)
		if err != nil {
			return fmt.Errorf("alias XMPP message reference: %w", err)
		}
	}
	return nil
}

// ResolveRefUnique resolves a raw XMPP stanza ID only when it maps to exactly
// one bridge message in the chat, regardless of sender. It supports replies
// whose author address is missing or uses an equivalent JID form, without
// guessing when two senders used the same stanza ID.
func (s *SQLStore) ResolveRefUnique(ctx context.Context, loginID, chatID, rawID string) (string, error) {
	if rawID == "" {
		return "", nil
	}
	var count int
	var bridgeID string
	err := s.QueryRow(ctx, `SELECT COUNT(DISTINCT bridge_id), COALESCE(MIN(bridge_id), '')
		FROM mautrix_xmpp_refs WHERE login = $1 AND chat = $2 AND raw_id = $3`,
		loginID, chatID, rawID).Scan(&count, &bridgeID)
	if err != nil {
		return "", fmt.Errorf("resolve unique XMPP message reference: %w", err)
	}
	if count != 1 {
		return "", nil
	}
	return bridgeID, nil
}

// ResolveRef returns the bridge ID for a raw XMPP stanza ID, or "" when no
// mapping exists. A non-empty senderKey requires an exact sender match so a
// participant cannot address another sender's message by guessing its raw ID.
// An empty senderKey accepts any sender and is only used for XEP extensions
// where the target author is not part of the reference address.
func (s *SQLStore) ResolveRef(ctx context.Context, loginID, chatID, rawID, senderKey string) (string, error) {
	if rawID == "" {
		return "", nil
	}
	var bridgeID string
	var err error
	if senderKey != "" {
		err = s.QueryRow(ctx, `SELECT bridge_id FROM mautrix_xmpp_refs
			WHERE login = $1 AND chat = $2 AND raw_id = $3 AND sender_key = $4`, loginID, chatID, rawID, senderKey).Scan(&bridgeID)
	} else {
		err = s.QueryRow(ctx, `SELECT bridge_id FROM mautrix_xmpp_refs
			WHERE login = $1 AND chat = $2 AND raw_id = $3 ORDER BY updated_at DESC LIMIT 1`, loginID, chatID, rawID).Scan(&bridgeID)
	}
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("resolve XMPP message reference: %w", err)
	}
	return bridgeID, nil
}

func (s *SQLStore) GetCursor(ctx context.Context, account identity.JID, scope string) (string, bool, error) {
	var value string
	err := s.QueryRow(ctx, `SELECT value FROM mautrix_xmpp_cursors WHERE account = $1 AND scope = $2`,
		account.Bare().String(), scope).Scan(&value)
	if errors.Is(err, sql.ErrNoRows) {
		return "", false, nil
	}
	if err != nil {
		return "", false, fmt.Errorf("read cursor: %w", err)
	}
	return value, true, nil
}

func (s *SQLStore) SetCursor(ctx context.Context, account identity.JID, scope, value string) error {
	if account.IsZero() || scope == "" {
		return errors.New("cursor requires account and scope")
	}
	_, err := s.Exec(ctx, `INSERT INTO mautrix_xmpp_cursors (account, scope, value) VALUES ($1, $2, $3)
		ON CONFLICT (account, scope) DO UPDATE SET value = excluded.value`, account.Bare().String(), scope, value)
	if err != nil {
		return fmt.Errorf("save cursor: %w", err)
	}
	return nil
}

func (s *SQLStore) PutMUC(ctx context.Context, account identity.JID, sub reliability.MUCSubscription) error {
	if account.IsZero() || sub.Room.IsZero() || sub.Nick == "" {
		return errors.New("MUC subscription requires account, room and nick")
	}
	_, err := s.Exec(ctx, `INSERT INTO mautrix_xmpp_mucs (account, room, nick) VALUES ($1, $2, $3)
		ON CONFLICT (account, room) DO UPDATE SET nick = excluded.nick`, account.Bare().String(), sub.Room.Bare().String(), sub.Nick)
	if err != nil {
		return fmt.Errorf("save MUC subscription: %w", err)
	}
	return nil
}

func (s *SQLStore) DeleteMUC(ctx context.Context, account identity.JID, room identity.JID) error {
	_, err := s.Exec(ctx, `DELETE FROM mautrix_xmpp_mucs WHERE account = $1 AND room = $2`, account.Bare().String(), room.Bare().String())
	if err != nil {
		return fmt.Errorf("delete MUC subscription: %w", err)
	}
	return nil
}

func (s *SQLStore) ListMUCs(ctx context.Context, account identity.JID) ([]reliability.MUCSubscription, error) {
	rows, err := s.Query(ctx, `SELECT room, nick FROM mautrix_xmpp_mucs WHERE account = $1 ORDER BY room`, account.Bare().String())
	if err != nil {
		return nil, fmt.Errorf("list MUC subscriptions: %w", err)
	}
	defer rows.Close()
	var out []reliability.MUCSubscription
	for rows.Next() {
		var roomRaw string
		var sub reliability.MUCSubscription
		if err := rows.Scan(&roomRaw, &sub.Nick); err != nil {
			return nil, err
		}
		room, err := identity.ParseJID(roomRaw)
		if err != nil {
			continue
		}
		sub.Room = room
		out = append(out, sub)
	}
	return out, rows.Err()
}

func (s *SQLStore) ListCursors(ctx context.Context, account identity.JID) ([]reliability.Cursor, error) {
	rows, err := s.Query(ctx, `SELECT scope, value FROM mautrix_xmpp_cursors WHERE account = $1 ORDER BY scope`, account.Bare().String())
	if err != nil {
		return nil, fmt.Errorf("list archive cursors: %w", err)
	}
	defer rows.Close()
	var out []reliability.Cursor
	for rows.Next() {
		var cursor reliability.Cursor
		if err := rows.Scan(&cursor.Scope, &cursor.Value); err != nil {
			return nil, err
		}
		out = append(out, cursor)
	}
	return out, rows.Err()
}

func (s *SQLStore) PutInbox(ctx context.Context, item reliability.InboxItem) (bool, error) {
	if err := item.Validate(); err != nil {
		return false, err
	}
	res, err := s.Exec(ctx, `INSERT INTO mautrix_xmpp_inbox
		(id, account, chat, payload, attempts, next_attempt, last_error, created_at, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9) ON CONFLICT (id) DO NOTHING`,
		item.ID, item.Account.Bare().String(), item.Portal, string(item.Payload), item.Attempts,
		timeToDB(item.NextAttempt), item.LastError, timeToDB(item.CreatedAt), timeToDB(item.CreatedAt))
	if err != nil {
		return false, fmt.Errorf("insert inbox item: %w", err)
	}
	n, err := res.RowsAffected()
	return n == 1, err
}

func (s *SQLStore) ListInboxDue(ctx context.Context, account identity.JID, now time.Time, limit int) ([]reliability.InboxItem, error) {
	if limit <= 0 {
		return nil, nil
	}
	rows, err := s.Query(ctx, `SELECT id, account, chat, payload, attempts, next_attempt, last_error, created_at
		FROM mautrix_xmpp_inbox WHERE account = $1 AND next_attempt <= $2
		ORDER BY created_at, id LIMIT $3`, account.Bare().String(), timeToDB(now), limit)
	if err != nil {
		return nil, fmt.Errorf("list inbox items: %w", err)
	}
	defer rows.Close()
	var items []reliability.InboxItem
	for rows.Next() {
		var item reliability.InboxItem
		var accountID, payload string
		var next, created int64
		if err := rows.Scan(&item.ID, &accountID, &item.Portal, &payload, &item.Attempts, &next, &item.LastError, &created); err != nil {
			return nil, err
		}
		item.Account, err = identity.ParseJID(accountID)
		if err != nil {
			return nil, fmt.Errorf("inbox item has invalid account: %w", err)
		}
		item.Payload = []byte(payload)
		item.NextAttempt = timeFromDB(next)
		item.CreatedAt = timeFromDB(created)
		items = append(items, item)
	}
	return items, rows.Err()
}

func (s *SQLStore) RetryInbox(ctx context.Context, id string, at time.Time, cause string) error {
	_, err := s.Exec(ctx, `UPDATE mautrix_xmpp_inbox SET attempts = attempts + 1, next_attempt = $1,
		last_error = $2, updated_at = $3 WHERE id = $4`, timeToDB(at), cause, timeToDB(time.Now()), id)
	if err != nil {
		return fmt.Errorf("retry inbox item: %w", err)
	}
	return nil
}

func (s *SQLStore) DeleteInbox(ctx context.Context, id string) error {
	_, err := s.Exec(ctx, `DELETE FROM mautrix_xmpp_inbox WHERE id = $1`, id)
	if err != nil {
		return fmt.Errorf("delete inbox item: %w", err)
	}
	return nil
}

func (s *SQLStore) PutDeferredInbound(ctx context.Context, item reliability.DeferredInboundItem) (bool, error) {
	if err := item.Validate(); err != nil {
		return false, err
	}
	res, err := s.Exec(ctx, `INSERT INTO mautrix_xmpp_deferred_inbound
		(id, account, chat, payload, created_at) VALUES ($1, $2, $3, $4, $5)
		ON CONFLICT (id) DO NOTHING`,
		item.ID, item.Account.Bare().String(), item.Portal, string(item.Payload), timeToDB(item.CreatedAt))
	if err != nil {
		return false, fmt.Errorf("insert deferred inbound item: %w", err)
	}
	n, err := res.RowsAffected()
	return n == 1, err
}

func (s *SQLStore) ListDeferredInbound(ctx context.Context, account identity.JID, limit int) ([]reliability.DeferredInboundItem, error) {
	if account.IsZero() || limit <= 0 {
		return nil, nil
	}
	rows, err := s.Query(ctx, `SELECT id, account, chat, payload, created_at
		FROM mautrix_xmpp_deferred_inbound WHERE account = $1
		ORDER BY created_at, id LIMIT $2`, account.Bare().String(), limit)
	if err != nil {
		return nil, fmt.Errorf("list deferred inbound items: %w", err)
	}
	defer rows.Close()
	var items []reliability.DeferredInboundItem
	for rows.Next() {
		var item reliability.DeferredInboundItem
		var accountID, payload string
		var created int64
		if err := rows.Scan(&item.ID, &accountID, &item.Portal, &payload, &created); err != nil {
			return nil, err
		}
		item.Account, err = identity.ParseJID(accountID)
		if err != nil {
			return nil, fmt.Errorf("deferred inbound item has invalid account: %w", err)
		}
		item.Payload = []byte(payload)
		item.CreatedAt = timeFromDB(created)
		items = append(items, item)
	}
	return items, rows.Err()
}

func (s *SQLStore) DeleteDeferredInbound(ctx context.Context, id string) error {
	if id == "" {
		return nil
	}
	_, err := s.Exec(ctx, `DELETE FROM mautrix_xmpp_deferred_inbound WHERE id = $1`, id)
	if err != nil {
		return fmt.Errorf("delete deferred inbound item: %w", err)
	}
	return nil
}

func (s *SQLStore) SaveCapabilities(ctx context.Context, account identity.JID, set capabilities.Set) error {
	if account.IsZero() || set.Entity == "" {
		return errors.New("capability snapshot requires account and entity")
	}
	snapshot, err := json.Marshal(set)
	if err != nil {
		return fmt.Errorf("encode capability snapshot: %w", err)
	}
	_, err = s.Exec(ctx, `INSERT INTO mautrix_xmpp_caps (account, entity, snapshot, expires_at)
		VALUES ($1, $2, $3, $4)
		ON CONFLICT (account, entity) DO UPDATE SET snapshot = excluded.snapshot, expires_at = excluded.expires_at`,
		account.Bare().String(), set.Entity, string(snapshot), timeToDB(set.ExpiresAt))
	if err != nil {
		return fmt.Errorf("save capability snapshot: %w", err)
	}
	return nil
}

func (s *SQLStore) LoadCapabilities(ctx context.Context, account identity.JID) ([]capabilities.Set, error) {
	rows, err := s.Query(ctx, `SELECT snapshot FROM mautrix_xmpp_caps WHERE account = $1 AND expires_at > $2`,
		account.Bare().String(), timeToDB(time.Now()))
	if err != nil {
		return nil, fmt.Errorf("load capability snapshots: %w", err)
	}
	defer rows.Close()
	var out []capabilities.Set
	for rows.Next() {
		var raw string
		if err := rows.Scan(&raw); err != nil {
			return nil, err
		}
		var set capabilities.Set
		if err := json.Unmarshal([]byte(raw), &set); err != nil || set.Entity == "" {
			continue
		}
		out = append(out, set)
	}
	return out, rows.Err()
}

// PendingInvite is a room invitation that has been shown to a Matrix user but
// has not caused an XMPP join.
type PendingInvite struct {
	Login     string
	Room      identity.JID
	Inviter   identity.JID
	Password  string
	RemoteID  string
	Direct    bool
	CreatedAt time.Time
	UpdatedAt time.Time
}

func (s *SQLStore) SaveInvite(ctx context.Context, invite PendingInvite) error {
	if invite.Login == "" || invite.Room.IsZero() || invite.Inviter.IsZero() {
		return errors.New("invitation requires login, room and inviter")
	}
	now := time.Now().UTC()
	if invite.CreatedAt.IsZero() {
		invite.CreatedAt = now
	}
	_, err := s.Exec(ctx, `INSERT INTO mautrix_xmpp_invites
		(login, room, inviter, password, remote_id, direct, created_at, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
		ON CONFLICT (login, room) DO UPDATE SET inviter = excluded.inviter, password = excluded.password,
			remote_id = excluded.remote_id, direct = excluded.direct, updated_at = excluded.updated_at`,
		invite.Login, invite.Room.Bare().String(), invite.Inviter.Bare().String(), invite.Password,
		invite.RemoteID, invite.Direct, timeToDB(invite.CreatedAt), timeToDB(now))
	if err != nil {
		return fmt.Errorf("save pending invitation: %w", err)
	}
	return nil
}

func (s *SQLStore) GetInvite(ctx context.Context, login string, room identity.JID) (*PendingInvite, error) {
	var inv PendingInvite
	var roomRaw, inviterRaw string
	var created, updated int64
	err := s.QueryRow(ctx, `SELECT login, room, inviter, password, remote_id, direct, created_at, updated_at
		FROM mautrix_xmpp_invites WHERE login = $1 AND room = $2`, login, room.Bare().String()).
		Scan(&inv.Login, &roomRaw, &inviterRaw, &inv.Password, &inv.RemoteID, &inv.Direct, &created, &updated)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("load pending invitation: %w", err)
	}
	if !timeFromDB(updated).IsZero() && time.Since(timeFromDB(updated)) > reliability.InviteRetention {
		_ = s.DeleteInvite(ctx, login, room)
		return nil, nil
	}
	inv.Room, err = identity.ParseJID(roomRaw)
	if err != nil {
		return nil, err
	}
	inv.Inviter, err = identity.ParseJID(inviterRaw)
	if err != nil {
		return nil, err
	}
	inv.CreatedAt, inv.UpdatedAt = timeFromDB(created), timeFromDB(updated)
	return &inv, nil
}

func (s *SQLStore) DeleteInvite(ctx context.Context, login string, room identity.JID) error {
	_, err := s.Exec(ctx, `DELETE FROM mautrix_xmpp_invites WHERE login = $1 AND room = $2`, login, room.Bare().String())
	if err != nil {
		return fmt.Errorf("delete pending invitation: %w", err)
	}
	return nil
}

func (s *SQLStore) SaveStreamSession(ctx context.Context, login, sealed string, expiresAt time.Time) error {
	if login == "" || sealed == "" || expiresAt.IsZero() {
		return errors.New("stream session requires login, sealed state and expiry")
	}
	now := time.Now().UTC()
	_, err := s.Exec(ctx, `INSERT INTO mautrix_xmpp_stream_sessions (login, sealed, expires_at, updated_at)
		VALUES ($1, $2, $3, $4)
		ON CONFLICT (login) DO UPDATE SET sealed = excluded.sealed, expires_at = excluded.expires_at, updated_at = excluded.updated_at`,
		login, sealed, timeToDB(expiresAt), timeToDB(now))
	if err != nil {
		return fmt.Errorf("save resumable stream session: %w", err)
	}
	return nil
}

func (s *SQLStore) LoadStreamSession(ctx context.Context, login string, now time.Time) (string, time.Time, error) {
	var sealed string
	var expiresAt int64
	err := s.QueryRow(ctx, `SELECT sealed, expires_at FROM mautrix_xmpp_stream_sessions WHERE login = $1 AND expires_at > $2`,
		login, timeToDB(now)).Scan(&sealed, &expiresAt)
	if errors.Is(err, sql.ErrNoRows) {
		return "", time.Time{}, nil
	}
	if err != nil {
		return "", time.Time{}, fmt.Errorf("load resumable stream session: %w", err)
	}
	return sealed, timeFromDB(expiresAt), nil
}

func (s *SQLStore) DeleteStreamSession(ctx context.Context, login string) error {
	_, err := s.Exec(ctx, `DELETE FROM mautrix_xmpp_stream_sessions WHERE login = $1`, login)
	if err != nil {
		return fmt.Errorf("delete resumable stream session: %w", err)
	}
	return nil
}

func (s *SQLStore) ListBlockStates(ctx context.Context, account identity.JID) ([]blocking.Entry, error) {
	if account.IsZero() {
		return nil, errors.New("block list requires an account")
	}
	rows, err := s.Query(ctx, `SELECT jid, blocked, dirty FROM mautrix_xmpp_blocks WHERE account = $1 ORDER BY jid`,
		account.Bare().String())
	if err != nil {
		return nil, fmt.Errorf("list XMPP block states: %w", err)
	}
	defer rows.Close()
	var out []blocking.Entry
	for rows.Next() {
		var raw string
		var blocked, dirty int
		if err := rows.Scan(&raw, &blocked, &dirty); err != nil {
			return nil, err
		}
		jid, err := identity.ParseJID(raw)
		if err != nil {
			return nil, fmt.Errorf("stored block state has invalid JID: %w", err)
		}
		entry := blocking.Entry{JID: jid, Blocked: blocked != 0, Dirty: dirty != 0}
		if err := entry.Validate(); err != nil {
			return nil, fmt.Errorf("stored block state is invalid: %w", err)
		}
		out = append(out, entry)
	}
	return out, rows.Err()
}

func (s *SQLStore) PutBlockState(ctx context.Context, account identity.JID, entry blocking.Entry) error {
	if account.IsZero() {
		return errors.New("block state requires an account")
	}
	if err := entry.Validate(); err != nil {
		return err
	}
	_, err := s.Exec(ctx, `INSERT INTO mautrix_xmpp_blocks (account, jid, blocked, dirty, updated_at)
		VALUES ($1, $2, $3, $4, $5)
		ON CONFLICT (account, jid) DO UPDATE SET
			blocked = excluded.blocked, dirty = excluded.dirty, updated_at = excluded.updated_at
		WHERE mautrix_xmpp_blocks.blocked <> excluded.blocked OR mautrix_xmpp_blocks.dirty <> excluded.dirty`,
		account.Bare().String(), entry.JID.String(), boolInt(entry.Blocked), boolInt(entry.Dirty), timeToDB(time.Now()))
	if err != nil {
		return fmt.Errorf("save XMPP block state: %w", err)
	}
	return nil
}

func (s *SQLStore) DeleteBlockState(ctx context.Context, account identity.JID, jid identity.JID) error {
	if account.IsZero() || jid.IsZero() {
		return nil
	}
	_, err := s.Exec(ctx, `DELETE FROM mautrix_xmpp_blocks WHERE account = $1 AND jid = $2`,
		account.Bare().String(), jid.String())
	if err != nil {
		return fmt.Errorf("delete XMPP block state: %w", err)
	}
	return nil
}

func boolInt(v bool) int {
	if v {
		return 1
	}
	return 0
}

type cleanupStatement struct {
	query string
	args  []any
}

// DeletePortalData removes connector-owned rows for a conversation that was
// left or deleted. Active queue rows for that conversation are canceled too:
// they no longer have a destination to which they could be delivered.
func (s *SQLStore) DeletePortalData(ctx context.Context, account identity.JID, portal string) error {
	if account.IsZero() || portal == "" {
		return nil
	}
	accountID := account.Bare().String()
	room := ""
	if strings.HasPrefix(portal, "muc:") {
		room = strings.TrimPrefix(portal, "muc:")
	}
	err := s.DoTxn(ctx, nil, func(ctx context.Context) error {
		queries := []cleanupStatement{
			{`DELETE FROM mautrix_xmpp_omemo_prepared WHERE account = $1 AND job_id IN (SELECT id FROM mautrix_xmpp_outbox WHERE account = $1 AND portal = $2)`, []any{accountID, portal}},
			{`DELETE FROM mautrix_xmpp_omemo_chats WHERE account = $1 AND chat = $2`, []any{accountID, portal}},
			{`DELETE FROM mautrix_xmpp_outbox WHERE account = $1 AND portal = $2`, []any{accountID, portal}},
			{`DELETE FROM mautrix_xmpp_inbox WHERE account = $1 AND chat = $2`, []any{accountID, portal}},
			{`DELETE FROM mautrix_xmpp_deferred_inbound WHERE account = $1 AND chat = $2`, []any{accountID, portal}},
			{`DELETE FROM mautrix_xmpp_seen WHERE account = $1 AND portal = $2`, []any{accountID, portal}},
			{`DELETE FROM mautrix_xmpp_bridge_origins WHERE account = $1 AND chat = $2`, []any{accountID, portal}},
			{`DELETE FROM mautrix_xmpp_refs WHERE login = $1 AND chat = $2`, []any{accountID, portal}},
			{`DELETE FROM mautrix_xmpp_blocked_sends WHERE login = $1 AND portal = $2`, []any{accountID, portal}},
			{`DELETE FROM mautrix_xmpp_cursors WHERE account = $1 AND scope = $2`, []any{accountID, "mam:" + portal}},
			{`DELETE FROM mautrix_xmpp_channels WHERE login_id = $1 AND portal_id = $2`, []any{accountID, portal}},
		}
		if strings.HasPrefix(portal, "dm:") {
			peer := strings.TrimPrefix(portal, "dm:")
			queries = append(queries,
				cleanupStatement{`DELETE FROM mautrix_xmpp_decision_request WHERE account = $1 AND direct_peer = $2`, []any{accountID, peer}})
		}
		if room != "" {
			queries = append(queries,
				cleanupStatement{`DELETE FROM mautrix_xmpp_mucs WHERE account = $1 AND room = $2`, []any{accountID, room}},
				cleanupStatement{`DELETE FROM mautrix_xmpp_invites WHERE login = $1 AND room = $2`, []any{accountID, room}},
				cleanupStatement{`DELETE FROM mautrix_xmpp_caps WHERE account = $1 AND entity = $2`, []any{accountID, room}},
			)
		}
		for _, item := range queries {
			if _, err := s.Exec(ctx, item.query, item.args...); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("delete portal data: %w", err)
	}
	return nil
}

// DeleteAccountData removes all connector-owned rows for an account. It is used
// after the engine has stopped, when the user logs out or the login is removed.
func (s *SQLStore) DeleteAccountData(ctx context.Context, account identity.JID) error {
	if account.IsZero() {
		return nil
	}
	accountID := account.Bare().String()
	err := s.DoTxn(ctx, nil, func(ctx context.Context) error {
		for _, query := range []string{
			`DELETE FROM mautrix_xmpp_outbox WHERE account = $1`,
			`DELETE FROM mautrix_xmpp_omemo_prepared WHERE account = $1`,
			`DELETE FROM mautrix_xmpp_omemo_chats WHERE account = $1`,
			`DELETE FROM mautrix_xmpp_omemo_accounts WHERE account = $1`,
			`DELETE FROM mautrix_xmpp_inbox WHERE account = $1`,
			`DELETE FROM mautrix_xmpp_deferred_inbound WHERE account = $1`,
			`DELETE FROM mautrix_xmpp_seen WHERE account = $1`,
			`DELETE FROM mautrix_xmpp_bridge_origins WHERE account = $1`,
			`DELETE FROM mautrix_xmpp_mucs WHERE account = $1`,
			`DELETE FROM mautrix_xmpp_refs WHERE login = $1`,
			`DELETE FROM mautrix_xmpp_cursors WHERE account = $1`,
			`DELETE FROM mautrix_xmpp_caps WHERE account = $1`,
			`DELETE FROM mautrix_xmpp_invites WHERE login = $1`,
			`DELETE FROM mautrix_xmpp_stream_sessions WHERE login = $1`,
			`DELETE FROM mautrix_xmpp_blocks WHERE account = $1`,
			`DELETE FROM mautrix_xmpp_contacts WHERE account = $1`,
			`DELETE FROM mautrix_xmpp_spaces WHERE login_id = $1`,
			`DELETE FROM mautrix_xmpp_channels WHERE login_id = $1`,
			`DELETE FROM mautrix_xmpp_decision_request WHERE account = $1`,
			`DELETE FROM mautrix_xmpp_blocked_sends WHERE login = $1`,
		} {
			if _, err := s.Exec(ctx, query, accountID); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("delete account data: %w", err)
	}
	return nil
}

// CleanupExpired removes rows whose own expiry or terminal retention window
// has passed. It runs repeatedly and must be safe alongside active workers.
func (s *SQLStore) CleanupExpired(ctx context.Context, now time.Time) error {
	nowNanos := timeToDB(now)
	cutoff := func(d time.Duration) int64 { return timeToDB(now.Add(-d)) }
	err := s.DoTxn(ctx, nil, func(ctx context.Context) error {
		if _, err := s.Exec(ctx, `UPDATE mautrix_xmpp_outbox
			SET state = 'dead', payload = '', lease_until = 0, updated_at = $1,
				last_error = CASE WHEN last_error = '' THEN 'expired before delivery' ELSE last_error END
			WHERE state = 'queued' AND created_at < $2`, nowNanos, cutoff(reliability.QueuedOutboxRetention)); err != nil {
			return err
		}
		if _, err := s.Exec(ctx, `UPDATE mautrix_xmpp_outbox
			SET state = 'abandoned', payload = '', lease_until = 0, updated_at = $1,
				last_error = CASE WHEN last_error = '' THEN 'send lease expired' ELSE last_error END
			WHERE state = 'sending' AND lease_until < $2`, nowNanos, cutoff(reliability.StaleSendingRetention)); err != nil {
			return err
		}
		if _, err := s.Exec(ctx, `UPDATE mautrix_xmpp_outbox
			SET state = 'dead', payload = '', lease_until = 0, updated_at = $1,
				last_error = CASE WHEN last_error = '' THEN 'OMEMO approval request expired' ELSE last_error END
			WHERE state = 'blocked' AND created_at <= $2`, nowNanos, cutoff(reliability.BlockedMessageRetention)); err != nil {
			return err
		}
		statements := []cleanupStatement{
			{`DELETE FROM mautrix_xmpp_outbox WHERE state NOT IN ('queued', 'sending', 'blocked') AND updated_at < $1`, []any{cutoff(reliability.TerminalOutboxRetention)}},
			{`DELETE FROM mautrix_xmpp_omemo_prepared WHERE job_id NOT IN (SELECT id FROM mautrix_xmpp_outbox WHERE state IN ('queued', 'sending', 'blocked'))`, nil},
			// Active queued/sending deliveries keep their replay snapshot until
			// completion; blocked, sent and orphaned snapshots expire after two hours.
			{`DELETE FROM mautrix_xmpp_blocked_sends
				WHERE created_at <= $1
				  AND NOT EXISTS (
					SELECT 1 FROM mautrix_xmpp_outbox o
					WHERE o.id = mautrix_xmpp_blocked_sends.job_id
					  AND o.state IN ('queued', 'sending')
					  AND o.requeued_at > 0)`,
				[]any{cutoff(reliability.BlockedMessageRetention)}},
			{`DELETE FROM mautrix_xmpp_invites WHERE updated_at < $1`, []any{cutoff(reliability.InviteRetention)}},
			{`DELETE FROM mautrix_xmpp_caps WHERE expires_at <= $1`, []any{nowNanos}},
			{`DELETE FROM mautrix_xmpp_stream_sessions WHERE expires_at <= $1`, []any{nowNanos}},
			{`DELETE FROM mautrix_xmpp_seen WHERE state = 1 AND updated_at < $1`, []any{cutoff(reliability.UncommittedClaimRetention)}},
			// Keep echo markers while their conversation still has active
			// outbound work. The origin ID is not stored separately, so any
			// active job in the same conversation conservatively protects its
			// marker until the queue is idle.
			{`DELETE FROM mautrix_xmpp_bridge_origins WHERE created_at < $1 AND NOT EXISTS (
				SELECT 1 FROM mautrix_xmpp_outbox o
				WHERE o.account = mautrix_xmpp_bridge_origins.account
				  AND o.portal = mautrix_xmpp_bridge_origins.chat
				  AND o.state IN ('queued', 'sending', 'blocked'))`, []any{cutoff(reliability.BridgeOriginRetention)}},
		}
		for _, item := range statements {
			if _, err := s.Exec(ctx, item.query, item.args...); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("clean expired connector data: %w", err)
	}
	return nil
}
