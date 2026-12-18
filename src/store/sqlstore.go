// Package store implements the engine's persistence contract on the bridge's
// SQL database. It deliberately uses portable SQL and the database handle
// owned by bridgev2 rather than opening a second connection pool.
package store

import (
	"context"
	"database/sql"
	"embed"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/rs/zerolog"
	"go.mau.fi/util/dbutil"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/engine"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/reliability"
)

//go:embed schema.sql
var schemaFS embed.FS

var upgradeTable = dbutil.BuildUpgradeTable().WithFS(schemaFS).Finish()

// SQLStore embeds the connector's child database so Upgrade manages its own
// schema version without touching the bridgev2 version table.
type SQLStore struct {
	*dbutil.Database
}

var _ engine.Store = (*SQLStore)(nil)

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
		(id, account, kind, dedup_key, payload, state, attempts, next_attempt, lease_until, last_error, receipt, created_at, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
		ON CONFLICT (id) DO NOTHING`,
		job.ID, job.Account.Bare().String(), job.Kind, job.DedupKey, string(job.Payload), string(job.State), job.Attempts,
		timeToDB(job.NextAttempt), timeToDB(job.LeaseUntil), job.LastError, job.Receipt, timeToDB(job.CreatedAt), timeToDB(job.UpdatedAt))
	if err != nil {
		return fmt.Errorf("enqueue outbox job: %w", err)
	}
	return nil
}

type rowScanner interface {
	Scan(dest ...any) error
}

const outboxColumns = `id, account, kind, dedup_key, payload, state, attempts, next_attempt, lease_until, last_error, receipt, created_at, updated_at`

func scanJob(row rowScanner) (reliability.Job, error) {
	var job reliability.Job
	var account, payload, state string
	var next, lease, created, updated int64
	err := row.Scan(&job.ID, &account, &job.Kind, &job.DedupKey, &payload, &state, &job.Attempts,
		&next, &lease, &job.LastError, &job.Receipt, &created, &updated)
	if err != nil {
		return job, err
	}
	job.Account, err = identity.ParseJID(account)
	if err != nil {
		return job, fmt.Errorf("outbox job has invalid account: %w", err)
	}
	job.Payload = []byte(payload)
	job.State = reliability.JobState(state)
	job.NextAttempt, job.LeaseUntil = timeFromDB(next), timeFromDB(lease)
	job.CreatedAt, job.UpdatedAt = timeFromDB(created), timeFromDB(updated)
	return job, nil
}

func (s *SQLStore) ClaimDue(ctx context.Context, account identity.JID, now time.Time, limit int) ([]reliability.Job, error) {
	if limit <= 0 {
		return nil, nil
	}
	nowNanos := timeToDB(now)
	leaseUntil := timeToDB(now.Add(reliability.ClaimDuration))
	var claimed []reliability.Job
	err := s.DoTxn(ctx, nil, func(ctx context.Context) error {
		query := `SELECT ` + outboxColumns + ` FROM mautrix_xmpp_outbox
			WHERE account = $1 AND ((state = 'queued' AND next_attempt <= $2) OR (state = 'sending' AND lease_until <= $3))
			ORDER BY next_attempt, created_at, id LIMIT $4`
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

func (s *SQLStore) Complete(ctx context.Context, id, receipt string) error {
	res, err := s.Exec(ctx, `UPDATE mautrix_xmpp_outbox
		SET state = 'sent', receipt = $1, last_error = '', lease_until = 0, updated_at = $2
		WHERE id = $3 AND state = 'sending'`, receipt, timeToDB(time.Now()), id)
	if err != nil {
		return fmt.Errorf("complete outbox job: %w", err)
	}
	if n, _ := res.RowsAffected(); n == 1 {
		return nil
	}
	job, err := s.Get(ctx, id)
	if errors.Is(err, reliability.ErrJobNotFound) {
		return err
	}
	if err != nil {
		return err
	}
	if job.State == reliability.JobSent {
		return nil
	}
	return reliability.ErrJobFinished
}

func (s *SQLStore) Retry(ctx context.Context, id string, at time.Time, cause string) error {
	res, err := s.Exec(ctx, `UPDATE mautrix_xmpp_outbox
		SET state = 'queued', next_attempt = $1, lease_until = 0, last_error = $2, updated_at = $3
		WHERE id = $4 AND state = 'sending'`, timeToDB(at), cause, timeToDB(time.Now()), id)
	if err != nil {
		return fmt.Errorf("retry outbox job: %w", err)
	}
	if n, _ := res.RowsAffected(); n == 1 {
		return nil
	}
	if _, err := s.Get(ctx, id); err != nil {
		return err
	}
	return reliability.ErrJobFinished
}

func (s *SQLStore) DeadLetter(ctx context.Context, id, cause string) error {
	res, err := s.Exec(ctx, `UPDATE mautrix_xmpp_outbox
		SET state = 'dead', last_error = $1, lease_until = 0, updated_at = $2
		WHERE id = $3 AND state IN ('queued', 'sending')`, cause, timeToDB(time.Now()), id)
	if err != nil {
		return fmt.Errorf("dead-letter outbox job: %w", err)
	}
	if n, _ := res.RowsAffected(); n == 1 {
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
	keys = uniqueNonEmpty(keys)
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
			if _, err := s.Exec(ctx, `INSERT INTO mautrix_xmpp_seen (dedup_key, state, updated_at) VALUES ($1, 1, $2)
				ON CONFLICT (dedup_key) DO UPDATE SET state = 1, updated_at = excluded.updated_at WHERE mautrix_xmpp_seen.state <> 2`,
				key, nowNanos); err != nil {
				return err
			}
		}
		first = true
		return nil
	})
	if err != nil {
		return false, fmt.Errorf("claim inbound identifiers: %w", err)
	}
	return first, nil
}

func (s *SQLStore) Commit(ctx context.Context, keys []string) error {
	keys = uniqueNonEmpty(keys)
	if len(keys) == 0 {
		return nil
	}
	now := timeToDB(time.Now())
	for _, key := range keys {
		if _, err := s.Exec(ctx, `INSERT INTO mautrix_xmpp_seen (dedup_key, state, updated_at) VALUES ($1, 2, $2)
			ON CONFLICT (dedup_key) DO UPDATE SET state = 2, updated_at = excluded.updated_at`, key, now); err != nil {
			return fmt.Errorf("commit inbound identifiers: %w", err)
		}
	}
	return nil
}

func (s *SQLStore) Release(ctx context.Context, keys []string) error {
	keys = uniqueNonEmpty(keys)
	for _, key := range keys {
		if _, err := s.Exec(ctx, `DELETE FROM mautrix_xmpp_seen WHERE dedup_key = $1 AND state = 1`, key); err != nil {
			return fmt.Errorf("release inbound identifiers: %w", err)
		}
	}
	return nil
}

func (s *SQLStore) MarkBridgeOrigin(ctx context.Context, account identity.JID, chat, originID string) error {
	_, err := s.Exec(ctx, `INSERT INTO mautrix_xmpp_bridge_origins (account, chat, origin_id, created_at)
		VALUES ($1, $2, $3, $4) ON CONFLICT (account, chat, origin_id) DO NOTHING`, account.Bare().String(), chat, originID, timeToDB(time.Now()))
	if err != nil {
		return fmt.Errorf("mark bridge origin: %w", err)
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

// ResolveRef returns the bridge ID for a raw XMPP stanza ID, or "" when no
// mapping exists. An empty senderKey accepts any sender and is only used for
// XEP extensions that do not carry target-sender information.
func (s *SQLStore) ResolveRef(ctx context.Context, loginID, chatID, rawID, senderKey string) (string, error) {
	if rawID == "" {
		return "", nil
	}
	var bridgeID string
	var err error
	if senderKey != "" {
		err = s.QueryRow(ctx, `SELECT bridge_id FROM mautrix_xmpp_refs
			WHERE login = $1 AND chat = $2 AND raw_id = $3 AND sender_key = $4`, loginID, chatID, rawID, senderKey).Scan(&bridgeID)
		if errors.Is(err, sql.ErrNoRows) {
			err = s.QueryRow(ctx, `SELECT bridge_id FROM mautrix_xmpp_refs
				WHERE login = $1 AND chat = $2 AND raw_id = $3 ORDER BY updated_at DESC LIMIT 1`, loginID, chatID, rawID).Scan(&bridgeID)
		}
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
