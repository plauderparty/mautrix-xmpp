package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"
)

// BlockedSend is the connector-owned replay snapshot for one outbound event
// parked on an OMEMO trust decision. Content is the original Matrix message
// content JSON used to present the replayed message after approval.
type BlockedSend struct {
	OriginID      string
	Login         string
	Portal        string
	JobID         string
	MatrixEventID string
	RoomID        string
	Content       []byte
	Redacted      bool
	CreatedAt     time.Time
	UpdatedAt     time.Time
}

func (b BlockedSend) Validate() error {
	if b.OriginID == "" || b.Login == "" || b.Portal == "" || b.JobID == "" ||
		b.MatrixEventID == "" || b.RoomID == "" || len(b.Content) == 0 {
		return errors.New("blocked send requires origin, login, portal, job, Matrix event, room and content")
	}
	return nil
}

func scanBlockedSend(row rowScanner) (*BlockedSend, error) {
	var rec BlockedSend
	var content string
	var redacted int
	var created, updated int64
	err := row.Scan(&rec.OriginID, &rec.Login, &rec.Portal, &rec.JobID, &rec.MatrixEventID,
		&rec.RoomID, &content, &redacted, &created, &updated)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	rec.Content = []byte(content)
	rec.Redacted = redacted != 0
	rec.CreatedAt, rec.UpdatedAt = timeFromDB(created), timeFromDB(updated)
	return &rec, nil
}

func (s *SQLStore) SaveBlockedSend(ctx context.Context, rec BlockedSend) error {
	if err := rec.Validate(); err != nil {
		return err
	}
	now := rec.UpdatedAt
	if now.IsZero() {
		now = time.Now().UTC()
	}
	created := rec.CreatedAt
	if created.IsZero() {
		created = now
	}
	_, err := s.Exec(ctx, `INSERT INTO mautrix_xmpp_blocked_sends
		(origin_id, login, portal, job_id, matrix_event_id, room_id, content, redacted, created_at, updated_at)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)
		ON CONFLICT (origin_id) DO UPDATE SET
			login = excluded.login, portal = excluded.portal, job_id = excluded.job_id,
			matrix_event_id = excluded.matrix_event_id, room_id = excluded.room_id,
			content = excluded.content,
			redacted = CASE WHEN excluded.redacted = 1 THEN 1 ELSE mautrix_xmpp_blocked_sends.redacted END,
			updated_at = excluded.updated_at`,
		rec.OriginID, rec.Login, rec.Portal, rec.JobID, rec.MatrixEventID, rec.RoomID,
		string(rec.Content), lifecycleBoolInt(rec.Redacted), timeToDB(created), timeToDB(now))
	if err != nil {
		return fmt.Errorf("save blocked send: %w", err)
	}
	return nil
}

func (s *SQLStore) GetBlockedSend(ctx context.Context, originID string) (*BlockedSend, error) {
	if originID == "" {
		return nil, nil
	}
	rec, err := scanBlockedSend(s.QueryRow(ctx, `SELECT origin_id, login, portal, job_id, matrix_event_id,
		room_id, content, redacted, created_at, updated_at FROM mautrix_xmpp_blocked_sends WHERE origin_id = $1`, originID))
	if err != nil {
		return nil, fmt.Errorf("load blocked send: %w", err)
	}
	return rec, nil
}

func (s *SQLStore) ListBlockedSendsForPortal(ctx context.Context, login, portal string) ([]BlockedSend, error) {
	return s.listBlockedSends(ctx, `WHERE login = $1 AND portal = $2 ORDER BY created_at, origin_id`, login, portal)
}

func (s *SQLStore) ListBlockedSendsByLogin(ctx context.Context, login string) ([]BlockedSend, error) {
	return s.listBlockedSends(ctx, `WHERE login = $1 ORDER BY created_at, origin_id`, login)
}

func (s *SQLStore) listBlockedSends(ctx context.Context, where string, args ...any) ([]BlockedSend, error) {
	rows, err := s.Query(ctx, `SELECT origin_id, login, portal, job_id, matrix_event_id,
		room_id, content, redacted, created_at, updated_at FROM mautrix_xmpp_blocked_sends `+where, args...)
	if err != nil {
		return nil, fmt.Errorf("list blocked sends: %w", err)
	}
	defer rows.Close()
	var out []BlockedSend
	for rows.Next() {
		rec, err := scanBlockedSend(rows)
		if err != nil {
			return nil, fmt.Errorf("scan blocked send: %w", err)
		}
		if rec != nil {
			out = append(out, *rec)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate blocked sends: %w", err)
	}
	return out, nil
}

func (s *SQLStore) MarkBlockedSendRedacted(ctx context.Context, originID string) error {
	if originID == "" {
		return nil
	}
	_, err := s.Exec(ctx, `UPDATE mautrix_xmpp_blocked_sends SET redacted = 1, updated_at = $1 WHERE origin_id = $2`,
		timeToDB(time.Now()), originID)
	if err != nil {
		return fmt.Errorf("mark blocked send redacted: %w", err)
	}
	return nil
}

func (s *SQLStore) DeleteBlockedSend(ctx context.Context, originID string) error {
	if originID == "" {
		return nil
	}
	if _, err := s.Exec(ctx, `DELETE FROM mautrix_xmpp_blocked_sends WHERE origin_id = $1`, originID); err != nil {
		return fmt.Errorf("delete blocked send: %w", err)
	}
	return nil
}
