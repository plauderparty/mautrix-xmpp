package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/decisions"
)

var _ decisions.Store = (*SQLStore)(nil)

func scanDecisionRequest(scan func(...any) error) (*decisions.Request, error) {
	var req decisions.Request
	var payload string
	var created int64
	if err := scan(&req.ID, &req.Owner, &req.Account, &req.Kind, &req.Scope, &payload,
		&req.DirectPeer, &req.DestinationRoom, &req.Presented, &req.PromptEventID, &created); err != nil {
		return nil, err
	}
	req.Payload = json.RawMessage(payload)
	if created != 0 {
		req.CreatedAt = timeFromDB(created)
	}
	return &req, nil
}

const decisionRequestColumns = `id, owner_mxid, account, kind, scope, payload, direct_peer,
	destination_room, presented, prompt_event_id, created_at`

func (s *SQLStore) PutDecisionRequest(ctx context.Context, req decisions.Request) error {
	_, err := s.Exec(ctx, `INSERT INTO mautrix_xmpp_decision_request (`+decisionRequestColumns+`)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 0, '', $9)
		ON CONFLICT (id) DO NOTHING`,
		req.ID, req.Owner, req.Account, req.Kind, req.Scope, string(req.Payload), req.DirectPeer,
		req.DestinationRoom, timeToDB(req.CreatedAt))
	if err != nil {
		return fmt.Errorf("insert decision request: %w", err)
	}
	return nil
}

func (s *SQLStore) ReplaceDecisionRequest(ctx context.Context, req decisions.Request) error {
	res, err := s.Exec(ctx, `UPDATE mautrix_xmpp_decision_request
		SET payload = $2, presented = 0, prompt_event_id = '' WHERE id = $1`,
		req.ID, string(req.Payload))
	if err != nil {
		return fmt.Errorf("replace decision request: %w", err)
	}
	if n, err := res.RowsAffected(); err != nil {
		return fmt.Errorf("check replaced decision request: %w", err)
	} else if n == 0 {
		return sql.ErrNoRows
	}
	return nil
}

func (s *SQLStore) DeleteDecisionRequest(ctx context.Context, id string) error {
	_, err := s.Exec(ctx, `DELETE FROM mautrix_xmpp_decision_request WHERE id = $1`, id)
	if err != nil {
		return fmt.Errorf("delete decision request: %w", err)
	}
	return nil
}

func (s *SQLStore) ListDecisionRequestsForScope(ctx context.Context, owner, scope string) ([]decisions.Request, error) {
	rows, err := s.Query(ctx, `SELECT `+decisionRequestColumns+` FROM mautrix_xmpp_decision_request
		WHERE owner_mxid = $1 AND scope = $2 ORDER BY created_at, id`, owner, scope)
	if err != nil {
		return nil, fmt.Errorf("list decision requests for scope: %w", err)
	}
	defer rows.Close()
	var out []decisions.Request
	for rows.Next() {
		req, err := scanDecisionRequest(rows.Scan)
		if err != nil {
			return nil, fmt.Errorf("scan decision request for scope: %w", err)
		}
		out = append(out, *req)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate decision requests for scope: %w", err)
	}
	return out, nil
}

func (s *SQLStore) PresentedDecisionRequestInRoom(ctx context.Context, owner, room string) (*decisions.Request, error) {
	row := s.QueryRow(ctx, `SELECT `+decisionRequestColumns+` FROM mautrix_xmpp_decision_request
		WHERE owner_mxid = $1 AND destination_room = $2 AND presented = 1 ORDER BY created_at, id LIMIT 1`, owner, room)
	req, err := scanDecisionRequest(row.Scan)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("get presented decision request: %w", err)
	}
	return req, nil
}

func (s *SQLStore) NextDecisionRequestForRoom(ctx context.Context, owner, room string) (*decisions.Request, error) {
	row := s.QueryRow(ctx, `SELECT `+decisionRequestColumns+` FROM mautrix_xmpp_decision_request
		WHERE owner_mxid = $1 AND destination_room = $2 AND presented = 0 ORDER BY created_at, id LIMIT 1`, owner, room)
	req, err := scanDecisionRequest(row.Scan)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("get next decision request: %w", err)
	}
	return req, nil
}

func (s *SQLStore) MarkDecisionRequestPresented(ctx context.Context, id, room, eventID string) error {
	res, err := s.Exec(ctx, `UPDATE mautrix_xmpp_decision_request
		SET destination_room = $2, presented = 1, prompt_event_id = $3 WHERE id = $1`, id, room, eventID)
	if err != nil {
		return fmt.Errorf("mark decision request presented: %w", err)
	}
	if n, err := res.RowsAffected(); err == nil && n == 0 {
		return sql.ErrNoRows
	}
	return nil
}

func (s *SQLStore) MoveDecisionRequest(ctx context.Context, id, room string) error {
	_, err := s.Exec(ctx, `UPDATE mautrix_xmpp_decision_request
		SET destination_room = $2, presented = 0, prompt_event_id = '' WHERE id = $1`, id, room)
	if err != nil {
		return fmt.Errorf("move decision request: %w", err)
	}
	return nil
}

func (s *SQLStore) DeleteDecisionRequestsForAccount(ctx context.Context, owner, account string) error {
	_, err := s.Exec(ctx, `DELETE FROM mautrix_xmpp_decision_request WHERE owner_mxid = $1 AND account = $2`, owner, account)
	if err != nil {
		return fmt.Errorf("delete decision requests for account: %w", err)
	}
	return nil
}
