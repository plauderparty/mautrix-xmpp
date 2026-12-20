package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"
)

// GetUserPreference reads one connector preference for a Matrix user. A
// missing row is reported as (\"\", false, nil).
func (s *SQLStore) GetUserPreference(ctx context.Context, mxid, preference string) (string, bool, error) {
	if strings.TrimSpace(mxid) == "" || strings.TrimSpace(preference) == "" {
		return "", false, errors.New("user preference requires MXID and name")
	}
	var value string
	err := s.QueryRow(ctx, `SELECT value FROM mautrix_xmpp_user_preference WHERE mxid = $1 AND preference = $2`,
		mxid, preference).Scan(&value)
	if errors.Is(err, sql.ErrNoRows) {
		return "", false, nil
	}
	if err != nil {
		return "", false, fmt.Errorf("read user preference: %w", err)
	}
	return value, true, nil
}

// SetUserPreference atomically writes a preference for a Matrix user.
func (s *SQLStore) SetUserPreference(ctx context.Context, mxid, preference, value string, at time.Time) error {
	if strings.TrimSpace(mxid) == "" || strings.TrimSpace(preference) == "" {
		return errors.New("user preference requires MXID and name")
	}
	if value == "" {
		return errors.New("user preference value cannot be empty")
	}
	if at.IsZero() {
		at = time.Now()
	}
	_, err := s.Exec(ctx, `INSERT INTO mautrix_xmpp_user_preference (mxid, preference, value, updated_at)
		VALUES ($1, $2, $3, $4)
		ON CONFLICT (mxid, preference) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at`,
		mxid, preference, value, timeToDB(at))
	if err != nil {
		return fmt.Errorf("write user preference: %w", err)
	}
	return nil
}

// DeleteUserPreference removes an override so the connector default applies.
func (s *SQLStore) DeleteUserPreference(ctx context.Context, mxid, preference string) error {
	if strings.TrimSpace(mxid) == "" || strings.TrimSpace(preference) == "" {
		return errors.New("user preference requires MXID and name")
	}
	if _, err := s.Exec(ctx, `DELETE FROM mautrix_xmpp_user_preference WHERE mxid = $1 AND preference = $2`,
		mxid, preference); err != nil {
		return fmt.Errorf("delete user preference: %w", err)
	}
	return nil
}
