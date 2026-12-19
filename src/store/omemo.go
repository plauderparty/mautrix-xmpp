package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/omemo"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/reliability"
)

const omemoAccountColumns = `account, desired, status, reason, detail, generation, notice, device_id, protocols, sealed, revision, updated_at`

func scanOMEMOAccount(row rowScanner) (*omemo.StoredAccount, error) {
	var rec omemo.StoredAccount
	var updated int64
	err := row.Scan(&rec.Account, &rec.Desired, &rec.Status, &rec.Reason, &rec.Detail,
		&rec.Generation, &rec.Notice, &rec.DeviceID, &rec.Protocols, &rec.Sealed, &rec.Revision, &updated)
	if err != nil {
		return nil, err
	}
	rec.UpdatedAt = timeFromDB(updated)
	return &rec, nil
}

// LoadOMEMOAccount returns nil, nil when no state has been stored for account.
func (s *SQLStore) LoadOMEMOAccount(ctx context.Context, account identity.JID) (*omemo.StoredAccount, error) {
	if account.IsZero() {
		return nil, errors.New("OMEMO account state requires an account")
	}
	row := s.QueryRow(ctx, `SELECT `+omemoAccountColumns+` FROM mautrix_xmpp_omemo_accounts WHERE account = $1`, account.Bare().String())
	rec, err := scanOMEMOAccount(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("load OMEMO account state: %w", err)
	}
	return rec, nil
}

// ListingOMEMOAccounts is used by maintenance and tests to inspect all stored
// account states.
func (s *SQLStore) ListOMEMOAccounts(ctx context.Context) ([]omemo.StoredAccount, error) {
	rows, err := s.Query(ctx, `SELECT `+omemoAccountColumns+` FROM mautrix_xmpp_omemo_accounts ORDER BY account`)
	if err != nil {
		return nil, fmt.Errorf("list OMEMO account states: %w", err)
	}
	defer rows.Close()
	var out []omemo.StoredAccount
	for rows.Next() {
		rec, err := scanOMEMOAccount(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, *rec)
	}
	return out, rows.Err()
}

// CreateOMEMOAccount inserts the first state row with revision 1.
func (s *SQLStore) CreateOMEMOAccount(ctx context.Context, rec omemo.StoredAccount) (uint64, error) {
	if rec.Account == "" {
		return 0, errors.New("OMEMO account state requires an account")
	}
	if rec.UpdatedAt.IsZero() {
		rec.UpdatedAt = time.Now().UTC()
	}
	res, err := s.Exec(ctx, `INSERT INTO mautrix_xmpp_omemo_accounts
		(`+omemoAccountColumns+`) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,1,$11)
		ON CONFLICT (account) DO NOTHING`,
		rec.Account, rec.Desired, rec.Status, rec.Reason, rec.Detail, rec.Generation, rec.Notice,
		rec.DeviceID, rec.Protocols, rec.Sealed, timeToDB(rec.UpdatedAt))
	if err != nil {
		return 0, fmt.Errorf("create OMEMO account state: %w", err)
	}
	if n, _ := res.RowsAffected(); n != 1 {
		return 0, omemo.ErrStoreConflict
	}
	return 1, nil
}

func saveOMEMOAccountExec(ctx context.Context, s *SQLStore, rec omemo.StoredAccount, expected uint64) (uint64, error) {
	if expected == 0 {
		return 0, errors.New("OMEMO account update requires the previous revision")
	}
	if rec.UpdatedAt.IsZero() {
		rec.UpdatedAt = time.Now().UTC()
	}
	res, err := s.Exec(ctx, `UPDATE mautrix_xmpp_omemo_accounts SET
		desired = $1, status = $2, reason = $3, detail = $4, generation = $5,
		notice = CASE WHEN generation = $5 THEN notice ELSE $6 END,
		device_id = $7, protocols = $8, sealed = $9, revision = revision + 1, updated_at = $10
		WHERE account = $11 AND revision = $12`,
		rec.Desired, rec.Status, rec.Reason, rec.Detail, rec.Generation, rec.Notice,
		rec.DeviceID, rec.Protocols, rec.Sealed, timeToDB(rec.UpdatedAt), rec.Account, expected)
	if err != nil {
		return 0, fmt.Errorf("update OMEMO account state: %w", err)
	}
	if n, _ := res.RowsAffected(); n != 1 {
		return 0, omemo.ErrStoreConflict
	}
	return expected + 1, nil
}

// SaveOMEMOAccount updates metadata and sealed state with optimistic locking.
func (s *SQLStore) SaveOMEMOAccount(ctx context.Context, rec omemo.StoredAccount, expected uint64) (uint64, error) {
	return saveOMEMOAccountExec(ctx, s, rec, expected)
}

// SaveOMEMOAccountWithPrepared atomically commits the advanced ratchet state
// and the exact outbound stanza bytes for one outbox job.
func (s *SQLStore) SaveOMEMOAccountWithPrepared(ctx context.Context, rec omemo.StoredAccount, expected uint64, jobID string, payload []byte) (uint64, error) {
	if jobID == "" || len(payload) == 0 {
		return 0, errors.New("prepared OMEMO send requires job id and payload")
	}
	var rev uint64
	err := s.DoTxn(ctx, nil, func(ctx context.Context) error {
		var err error
		rev, err = saveOMEMOAccountExec(ctx, s, rec, expected)
		if err != nil {
			return err
		}
		_, err = s.Exec(ctx, `INSERT INTO mautrix_xmpp_omemo_prepared (job_id, account, payload, created_at)
			VALUES ($1, $2, $3, $4)
			ON CONFLICT (job_id) DO UPDATE SET payload = excluded.payload, created_at = excluded.created_at`,
			jobID, rec.Account, string(payload), timeToDB(time.Now()))
		return err
	})
	if err != nil {
		return 0, fmt.Errorf("save OMEMO prepared send: %w", err)
	}
	return rev, nil
}

// SaveOMEMOAccountWithInbox atomically commits the advanced ratchet state and
// inserts the decoded inbound event into the durable inbox.
func (s *SQLStore) SaveOMEMOAccountWithInbox(ctx context.Context, rec omemo.StoredAccount, expected uint64, item reliability.InboxItem) (uint64, bool, error) {
	if item.ID == "" || len(item.Payload) == 0 {
		return 0, false, errors.New("OMEMO inbound persistence requires inbox id and payload")
	}
	var rev uint64
	inserted := false
	err := s.DoTxn(ctx, nil, func(ctx context.Context) error {
		var err error
		rev, err = saveOMEMOAccountExec(ctx, s, rec, expected)
		if err != nil {
			return err
		}
		res, err := s.Exec(ctx, `INSERT INTO mautrix_xmpp_inbox
			(id, account, chat, payload, attempts, next_attempt, last_error, created_at, updated_at)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9) ON CONFLICT (id) DO NOTHING`,
			item.ID, item.Account.Bare().String(), item.Portal, string(item.Payload), item.Attempts,
			timeToDB(item.NextAttempt), item.LastError, timeToDB(item.CreatedAt), timeToDB(item.CreatedAt))
		if err != nil {
			return err
		}
		n, err := res.RowsAffected()
		if err != nil {
			return err
		}
		inserted = n == 1
		return nil
	})
	if err != nil {
		return 0, false, fmt.Errorf("save OMEMO inbound state: %w", err)
	}
	return rev, inserted, nil
}

// LoadOMEMOPrepared returns the stored stanza JSON for an outbox job, or nil
// when none was prepared.
func (s *SQLStore) LoadOMEMOPrepared(ctx context.Context, jobID string) ([]byte, error) {
	var payload string
	err := s.QueryRow(ctx, `SELECT payload FROM mautrix_xmpp_omemo_prepared WHERE job_id = $1`, jobID).Scan(&payload)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("load prepared OMEMO send: %w", err)
	}
	return []byte(payload), nil
}

func (s *SQLStore) DeleteOMEMOPrepared(ctx context.Context, jobID string) error {
	if jobID == "" {
		return nil
	}
	_, err := s.Exec(ctx, `DELETE FROM mautrix_xmpp_omemo_prepared WHERE job_id = $1`, jobID)
	if err != nil {
		return fmt.Errorf("delete prepared OMEMO send: %w", err)
	}
	return nil
}

// DeleteOMEMOAccount removes all OMEMO rows for an account. It is called after
// the user disables OMEMO, resets the account, or logs out.
func (s *SQLStore) DeleteOMEMOAccount(ctx context.Context, account identity.JID) error {
	if account.IsZero() {
		return nil
	}
	id := account.Bare().String()
	err := s.DoTxn(ctx, nil, func(ctx context.Context) error {
		for _, q := range []string{
			`DELETE FROM mautrix_xmpp_omemo_prepared WHERE account = $1`,
			`DELETE FROM mautrix_xmpp_omemo_chats WHERE account = $1`,
			`DELETE FROM mautrix_xmpp_omemo_accounts WHERE account = $1`,
			`DELETE FROM mautrix_xmpp_deferred_inbound WHERE account = $1`,
		} {
			if _, err := s.Exec(ctx, q, id); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("delete OMEMO account state: %w", err)
	}
	return nil
}

// SetOMEMONoticeState updates the delivery state of a specific disable
// generation without touching the optimistic account revision.
func (s *SQLStore) SetOMEMONoticeState(ctx context.Context, account identity.JID, generation uint64, state string) error {
	if account.IsZero() {
		return errors.New("OMEMO notice state requires an account")
	}
	res, err := s.Exec(ctx, `UPDATE mautrix_xmpp_omemo_accounts SET notice = $1
		WHERE account = $2 AND generation = $3 AND notice = 'pending'`,
		state, account.Bare().String(), generation)
	if err != nil {
		return fmt.Errorf("update OMEMO notice state: %w", err)
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return omemo.ErrStoreConflict
	}
	return nil
}

func (s *SQLStore) SetOMEMOChatMode(ctx context.Context, account identity.JID, chat, mode string) error {
	if account.IsZero() || chat == "" {
		return errors.New("OMEMO chat mode requires account and chat")
	}
	if mode != omemo.ChatEncrypted && mode != omemo.ChatAuto && mode != omemo.ChatPlaintext {
		return errors.New("invalid OMEMO chat mode")
	}
	if mode == omemo.ChatAuto {
		_, err := s.Exec(ctx, `DELETE FROM mautrix_xmpp_omemo_chats WHERE account = $1 AND chat = $2`, account.Bare().String(), chat)
		if err != nil {
			return fmt.Errorf("clear OMEMO chat mode: %w", err)
		}
		return nil
	}
	_, err := s.Exec(ctx, `INSERT INTO mautrix_xmpp_omemo_chats (account, chat, mode, updated_at)
		VALUES ($1, $2, $3, $4)
		ON CONFLICT (account, chat) DO UPDATE SET mode = excluded.mode, updated_at = excluded.updated_at`,
		account.Bare().String(), chat, mode, timeToDB(time.Now()))
	if err != nil {
		return fmt.Errorf("save OMEMO chat mode: %w", err)
	}
	return nil
}

func (s *SQLStore) GetOMEMOChatMode(ctx context.Context, account identity.JID, chat string) (string, error) {
	if account.IsZero() || chat == "" {
		return "", nil
	}
	var mode string
	err := s.QueryRow(ctx, `SELECT mode FROM mautrix_xmpp_omemo_chats WHERE account = $1 AND chat = $2`,
		account.Bare().String(), chat).Scan(&mode)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("load OMEMO chat mode: %w", err)
	}
	return mode, nil
}

// HasSeen reports whether any of the deduplication keys is already committed.
// It is a read-only fast path used before attempting one-way ratchet decryption.
func (s *SQLStore) HasSeen(ctx context.Context, keys []string) (bool, error) {
	keys = seenStorageKeys(uniqueNonEmpty(keys))
	if len(keys) == 0 {
		return false, nil
	}
	args := make([]any, len(keys))
	for i, key := range keys {
		args[i] = key
	}
	var one int
	err := s.QueryRow(ctx, `SELECT 1 FROM mautrix_xmpp_seen WHERE dedup_key IN (`+placeholders(len(keys))+`) AND state = 2 LIMIT 1`, args...).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("check committed inbound identifiers: %w", err)
	}
	return true, nil
}
