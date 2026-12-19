package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"go.mau.fi/util/dbutil"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/contacts"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
)

func lifecycleBoolInt(v bool) int {
	if v {
		return 1
	}
	return 0
}

const contactColumns = `account, jid, accepted, pending_in, needs_accept, needs_subscribe, needs_revoke,
	subscribed_to, subscribed_from, subscribe_pending`

func (s *SQLStore) scanContact(row rowScanner) (*contacts.Record, error) {
	var rec contacts.Record
	var account, jid string
	var accepted, pendingIn, needsAccept, needsSubscribe, needsRevoke, subscribedTo, subscribedFrom, subscribePending int
	err := row.Scan(&account, &jid, &accepted, &pendingIn, &needsAccept, &needsSubscribe, &needsRevoke,
		&subscribedTo, &subscribedFrom, &subscribePending)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	parsedAccount, err := identity.ParseJID(account)
	if err != nil {
		return nil, fmt.Errorf("stored contact has invalid account: %w", err)
	}
	parsedJID, err := identity.ParseJID(jid)
	if err != nil {
		return nil, fmt.Errorf("stored contact has invalid JID: %w", err)
	}
	rec = contacts.Record{
		JID: parsedJID.Bare(), Exists: true, Accepted: accepted != 0, PendingIn: pendingIn != 0,
		NeedsAccept: needsAccept != 0, NeedsSubscribe: needsSubscribe != 0, NeedsRevoke: needsRevoke != 0,
		SubscribedTo: subscribedTo != 0, SubscribedFrom: subscribedFrom != 0, SubscribePending: subscribePending != 0,
	}
	if parsedAccount.Bare().String() != account {
		return nil, fmt.Errorf("stored contact account is not bare")
	}
	return &rec, nil
}

// MutateContact applies mutate to the latest record inside a transaction.
func (s *SQLStore) MutateContact(ctx context.Context, account identity.JID, jid identity.JID, mutate func(*contacts.Record)) (*contacts.Record, error) {
	if mutate == nil {
		return nil, errors.New("contact mutation is nil")
	}
	account = account.Bare()
	jid = jid.Bare()
	if account.IsZero() || jid.IsZero() {
		return nil, errors.New("contact mutation requires account and JID")
	}
	var result *contacts.Record
	err := s.DoTxn(ctx, nil, func(ctx context.Context) error {
		rec, err := s.scanContact(s.QueryRow(ctx, `SELECT `+contactColumns+` FROM mautrix_xmpp_contacts WHERE account = $1 AND jid = $2`,
			account.String(), jid.String()))
		if err != nil {
			return fmt.Errorf("read contact: %w", err)
		}
		if rec == nil {
			rec = &contacts.Record{JID: jid}
		}
		mutate(rec)
		rec.JID = rec.JID.Bare()
		if !rec.JID.EqualBare(jid) {
			return errors.New("contact mutation changed the JID")
		}
		if err := rec.Validate(); err != nil {
			return err
		}
		_, err = s.Exec(ctx, `INSERT INTO mautrix_xmpp_contacts (`+contactColumns+`, updated_at)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
			ON CONFLICT (account, jid) DO UPDATE SET
				accepted = excluded.accepted, pending_in = excluded.pending_in,
				needs_accept = excluded.needs_accept, needs_subscribe = excluded.needs_subscribe,
				needs_revoke = excluded.needs_revoke, subscribed_to = excluded.subscribed_to,
				subscribed_from = excluded.subscribed_from, subscribe_pending = excluded.subscribe_pending,
				updated_at = excluded.updated_at`,
			account.String(), jid.String(), lifecycleBoolInt(rec.Accepted), lifecycleBoolInt(rec.PendingIn),
			lifecycleBoolInt(rec.NeedsAccept), lifecycleBoolInt(rec.NeedsSubscribe), lifecycleBoolInt(rec.NeedsRevoke),
			lifecycleBoolInt(rec.SubscribedTo), lifecycleBoolInt(rec.SubscribedFrom), lifecycleBoolInt(rec.SubscribePending), timeToDB(time.Now()))
		if err != nil {
			return fmt.Errorf("write contact: %w", err)
		}
		copy := *rec
		result = &copy
		return nil
	})
	if err != nil {
		return nil, err
	}
	return result, nil
}

func (s *SQLStore) GetContact(ctx context.Context, account identity.JID, jid identity.JID) (*contacts.Record, error) {
	rec, err := s.scanContact(s.QueryRow(ctx, `SELECT `+contactColumns+` FROM mautrix_xmpp_contacts WHERE account = $1 AND jid = $2`,
		account.Bare().String(), jid.Bare().String()))
	if err != nil {
		return nil, fmt.Errorf("read contact: %w", err)
	}
	return rec, nil
}

func (s *SQLStore) ListContacts(ctx context.Context, account identity.JID) ([]contacts.Record, error) {
	rows, err := s.Query(ctx, `SELECT `+contactColumns+` FROM mautrix_xmpp_contacts WHERE account = $1 ORDER BY jid`, account.Bare().String())
	if err != nil {
		return nil, fmt.Errorf("list contacts: %w", err)
	}
	defer rows.Close()
	var out []contacts.Record
	for rows.Next() {
		rec, err := s.scanContact(rows)
		if err != nil {
			return nil, fmt.Errorf("scan contact: %w", err)
		}
		if rec != nil {
			out = append(out, *rec)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate contacts: %w", err)
	}
	return out, nil
}

type SpaceState struct {
	LoginID        string
	RoomID         string
	EverJoined     bool
	InviteSent     bool
	Rejoin         bool
	Generation     int64
	SuppressInvite bool
	Attempts       int
	NextAttempt    time.Time
	LastError      string
}

func (s *SQLStore) EnsureSpace(ctx context.Context, loginID, roomID string) error {
	_, err := s.Exec(ctx, `INSERT INTO mautrix_xmpp_spaces
		(login_id, space_room, updated_at) VALUES ($1, $2, $3)
		ON CONFLICT (login_id) DO UPDATE SET space_room = excluded.space_room, updated_at = excluded.updated_at
		WHERE mautrix_xmpp_spaces.space_room <> excluded.space_room`,
		loginID, roomID, timeToDB(time.Now()))
	if err != nil {
		return fmt.Errorf("ensure personal space state: %w", err)
	}
	return nil
}

func (s *SQLStore) GetSpace(ctx context.Context, loginID string) (*SpaceState, error) {
	var st SpaceState
	var ever, invite, rejoin, suppress int
	var next int64
	err := s.QueryRow(ctx, `SELECT login_id, space_room, ever_joined, invite_pending, rejoin_pending,
		generation, suppress_invite, attempts, next_attempt, last_error FROM mautrix_xmpp_spaces WHERE login_id = $1`, loginID).
		Scan(&st.LoginID, &st.RoomID, &ever, &invite, &rejoin, &st.Generation, &suppress, &st.Attempts, &next, &st.LastError)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read personal space state: %w", err)
	}
	st.EverJoined, st.InviteSent, st.Rejoin = ever != 0, invite != 0, rejoin != 0
	st.SuppressInvite = suppress != 0
	st.NextAttempt = timeFromDB(next)
	return &st, nil
}

func (s *SQLStore) SaveSpace(ctx context.Context, st SpaceState) error {
	_, err := s.Exec(ctx, `INSERT INTO mautrix_xmpp_spaces
		(login_id, space_room, ever_joined, invite_pending, rejoin_pending, generation, suppress_invite, attempts, next_attempt, last_error, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
		ON CONFLICT (login_id) DO UPDATE SET
			space_room = excluded.space_room, ever_joined = excluded.ever_joined,
			invite_pending = excluded.invite_pending, rejoin_pending = excluded.rejoin_pending,
			generation = excluded.generation, suppress_invite = excluded.suppress_invite, attempts = excluded.attempts, next_attempt = excluded.next_attempt,
			last_error = excluded.last_error, updated_at = excluded.updated_at`,
		st.LoginID, st.RoomID, lifecycleBoolInt(st.EverJoined), lifecycleBoolInt(st.InviteSent), lifecycleBoolInt(st.Rejoin),
		st.Generation, lifecycleBoolInt(st.SuppressInvite), st.Attempts, timeToDB(st.NextAttempt), st.LastError, timeToDB(time.Now()))
	if err != nil {
		return fmt.Errorf("save personal space state: %w", err)
	}
	return nil
}

// MutateSpace applies a state transition transactionally. This prevents a
// membership event and a background reconciliation pass from overwriting each
// other with stale whole-row snapshots.
func (s *SQLStore) MutateSpace(ctx context.Context, loginID, roomID string, mutate func(*SpaceState)) (*SpaceState, error) {
	if mutate == nil {
		return nil, errors.New("space mutation is nil")
	}
	var result SpaceState
	err := s.DoTxn(ctx, nil, func(ctx context.Context) error {
		var st SpaceState
		var ever, invite, rejoin, suppress int
		var next int64
		err := s.QueryRow(ctx, `SELECT login_id, space_room, ever_joined, invite_pending, rejoin_pending,
			generation, suppress_invite, attempts, next_attempt, last_error FROM mautrix_xmpp_spaces WHERE login_id = $1`, loginID).
			Scan(&st.LoginID, &st.RoomID, &ever, &invite, &rejoin, &st.Generation, &suppress, &st.Attempts, &next, &st.LastError)
		if errors.Is(err, sql.ErrNoRows) {
			st = SpaceState{LoginID: loginID, RoomID: roomID}
		} else if err != nil {
			return err
		} else if roomID != "" {
			st.RoomID = roomID
		}
		if st.RoomID == "" {
			return errors.New("personal space state requires a room ID")
		}
		st.EverJoined, st.InviteSent, st.Rejoin = ever != 0, invite != 0, rejoin != 0
		st.SuppressInvite = suppress != 0
		st.NextAttempt = timeFromDB(next)
		mutate(&st)
		_, err = s.Exec(ctx, `INSERT INTO mautrix_xmpp_spaces
			(login_id, space_room, ever_joined, invite_pending, rejoin_pending, generation, suppress_invite, attempts, next_attempt, last_error, updated_at)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
			ON CONFLICT (login_id) DO UPDATE SET
				space_room = excluded.space_room, ever_joined = excluded.ever_joined,
				invite_pending = excluded.invite_pending, rejoin_pending = excluded.rejoin_pending,
				generation = excluded.generation, suppress_invite = excluded.suppress_invite, attempts = excluded.attempts, next_attempt = excluded.next_attempt,
				last_error = excluded.last_error, updated_at = excluded.updated_at`,
			st.LoginID, st.RoomID, lifecycleBoolInt(st.EverJoined), lifecycleBoolInt(st.InviteSent), lifecycleBoolInt(st.Rejoin),
			st.Generation, lifecycleBoolInt(st.SuppressInvite), st.Attempts, timeToDB(st.NextAttempt), st.LastError, timeToDB(time.Now()))
		if err != nil {
			return err
		}
		result = st
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("mutate personal space state: %w", err)
	}
	return &result, nil
}

func (s *SQLStore) GetSpaceByRoom(ctx context.Context, roomID string) (*SpaceState, error) {
	var loginID string
	err := s.QueryRow(ctx, `SELECT login_id FROM mautrix_xmpp_spaces WHERE space_room = $1 LIMIT 1`, roomID).Scan(&loginID)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("find personal space by room: %w", err)
	}
	return s.GetSpace(ctx, loginID)
}

func (s *SQLStore) ListSpaces(ctx context.Context) ([]SpaceState, error) {
	rows, err := s.Query(ctx, `SELECT login_id, space_room, ever_joined, invite_pending, rejoin_pending,
		generation, suppress_invite, attempts, next_attempt, last_error FROM mautrix_xmpp_spaces ORDER BY login_id`)
	if err != nil {
		return nil, fmt.Errorf("list personal spaces: %w", err)
	}
	defer rows.Close()
	var out []SpaceState
	for rows.Next() {
		var st SpaceState
		var ever, invite, rejoin, suppress int
		var next int64
		if err := rows.Scan(&st.LoginID, &st.RoomID, &ever, &invite, &rejoin, &st.Generation, &suppress, &st.Attempts, &next, &st.LastError); err != nil {
			return nil, fmt.Errorf("scan personal space: %w", err)
		}
		st.EverJoined, st.InviteSent, st.Rejoin = ever != 0, invite != 0, rejoin != 0
		st.SuppressInvite = suppress != 0
		st.NextAttempt = timeFromDB(next)
		out = append(out, st)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate personal spaces: %w", err)
	}
	return out, nil
}

func (s *SQLStore) DeleteSpace(ctx context.Context, loginID string) error {
	_, err := s.Exec(ctx, `DELETE FROM mautrix_xmpp_spaces WHERE login_id = $1`, loginID)
	if err != nil {
		return fmt.Errorf("delete personal space state: %w", err)
	}
	return nil
}

type Channel struct {
	LoginID  string
	PortalID string
	Receiver string
	RoomID   string
	Kind     string
	Peer     string
	InSpace  bool
}

func (s *SQLStore) SaveChannel(ctx context.Context, ch Channel) error {
	_, err := s.Exec(ctx, `INSERT INTO mautrix_xmpp_channels
		(login_id, portal_id, receiver, mxid, kind, peer, in_space, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
		ON CONFLICT (login_id, portal_id) DO UPDATE SET
			receiver = excluded.receiver, mxid = excluded.mxid, kind = excluded.kind,
			peer = excluded.peer, updated_at = excluded.updated_at`,
		ch.LoginID, ch.PortalID, ch.Receiver, ch.RoomID, ch.Kind, ch.Peer, lifecycleBoolInt(ch.InSpace), timeToDB(time.Now()))
	if err != nil {
		return fmt.Errorf("save channel state: %w", err)
	}
	return nil
}

func (s *SQLStore) SetChannelInSpace(ctx context.Context, loginID, portalID string, inSpace bool) error {
	_, err := s.Exec(ctx, `UPDATE mautrix_xmpp_channels SET in_space = $1, updated_at = $2
		WHERE login_id = $3 AND portal_id = $4`, lifecycleBoolInt(inSpace), timeToDB(time.Now()), loginID, portalID)
	if err != nil {
		return fmt.Errorf("update channel space membership: %w", err)
	}
	return nil
}

func (s *SQLStore) ListChannels(ctx context.Context, loginID string, onlyInSpace bool) ([]Channel, error) {
	query := `SELECT login_id, portal_id, receiver, mxid, kind, peer, in_space
		FROM mautrix_xmpp_channels WHERE login_id = $1`
	if onlyInSpace {
		query += ` AND in_space = 1`
	}
	query += ` ORDER BY portal_id`
	rows, err := s.Query(ctx, query, loginID)
	if err != nil {
		return nil, fmt.Errorf("list channels: %w", err)
	}
	defer rows.Close()
	var out []Channel
	for rows.Next() {
		var ch Channel
		var inSpace int
		if err := rows.Scan(&ch.LoginID, &ch.PortalID, &ch.Receiver, &ch.RoomID, &ch.Kind, &ch.Peer, &inSpace); err != nil {
			return nil, fmt.Errorf("scan channel: %w", err)
		}
		ch.InSpace = inSpace != 0
		out = append(out, ch)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate channels: %w", err)
	}
	return out, nil
}

func (s *SQLStore) DeleteChannel(ctx context.Context, loginID, portalID string) error {
	_, err := s.Exec(ctx, `DELETE FROM mautrix_xmpp_channels WHERE login_id = $1 AND portal_id = $2`, loginID, portalID)
	if err != nil {
		return fmt.Errorf("delete channel state: %w", err)
	}
	return nil
}

type CleanupJob struct {
	ID          string
	LoginID     string
	Account     string
	Payload     []byte
	Attempts    int
	NextAttempt time.Time
	LeaseUntil  time.Time
	LastError   string
	CreatedAt   time.Time
	UpdatedAt   time.Time
}

func (s *SQLStore) EnqueueCleanupJob(ctx context.Context, job CleanupJob) error {
	now := time.Now().UTC()
	if job.CreatedAt.IsZero() {
		job.CreatedAt = now
	}
	job.UpdatedAt = now
	_, err := s.Exec(ctx, `INSERT INTO mautrix_xmpp_cleanup_jobs
		(id, login_id, account, payload, attempts, next_attempt, lease_until, last_error, created_at, updated_at)
		VALUES ($1, $2, $3, $4, 0, $5, 0, '', $6, $7)
		ON CONFLICT (id) DO NOTHING`,
		job.ID, job.LoginID, job.Account, string(job.Payload), timeToDB(now), timeToDB(job.CreatedAt), timeToDB(job.UpdatedAt))
	if err != nil {
		return fmt.Errorf("enqueue logout cleanup: %w", err)
	}
	return nil
}

func (s *SQLStore) HasCleanupJob(ctx context.Context, loginID string) (bool, error) {
	var one int
	err := s.QueryRow(ctx, `SELECT 1 FROM mautrix_xmpp_cleanup_jobs WHERE login_id = $1 LIMIT 1`, loginID).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("check logout cleanup: %w", err)
	}
	return true, nil
}

func (s *SQLStore) ClaimCleanupJobs(ctx context.Context, now time.Time, limit int) ([]CleanupJob, error) {
	if limit <= 0 {
		return nil, nil
	}
	nowDB := timeToDB(now)
	lease := timeToDB(now.Add(5 * time.Minute))
	var jobs []CleanupJob
	err := s.DoTxn(ctx, nil, func(ctx context.Context) error {
		query := `SELECT id, login_id, account, payload, attempts, next_attempt, lease_until, last_error, created_at, updated_at
			FROM mautrix_xmpp_cleanup_jobs
			WHERE next_attempt <= $1 AND (lease_until = 0 OR lease_until <= $2)
			ORDER BY created_at, id LIMIT $3`
		if s.Dialect == dbutil.Postgres {
			query += ` FOR UPDATE SKIP LOCKED`
		}
		rows, err := s.Query(ctx, query, nowDB, nowDB, limit)
		if err != nil {
			return err
		}
		for rows.Next() {
			var job CleanupJob
			var payload, account string
			var next, leaseUntil, created, updated int64
			if err := rows.Scan(&job.ID, &job.LoginID, &account, &payload, &job.Attempts,
				&next, &leaseUntil, &job.LastError, &created, &updated); err != nil {
				rows.Close()
				return err
			}
			job.Account = account
			job.Payload = []byte(payload)
			job.NextAttempt, job.LeaseUntil = timeFromDB(next), timeFromDB(leaseUntil)
			job.CreatedAt, job.UpdatedAt = timeFromDB(created), timeFromDB(updated)
			jobs = append(jobs, job)
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return err
		}
		if err := rows.Close(); err != nil {
			return err
		}
		for i := range jobs {
			res, err := s.Exec(ctx, `UPDATE mautrix_xmpp_cleanup_jobs SET lease_until = $1, updated_at = $2
				WHERE id = $3 AND next_attempt <= $4 AND (lease_until = 0 OR lease_until <= $5)`,
				lease, nowDB, jobs[i].ID, nowDB, nowDB)
			if err != nil {
				return err
			}
			if n, _ := res.RowsAffected(); n != 1 {
				jobs[i].ID = ""
			} else {
				jobs[i].LeaseUntil = timeFromDB(lease)
			}
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("claim logout cleanup: %w", err)
	}
	claimed := jobs[:0]
	for _, job := range jobs {
		if job.ID != "" {
			claimed = append(claimed, job)
		}
	}
	return claimed, nil
}

func (s *SQLStore) UpdateCleanupJob(ctx context.Context, job CleanupJob) error {
	_, err := s.Exec(ctx, `UPDATE mautrix_xmpp_cleanup_jobs
		SET payload = $1, attempts = $2, next_attempt = $3, lease_until = $4, last_error = $5, updated_at = $6
		WHERE id = $7`,
		string(job.Payload), job.Attempts, timeToDB(job.NextAttempt), timeToDB(job.LeaseUntil), job.LastError, timeToDB(time.Now()), job.ID)
	if err != nil {
		return fmt.Errorf("update logout cleanup: %w", err)
	}
	return nil
}

func (s *SQLStore) DeleteCleanupJob(ctx context.Context, id string) error {
	_, err := s.Exec(ctx, `DELETE FROM mautrix_xmpp_cleanup_jobs WHERE id = $1`, id)
	if err != nil {
		return fmt.Errorf("finish logout cleanup: %w", err)
	}
	return nil
}
