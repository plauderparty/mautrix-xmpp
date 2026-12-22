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
	subscribed_to, subscribed_from, subscribe_pending, roster_name, advertised_nick, advertised_status`

func (s *SQLStore) scanContact(row rowScanner) (*contacts.Record, error) {
	var rec contacts.Record
	var account, jid string
	var accepted, pendingIn, needsAccept, needsSubscribe, needsRevoke, subscribedTo, subscribedFrom, subscribePending int
	var rosterName, advertisedNick, advertisedStatus string
	err := row.Scan(&account, &jid, &accepted, &pendingIn, &needsAccept, &needsSubscribe, &needsRevoke,
		&subscribedTo, &subscribedFrom, &subscribePending, &rosterName, &advertisedNick, &advertisedStatus)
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
		RosterName: rosterName, AdvertisedNick: advertisedNick, AdvertisedStatus: advertisedStatus,
	}
	if parsedAccount.Bare().String() != account {
		return nil, fmt.Errorf("stored contact account is not bare")
	}
	return &rec, nil
}

func contactRecordEqual(a, b contacts.Record) bool {
	return a.JID.EqualBare(b.JID) &&
		a.Accepted == b.Accepted && a.PendingIn == b.PendingIn &&
		a.NeedsAccept == b.NeedsAccept && a.NeedsSubscribe == b.NeedsSubscribe && a.NeedsRevoke == b.NeedsRevoke &&
		a.SubscribedTo == b.SubscribedTo && a.SubscribedFrom == b.SubscribedFrom && a.SubscribePending == b.SubscribePending &&
		a.RosterName == b.RosterName && a.AdvertisedNick == b.AdvertisedNick && a.AdvertisedStatus == b.AdvertisedStatus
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
		selectQuery := `SELECT ` + contactColumns + ` FROM mautrix_xmpp_contacts WHERE account = $1 AND jid = $2`
		if s.Dialect == dbutil.Postgres {
			selectQuery += ` FOR UPDATE`
		}
		rec, err := s.scanContact(s.QueryRow(ctx, selectQuery, account.String(), jid.String()))
		if err != nil {
			return fmt.Errorf("read contact: %w", err)
		}
		existed := rec != nil
		if rec == nil {
			// Lock a concrete row even when the contact does not exist yet.
			// Two first-contact mutations would otherwise both read an empty
			// snapshot and the later upsert would silently discard the first
			// transition. A conflicting insert waits for the winning
			// transaction; the following locked select observes its committed
			// state.
			res, err := s.Exec(ctx, `INSERT INTO mautrix_xmpp_contacts (`+contactColumns+`, updated_at)
				VALUES ($1, $2, 0, 0, 0, 0, 0, 0, 0, 0, '', '', '', $3)
				ON CONFLICT (account, jid) DO NOTHING`,
				account.String(), jid.String(), timeToDB(time.Now()))
			if err != nil {
				return fmt.Errorf("reserve contact row: %w", err)
			}
			inserted, err := res.RowsAffected()
			if err != nil {
				return fmt.Errorf("check contact row reservation: %w", err)
			}
			existed = inserted == 0
			rec, err = s.scanContact(s.QueryRow(ctx, selectQuery, account.String(), jid.String()))
			if err != nil {
				return fmt.Errorf("read reserved contact: %w", err)
			}
			if rec == nil {
				return errors.New("reserved contact row disappeared")
			}
		}
		// A reservation row written by this mutation is not an existing
		// contact: callbacks must still observe whether this mutation created
		// the record.
		rec.Exists = existed
		before := *rec
		mutate(rec)
		rec.JID = rec.JID.Bare()
		if !rec.JID.EqualBare(jid) {
			return errors.New("contact mutation changed the JID")
		}
		if err := rec.Validate(); err != nil {
			return err
		}
		if existed && contactRecordEqual(before, *rec) {
			copy := *rec
			result = &copy
			return nil
		}
		_, err = s.Exec(ctx, `INSERT INTO mautrix_xmpp_contacts (`+contactColumns+`, updated_at)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)
			ON CONFLICT (account, jid) DO UPDATE SET
				accepted = excluded.accepted, pending_in = excluded.pending_in,
				needs_accept = excluded.needs_accept, needs_subscribe = excluded.needs_subscribe,
				needs_revoke = excluded.needs_revoke, subscribed_to = excluded.subscribed_to,
				subscribed_from = excluded.subscribed_from, subscribe_pending = excluded.subscribe_pending,
				roster_name = excluded.roster_name, advertised_nick = excluded.advertised_nick, advertised_status = excluded.advertised_status,
				updated_at = excluded.updated_at`,
			account.String(), jid.String(), lifecycleBoolInt(rec.Accepted), lifecycleBoolInt(rec.PendingIn),
			lifecycleBoolInt(rec.NeedsAccept), lifecycleBoolInt(rec.NeedsSubscribe), lifecycleBoolInt(rec.NeedsRevoke),
			lifecycleBoolInt(rec.SubscribedTo), lifecycleBoolInt(rec.SubscribedFrom), lifecycleBoolInt(rec.SubscribePending),
			rec.RosterName, rec.AdvertisedNick, rec.AdvertisedStatus, timeToDB(time.Now()))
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
	InviteRejected bool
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

func scanSpace(row rowScanner) (*SpaceState, error) {
	var st SpaceState
	var ever, invite, rejoin, rejected int
	var next int64
	err := row.Scan(&st.LoginID, &st.RoomID, &ever, &invite, &rejoin, &st.Generation, &rejected, &st.Attempts, &next, &st.LastError)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	st.EverJoined, st.InviteSent, st.Rejoin = ever != 0, invite != 0, rejoin != 0
	st.InviteRejected = rejected != 0
	st.NextAttempt = timeFromDB(next)
	return &st, nil
}

func (s *SQLStore) GetSpace(ctx context.Context, loginID string) (*SpaceState, error) {
	st, err := scanSpace(s.QueryRow(ctx, `SELECT login_id, space_room, ever_joined, invite_pending, rejoin_pending,
		generation, invite_rejected, attempts, next_attempt, last_error FROM mautrix_xmpp_spaces WHERE login_id = $1`, loginID))
	if err != nil {
		return nil, fmt.Errorf("read personal space state: %w", err)
	}
	return st, nil
}

func spaceStateEqual(a, b SpaceState) bool {
	return a.LoginID == b.LoginID && a.RoomID == b.RoomID &&
		a.EverJoined == b.EverJoined && a.InviteSent == b.InviteSent && a.Rejoin == b.Rejoin &&
		a.Generation == b.Generation && a.InviteRejected == b.InviteRejected &&
		a.Attempts == b.Attempts && a.NextAttempt.Equal(b.NextAttempt) && a.LastError == b.LastError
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
		selectQuery := `SELECT login_id, space_room, ever_joined, invite_pending, rejoin_pending,
			generation, invite_rejected, attempts, next_attempt, last_error FROM mautrix_xmpp_spaces WHERE login_id = $1`
		if s.Dialect == dbutil.Postgres {
			selectQuery += ` FOR UPDATE`
		}
		st, err := scanSpace(s.QueryRow(ctx, selectQuery, loginID))
		if err != nil {
			return err
		}
		existed := st != nil
		if st == nil {
			// Reserve a row so concurrent first mutations serialize on it.
			res, err := s.Exec(ctx, `INSERT INTO mautrix_xmpp_spaces
				(login_id, space_room, updated_at) VALUES ($1, $2, $3)
				ON CONFLICT (login_id) DO NOTHING`, loginID, roomID, timeToDB(time.Now()))
			if err != nil {
				return fmt.Errorf("reserve personal space state: %w", err)
			}
			inserted, err := res.RowsAffected()
			if err != nil {
				return fmt.Errorf("check personal space reservation: %w", err)
			}
			existed = inserted == 0
			st, err = scanSpace(s.QueryRow(ctx, selectQuery, loginID))
			if err != nil {
				return err
			}
			if st == nil {
				return errors.New("reserved personal space row disappeared")
			}
		}
		var before SpaceState
		if existed {
			before = *st
		}
		if roomID != "" {
			st.RoomID = roomID
		}
		if st.RoomID == "" {
			return errors.New("personal space state requires a room ID")
		}
		mutate(st)
		if existed && spaceStateEqual(before, *st) {
			result = *st
			return nil
		}
		_, err = s.Exec(ctx, `INSERT INTO mautrix_xmpp_spaces
			(login_id, space_room, ever_joined, invite_pending, rejoin_pending, generation, invite_rejected, attempts, next_attempt, last_error, updated_at)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
			ON CONFLICT (login_id) DO UPDATE SET
				space_room = excluded.space_room, ever_joined = excluded.ever_joined,
				invite_pending = excluded.invite_pending, rejoin_pending = excluded.rejoin_pending,
				generation = excluded.generation, invite_rejected = excluded.invite_rejected, attempts = excluded.attempts, next_attempt = excluded.next_attempt,
				last_error = excluded.last_error, updated_at = excluded.updated_at`,
			st.LoginID, st.RoomID, lifecycleBoolInt(st.EverJoined), lifecycleBoolInt(st.InviteSent), lifecycleBoolInt(st.Rejoin),
			st.Generation, lifecycleBoolInt(st.InviteRejected), st.Attempts, timeToDB(st.NextAttempt), st.LastError, timeToDB(time.Now()))
		if err != nil {
			return err
		}
		result = *st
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
		generation, invite_rejected, attempts, next_attempt, last_error FROM mautrix_xmpp_spaces ORDER BY login_id`)
	if err != nil {
		return nil, fmt.Errorf("list personal spaces: %w", err)
	}
	defer rows.Close()
	var out []SpaceState
	for rows.Next() {
		var st SpaceState
		var ever, invite, rejoin, rejected int
		var next int64
		if err := rows.Scan(&st.LoginID, &st.RoomID, &ever, &invite, &rejoin, &st.Generation, &rejected, &st.Attempts, &next, &st.LastError); err != nil {
			return nil, fmt.Errorf("scan personal space: %w", err)
		}
		st.EverJoined, st.InviteSent, st.Rejoin = ever != 0, invite != 0, rejoin != 0
		st.InviteRejected = rejected != 0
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
	InSpace  bool
}

// SaveChannel records a known portal without changing its current membership.
func (s *SQLStore) SaveChannel(ctx context.Context, ch Channel) error {
	_, err := s.Exec(ctx, `INSERT INTO mautrix_xmpp_channels
		(login_id, portal_id, in_space, updated_at) VALUES ($1, $2, 0, $3)
		ON CONFLICT (login_id, portal_id) DO NOTHING`,
		ch.LoginID, ch.PortalID, timeToDB(time.Now()))
	if err != nil {
		return fmt.Errorf("save channel state: %w", err)
	}
	return nil
}

func (s *SQLStore) SetChannelInSpace(ctx context.Context, loginID, portalID string, inSpace bool) error {
	_, err := s.Exec(ctx, `UPDATE mautrix_xmpp_channels SET in_space = $1, updated_at = $2
		WHERE login_id = $3 AND portal_id = $4 AND in_space <> $1`,
		lifecycleBoolInt(inSpace), timeToDB(time.Now()), loginID, portalID)
	if err != nil {
		return fmt.Errorf("update channel space membership: %w", err)
	}
	return nil
}

func (s *SQLStore) ListChannels(ctx context.Context, loginID string) ([]Channel, error) {
	rows, err := s.Query(ctx, `SELECT login_id, portal_id, in_space
		FROM mautrix_xmpp_channels WHERE login_id = $1 ORDER BY portal_id`, loginID)
	if err != nil {
		return nil, fmt.Errorf("list channels: %w", err)
	}
	defer rows.Close()
	var out []Channel
	for rows.Next() {
		var ch Channel
		var inSpace int
		if err := rows.Scan(&ch.LoginID, &ch.PortalID, &inSpace); err != nil {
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

type CleanupJob struct {
	ID          string
	LoginID     string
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
		(id, login_id, payload, attempts, next_attempt, lease_until, last_error, created_at, updated_at)
		VALUES ($1, $2, $3, 0, $4, 0, '', $5, $6)
		ON CONFLICT (id) DO NOTHING`,
		job.ID, job.LoginID, string(job.Payload), timeToDB(now), timeToDB(job.CreatedAt), timeToDB(job.UpdatedAt))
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
	// Match ClaimDue: avoid opening a write transaction on empty polls.
	var one int
	err := s.QueryRow(ctx, `SELECT 1 FROM mautrix_xmpp_cleanup_jobs
		WHERE next_attempt <= $1 AND (lease_until = 0 OR lease_until <= $2) LIMIT 1`,
		nowDB, nowDB).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	} else if err != nil {
		return nil, fmt.Errorf("check logout cleanup jobs: %w", err)
	}
	var jobs []CleanupJob
	err = s.DoTxn(ctx, nil, func(ctx context.Context) error {
		query := `SELECT id, login_id, payload, attempts, next_attempt, lease_until, last_error, created_at, updated_at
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
			var payload string
			var next, leaseUntil, created, updated int64
			if err := rows.Scan(&job.ID, &job.LoginID, &payload, &job.Attempts,
				&next, &leaseUntil, &job.LastError, &created, &updated); err != nil {
				rows.Close()
				return err
			}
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
