package reliability

import (
	"context"
	"errors"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
)

// MemoryStore is a concurrency-safe implementation used in tests and in the
// development mode without a database. It is NOT durable across restarts.
type seenState uint8

const (
	seenPending seenState = iota + 1
	seenDelivered
)

type MemoryStore struct {
	mu      sync.Mutex
	jobs    map[string]Job
	seen    map[string]seenState
	origins map[string]struct{}
	mucs    map[string]MUCSubscription
	cursors map[string]string
}

func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		jobs:    make(map[string]Job),
		seen:    make(map[string]seenState),
		origins: make(map[string]struct{}),
		mucs:    make(map[string]MUCSubscription),
		cursors: make(map[string]string),
	}
}

var (
	_ Outbox      = (*MemoryStore)(nil)
	_ Deduper     = (*MemoryStore)(nil)
	_ EchoStore   = (*MemoryStore)(nil)
	_ MUCStore    = (*MemoryStore)(nil)
	_ CursorStore = (*MemoryStore)(nil)
)

func echoKey(account identity.JID, chat, originID string) string {
	return account.Bare().String() + "\x00" + chat + "\x00" + originID
}

func (m *MemoryStore) MarkBridgeOrigin(_ context.Context, account identity.JID, chat, originID string) error {
	if account.IsZero() || chat == "" || originID == "" {
		return errors.New("bridge origin mark requires account, chat and origin ID")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.origins[echoKey(account, chat, originID)] = struct{}{}
	return nil
}

func (m *MemoryStore) IsBridgeOrigin(_ context.Context, account identity.JID, chat, originID string) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	_, ok := m.origins[echoKey(account, chat, originID)]
	return ok, nil
}

func (m *MemoryStore) Enqueue(_ context.Context, job Job) error {
	if err := job.Validate(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, exists := m.jobs[job.ID]; exists {
		return nil
	}
	job.Payload = append([]byte(nil), job.Payload...)
	m.jobs[job.ID] = job
	return nil
}

func (m *MemoryStore) ClaimDue(_ context.Context, account identity.JID, now time.Time, limit int) ([]Job, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if limit <= 0 {
		return nil, nil
	}
	candidates := make([]Job, 0)
	for _, job := range m.jobs {
		if !job.Account.Bare().EqualBare(account.Bare()) {
			continue
		}
		due := (job.State == JobQueued && !job.NextAttempt.After(now)) ||
			(job.State == JobSending && !job.LeaseUntil.After(now))
		if due {
			candidates = append(candidates, job)
		}
	}
	sort.Slice(candidates, func(i, j int) bool {
		a, b := candidates[i], candidates[j]
		if !a.NextAttempt.Equal(b.NextAttempt) {
			return a.NextAttempt.Before(b.NextAttempt)
		}
		if !a.CreatedAt.Equal(b.CreatedAt) {
			return a.CreatedAt.Before(b.CreatedAt)
		}
		return a.ID < b.ID
	})
	if len(candidates) > limit {
		candidates = candidates[:limit]
	}
	claimed := make([]Job, len(candidates))
	for i, job := range candidates {
		job.State = JobSending
		job.Attempts++
		job.LeaseUntil = now.Add(ClaimDuration)
		job.UpdatedAt = now
		m.jobs[job.ID] = job
		claimed[i] = job
	}
	return claimed, nil
}

func (m *MemoryStore) Complete(_ context.Context, id, receipt string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	job, ok := m.jobs[id]
	if !ok {
		return ErrJobNotFound
	}
	if job.State == JobSent {
		return nil
	}
	if job.State != JobSending {
		return ErrJobFinished
	}
	job.State, job.Receipt, job.LastError = JobSent, receipt, ""
	job.UpdatedAt = time.Now().UTC()
	m.jobs[id] = job
	return nil
}

func (m *MemoryStore) Retry(_ context.Context, id string, at time.Time, cause string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	job, ok := m.jobs[id]
	if !ok {
		return ErrJobNotFound
	}
	if job.State != JobSending {
		return ErrJobFinished
	}
	job.State, job.NextAttempt, job.LastError = JobQueued, at, cause
	job.LeaseUntil = time.Time{}
	job.UpdatedAt = time.Now().UTC()
	m.jobs[id] = job
	return nil
}

func (m *MemoryStore) DeadLetter(_ context.Context, id, cause string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	job, ok := m.jobs[id]
	if !ok {
		return ErrJobNotFound
	}
	if job.State == JobDead {
		return nil
	}
	if job.State != JobSending && job.State != JobQueued {
		return ErrJobFinished
	}
	job.State, job.LastError = JobDead, cause
	job.LeaseUntil = time.Time{}
	job.UpdatedAt = time.Now().UTC()
	m.jobs[id] = job
	return nil
}

func (m *MemoryStore) Get(_ context.Context, id string) (Job, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	job, ok := m.jobs[id]
	if !ok {
		return Job{}, ErrJobNotFound
	}
	job.Payload = append([]byte(nil), job.Payload...)
	return job, nil
}

func uniqueKeys(keys []string) []string {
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

func (m *MemoryStore) Claim(_ context.Context, keys []string, _ time.Time) (bool, error) {
	keys = uniqueKeys(keys)
	if len(keys) == 0 {
		return true, nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, key := range keys {
		if m.seen[key] == seenDelivered {
			return false, nil
		}
	}
	for _, key := range keys {
		m.seen[key] = seenPending
	}
	return true, nil
}

func (m *MemoryStore) Commit(_ context.Context, keys []string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, key := range uniqueKeys(keys) {
		m.seen[key] = seenDelivered
	}
	return nil
}

func (m *MemoryStore) Release(_ context.Context, keys []string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, key := range uniqueKeys(keys) {
		if m.seen[key] == seenPending {
			delete(m.seen, key)
		}
	}
	return nil
}

func cursorKey(account identity.JID, scope string) string {
	return account.Bare().String() + "\x00" + scope
}

func (m *MemoryStore) GetCursor(_ context.Context, account identity.JID, scope string) (string, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	value, ok := m.cursors[cursorKey(account, scope)]
	return value, ok, nil
}

func (m *MemoryStore) SetCursor(_ context.Context, account identity.JID, scope, value string) error {
	if account.IsZero() || scope == "" {
		return errors.New("cursor requires account and scope")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.cursors[cursorKey(account, scope)] = value
	return nil
}

func mucKey(account identity.JID, room identity.JID) string {
	return account.Bare().String() + "\x00" + room.Bare().String()
}

func (m *MemoryStore) PutMUC(_ context.Context, account identity.JID, sub MUCSubscription) error {
	if account.IsZero() || sub.Room.IsZero() || sub.Nick == "" {
		return errors.New("MUC subscription requires account, room and nick")
	}
	sub.Room = sub.Room.Bare()
	m.mu.Lock()
	defer m.mu.Unlock()
	m.mucs[mucKey(account, sub.Room)] = sub
	return nil
}

func (m *MemoryStore) DeleteMUC(_ context.Context, account identity.JID, room identity.JID) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.mucs, mucKey(account, room))
	return nil
}

func (m *MemoryStore) ListMUCs(_ context.Context, account identity.JID) ([]MUCSubscription, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	prefix := account.Bare().String() + "\x00"
	out := make([]MUCSubscription, 0)
	for key, sub := range m.mucs {
		if strings.HasPrefix(key, prefix) {
			out = append(out, sub)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Room.String() < out[j].Room.String() })
	return out, nil
}

func (m *MemoryStore) ListCursors(_ context.Context, account identity.JID) ([]Cursor, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	prefix := account.Bare().String() + "\x00"
	out := make([]Cursor, 0)
	for key, value := range m.cursors {
		if strings.HasPrefix(key, prefix) {
			out = append(out, Cursor{Scope: strings.TrimPrefix(key, prefix), Value: value})
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Scope < out[j].Scope })
	return out, nil
}
