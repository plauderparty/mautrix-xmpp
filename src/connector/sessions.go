package connector

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/xmpp/conn"
)

// encryptedSessionStore keeps the resumable stream identifier encrypted at
// rest. Possession of the identifier plus access to the account stream can
// resume without another SASL exchange, so it is treated as a credential.
type encryptedSessionStore struct {
	main *Connector
}

var _ xmppconn.ResumptionStore = (*encryptedSessionStore)(nil)

func (s *encryptedSessionStore) aad(account identity.JID) []byte {
	return []byte("xmpp-stream-session\x00" + account.Bare().String())
}

func (s *encryptedSessionStore) LoadResumableSession(ctx context.Context, account identity.JID) (*xmppconn.ResumableSession, error) {
	login := account.Bare().String()
	sealed, expiry, err := s.main.Store.LoadStreamSession(ctx, login, time.Now().UTC())
	if err != nil || sealed == "" {
		return nil, err
	}
	if s.main.box == nil {
		return nil, errors.New("stream session encryption key is unavailable")
	}
	plain, err := s.main.box.Open(sealed, s.aad(account))
	if err != nil {
		_ = s.main.Store.DeleteStreamSession(ctx, login)
		return nil, err
	}
	var session xmppconn.ResumableSession
	if err := json.Unmarshal(plain, &session); err != nil {
		_ = s.main.Store.DeleteStreamSession(ctx, login)
		return nil, err
	}
	session.ExpiresAt = expiry
	if session.Account != login {
		_ = s.main.Store.DeleteStreamSession(ctx, login)
		return nil, errors.New("stored stream session belongs to another account")
	}
	return &session, nil
}

func (s *encryptedSessionStore) SaveResumableSession(ctx context.Context, account identity.JID, session xmppconn.ResumableSession) error {
	if s.main.box == nil {
		return errors.New("stream session encryption key is unavailable")
	}
	plain, err := json.Marshal(session)
	if err != nil {
		return err
	}
	sealed, err := s.main.box.Seal(plain, s.aad(account))
	if err != nil {
		return err
	}
	return s.main.Store.SaveStreamSession(ctx, account.Bare().String(), sealed, session.ExpiresAt)
}

func (s *encryptedSessionStore) DeleteResumableSession(ctx context.Context, account identity.JID) error {
	return s.main.Store.DeleteStreamSession(ctx, account.Bare().String())
}
