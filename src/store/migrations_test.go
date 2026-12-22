package store

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/rs/zerolog"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
)

func applyStoreSchema(t *testing.T, s *SQLStore, files ...string) {
	t.Helper()
	for _, name := range files {
		raw, err := schemaFS.ReadFile(name)
		if err != nil {
			t.Fatalf("read embedded %s: %v", name, err)
		}
		if _, err := s.Database.Exec(context.Background(), string(raw)); err != nil {
			t.Fatalf("apply %s: %v", name, err)
		}
	}
}

func TestSchemaUpgradesPreserveDataFromEveryReleasedVersion(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(1700000000, 0).UTC()
	for version := 1; version <= 4; version++ {
		t.Run(fmt.Sprintf("v%d", version), func(t *testing.T) {
			db := openTestDB(t)
			s := New(db, zerolog.Nop())
			files := []string{"schema.sql"}
			for n := 2; n <= version; n++ {
				files = append(files, fmt.Sprintf("schema_v%d.sql", n))
			}
			applyStoreSchema(t, s, files...)
			if _, err := s.Database.Exec(ctx, `CREATE TABLE mautrix_xmpp_version (version INTEGER, compat INTEGER)`); err != nil {
				t.Fatal(err)
			}
			if _, err := s.Database.Exec(ctx, `INSERT INTO mautrix_xmpp_version (version, compat) VALUES ($1, $1)`, version); err != nil {
				t.Fatal(err)
			}

			account := identity.MustParseJID("owner@example.org")
			peer := identity.MustParseJID("peer@example.org")
			job := testJob("old-job", account, now)
			if err := s.Enqueue(ctx, job); err != nil {
				t.Fatalf("seed outbox: %v", err)
			}
			created := time.Now().UTC()
			if _, err := s.Database.Exec(ctx, `INSERT INTO mautrix_xmpp_invites
				(login, room, inviter, password, remote_id, created_at, updated_at)
				VALUES ($1, $2, $3, $4, $5, $6, $7)`,
				"login", peer.String(), "inviter@example.org", "sealed", "remote-1",
				timeToDB(created), timeToDB(created)); err != nil {
				t.Fatalf("seed invite: %v", err)
			}
			if _, err := s.Database.Exec(ctx, `INSERT INTO mautrix_xmpp_contacts
				(account, jid, accepted, pending_in, needs_accept, needs_subscribe, needs_revoke,
				 subscribed_to, subscribed_from, subscribe_pending, updated_at)
				VALUES ($1, $2, 1, 0, 0, 0, 0, 1, 1, 0, $3)`,
				account.String(), peer.String(), timeToDB(now)); err != nil {
				t.Fatalf("seed contact: %v", err)
			}

			if err := s.Upgrade(ctx); err != nil {
				t.Fatalf("upgrade v%d: %v", version, err)
			}
			var gotVersion, gotCompat int
			if err := s.QueryRow(ctx, `SELECT version, compat FROM mautrix_xmpp_version`).Scan(&gotVersion, &gotCompat); err != nil {
				t.Fatal(err)
			}
			if gotVersion != 5 || gotCompat != 5 {
				t.Fatalf("version after upgrade = %d/%d, want 5/5", gotVersion, gotCompat)
			}
			gotJob, err := s.Get(ctx, job.ID)
			if err != nil || gotJob.State != job.State || string(gotJob.Payload) != string(job.Payload) {
				t.Fatalf("outbox job after upgrade = %#v, %v", gotJob, err)
			}
			contact, err := s.GetContact(ctx, account, peer)
			if err != nil || contact == nil || !contact.Accepted || contact.RosterName != "" || contact.AdvertisedNick != "" {
				t.Fatalf("contact after upgrade = %#v, %v", contact, err)
			}
			invite, err := s.GetInvite(ctx, "login", peer)
			if err != nil || invite == nil || invite.Password != "sealed" || invite.Direct {
				t.Fatalf("invite after upgrade = %#v, %v", invite, err)
			}
		})
	}
}
