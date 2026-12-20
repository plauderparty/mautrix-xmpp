package store

import (
	"context"
	"testing"
	"time"

	"github.com/rs/zerolog"
)

func TestUserPreferenceLifecycleAndPersistence(t *testing.T) {
	ctx := context.Background()
	s, db := newSQLStore(t)
	now := time.Unix(1_700_000_000, 123).UTC()
	if value, ok, err := s.GetUserPreference(ctx, "@alice:test", "language"); err != nil || ok || value != "" {
		t.Fatalf("missing preference = %q, %v, %v", value, ok, err)
	}
	if err := s.SetUserPreference(ctx, "@alice:test", "language", "de", now); err != nil {
		t.Fatal(err)
	}
	if value, ok, err := s.GetUserPreference(ctx, "@alice:test", "language"); err != nil || !ok || value != "de" {
		t.Fatalf("stored preference = %q, %v, %v", value, ok, err)
	}
	// Preferences are isolated by MXID and preference name.
	if value, ok, err := s.GetUserPreference(ctx, "@bob:test", "language"); err != nil || ok || value != "" {
		t.Fatalf("other user's preference = %q, %v, %v", value, ok, err)
	}
	if value, ok, err := s.GetUserPreference(ctx, "@alice:test", "other"); err != nil || ok || value != "" {
		t.Fatalf("other preference = %q, %v, %v", value, ok, err)
	}
	if err := s.SetUserPreference(ctx, "@alice:test", "language", "en", now.Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	// A new store over the same database observes the committed value.
	restarted := New(db, zerolog.Nop())
	if value, ok, err := restarted.GetUserPreference(ctx, "@alice:test", "language"); err != nil || !ok || value != "en" {
		t.Fatalf("reloaded preference = %q, %v, %v", value, ok, err)
	}
	if err := restarted.DeleteUserPreference(ctx, "@alice:test", "language"); err != nil {
		t.Fatal(err)
	}
	if value, ok, err := restarted.GetUserPreference(ctx, "@alice:test", "language"); err != nil || ok || value != "" {
		t.Fatalf("deleted preference = %q, %v, %v", value, ok, err)
	}
	// Deleting an absent preference is idempotent.
	if err := restarted.DeleteUserPreference(ctx, "@alice:test", "language"); err != nil {
		t.Fatal(err)
	}
}

func TestUserPreferenceRejectsInvalidInputs(t *testing.T) {
	ctx := context.Background()
	s, _ := newSQLStore(t)
	for _, tc := range []struct {
		mxid, name, value string
	}{
		{"", "language", "de"},
		{" ", "language", "de"},
		{"@alice:test", "", "de"},
		{"@alice:test", " ", "de"},
		{"@alice:test", "language", ""},
	} {
		if err := s.SetUserPreference(ctx, tc.mxid, tc.name, tc.value, time.Now()); err == nil {
			t.Errorf("SetUserPreference(%q, %q, %q) accepted invalid input", tc.mxid, tc.name, tc.value)
		}
	}
	if _, _, err := s.GetUserPreference(ctx, "", "language"); err == nil {
		t.Error("GetUserPreference accepted an empty MXID")
	}
	if err := s.DeleteUserPreference(ctx, "@alice:test", ""); err == nil {
		t.Error("DeleteUserPreference accepted an empty preference name")
	}
}
