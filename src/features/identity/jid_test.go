package identity

import "testing"

func TestParseJIDNormalizesBarePartsOnly(t *testing.T) {
	j, err := ParseJID("Alice@Example.COM/Phone")
	if err != nil {
		t.Fatal(err)
	}
	if got, want := j.String(), "alice@example.com/Phone"; got != want {
		t.Fatalf("String() = %q, want %q", got, want)
	}
	if got, want := j.Bare().String(), "alice@example.com"; got != want {
		t.Fatalf("Bare() = %q, want %q", got, want)
	}
	if !j.Bare().EqualBare(MustParseJID("ALICE@example.com/Other")) {
		t.Fatal("bare comparison should ignore local case and resources")
	}
}

func TestParseJIDRejectsMalformedInput(t *testing.T) {
	for _, input := range []string{
		"", "@example.com", "alice@", "alice@example.com/",
		"alice @example.com", "example.com/",
	} {
		if _, err := ParseJID(input); err == nil {
			t.Errorf("ParseJID(%q) succeeded, want error", input)
		}
	}
}

func TestDomainOnlyJID(t *testing.T) {
	j, err := ParseJID("Example.COM")
	if err != nil {
		t.Fatal(err)
	}
	if j.Local != "" || j.Domain != "example.com" {
		t.Fatalf("unexpected JID: %#v", j)
	}
}

func TestMessageIDSeparatesComponents(t *testing.T) {
	ids := map[string]bool{}
	for _, id := range []string{
		MessageID(StableID("ab", "c")),
		MessageID(StableID("a", "bc")),
		MessageID(StableID("a", "b", "c")),
		MessageID(StableID("a", "b")),
	} {
		if ids[id] {
			t.Fatalf("collision in %q", id)
		}
		ids[id] = true
	}
	if len(MessageID("")) != 0 {
		t.Fatal("empty key must produce an empty ID")
	}
}

func TestOccupantIDsDoNotCollideWithRealJIDs(t *testing.T) {
	room := MustParseJID("room@conference.example.com")
	occ := OccupantUserID(room, "alice@example.com")
	real := UserID(MustParseJID("alice@example.com"))
	if occ == real {
		t.Fatal("occupant and real-JID ghosts must use distinct namespaces")
	}
	if occ == OccupantUserID(room, "alice/example.com") {
		t.Fatal("occupant IDs must be unambiguous")
	}
}
