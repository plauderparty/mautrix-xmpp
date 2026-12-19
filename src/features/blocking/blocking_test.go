package blocking

import (
	"testing"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
)

func TestEntryValidation(t *testing.T) {
	if err := (Entry{JID: identity.MustParseJID("peer@example.org"), Blocked: true}).Validate(); err != nil {
		t.Fatalf("valid blocked entry rejected: %v", err)
	}
	if err := (Entry{JID: identity.MustParseJID("peer@example.org"), Dirty: true}).Validate(); err != nil {
		t.Fatalf("valid pending unblock rejected: %v", err)
	}
	for _, entry := range []Entry{
		{Blocked: true},
		{},
		{JID: identity.MustParseJID("peer@example.org")},
	} {
		if err := entry.Validate(); err == nil {
			t.Errorf("invalid entry %#v accepted", entry)
		}
	}
}
