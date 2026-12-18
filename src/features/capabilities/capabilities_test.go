package capabilities

import (
	"testing"
	"time"
)

func TestTableScopesExpiresAndInvalidatesEvidence(t *testing.T) {
	now := time.Unix(1000, 0)
	table := NewTable(func() time.Time { return now })
	table.Put(Set{
		Entity: "room@conference.example.org", Features: []Feature{MAM, MUCAvatar},
		ExpiresAt: now.Add(time.Minute),
	})
	if ok, known := table.Has("room@conference.example.org", MAM); !ok || !known {
		t.Fatalf("fresh capability = %v, %v", ok, known)
	}
	if ok, known := table.Has("other@conference.example.org", MAM); ok || known {
		t.Fatalf("capability leaked across entities: %v, %v", ok, known)
	}
	if ok, known := table.Has("room@conference.example.org", HTTPUpload); ok || !known {
		t.Fatalf("unsupported capability for known entity = %v, %v", ok, known)
	}
	now = now.Add(time.Minute)
	if ok, known := table.Has("room@conference.example.org", MAM); ok || known {
		t.Fatalf("expired capability = %v, %v", ok, known)
	}

	table.Put(Set{Entity: "a", Features: []Feature{MUC}, ExpiresAt: now.Add(time.Hour)})
	table.Put(Set{Entity: "b", Features: []Feature{XHTMLIM}, ExpiresAt: now.Add(time.Hour)})
	table.Invalidate("a")
	if _, known := table.Has("a", MUC); known {
		t.Fatal("Invalidate left the entity behind")
	}
	if supported, _ := table.Has("b", XHTMLIM); !supported {
		t.Fatal("Invalidate removed another entity")
	}
	table.InvalidateAll()
	if _, known := table.Has("b", XHTMLIM); known {
		t.Fatal("InvalidateAll left evidence behind")
	}

	var nilTable *Table
	if _, known := nilTable.Has("x", MAM); known {
		t.Fatal("nil table reported knowledge")
	}
	nilTable.Put(Set{Entity: "x"})
	nilTable.Invalidate("x")
	nilTable.InvalidateAll()
	table.Put(Set{})
	if _, known := table.Has("", MAM); known {
		t.Fatal("empty entity was stored")
	}
}
