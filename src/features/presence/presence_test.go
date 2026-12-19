package presence

import (
	"strings"
	"testing"
)

func TestTrackerAggregatesResourcesAndPriority(t *testing.T) {
	tr := New()
	if got := tr.Summary("alice@example.org"); got.Known || got.Online {
		t.Fatalf("new tracker summary = %+v", got)
	}
	tr.Update("Alice@Example.org", "phone", true, "away", "walking", 5)
	tr.Update("alice@example.org", "laptop", true, "", "working", 10)
	got := tr.Summary("alice@example.org")
	if !got.Known || !got.Online || got.Status != "working" || got.Priority != 10 || got.ResourceCount != 2 {
		t.Fatalf("aggregate = %+v", got)
	}
	tr.Update("alice@example.org", "laptop", false, "", "", 0)
	got = tr.Summary("alice@example.org")
	if !got.Online || got.Status != "walking" || got.Show != "away" || got.Priority != 5 || got.ResourceCount != 1 {
		t.Fatalf("after one resource left = %+v", got)
	}
	tr.Update("alice@example.org", "", false, "", "", 0)
	got = tr.Summary("alice@example.org")
	if !got.Known || got.Online || got.ResourceCount != 0 {
		t.Fatalf("after bare unavailable = %+v", got)
	}
}

func TestTrackerNormalizesAndBoundsInput(t *testing.T) {
	tr := New()
	tr.Update("alice@example.org", "desktop", true, "bogus", strings.Repeat("x", MaxStatusBytes+50), 999)
	got := tr.Summary("alice@example.org")
	if got.Show != "" || got.Priority != 0 || len(got.Status) > MaxStatusBytes {
		t.Fatalf("not normalized: %+v", got)
	}
	for i := 0; i < MaxBareJIDs+50; i++ {
		tr.Update(string(rune('a'+i%26))+string(rune('a'+(i/26)%26))+"@example.org", "r", true, "", "", 0)
	}
	if len(tr.resources) > MaxBareJIDs {
		t.Fatalf("resources = %d, max %d", len(tr.resources), MaxBareJIDs)
	}
	tr.Reset()
	if got := tr.Summary("alice@example.org"); got.Known {
		t.Fatalf("reset left state: %+v", got)
	}
}

func TestResourcePartsRemainCaseSensitive(t *testing.T) {
	tr := New()
	tr.Update("alice@example.org", "Phone", true, "", "", 1)
	tr.Update("alice@example.org", "phone", true, "", "", 2)
	if got := tr.Summary("alice@example.org"); got.ResourceCount != 2 || got.Priority != 2 {
		t.Fatalf("resource parts were folded: %+v", got)
	}
	tr.Update("alice@example.org", "Phone", false, "", "", 0)
	if got := tr.Summary("alice@example.org"); got.ResourceCount != 1 || got.Priority != 2 {
		t.Fatalf("wrong resource removed: %+v", got)
	}
}

func TestForgetRemovesKnownOfflineMarker(t *testing.T) {
	tr := New()
	tr.Update("alice@example.org", "phone", false, "", "", 0)
	if got := tr.Summary("alice@example.org"); !got.Known || got.Online {
		t.Fatalf("unavailable summary = %+v", got)
	}
	tr.Forget("Alice@Example.org")
	if got := tr.Summary("alice@example.org"); got.Known {
		t.Fatalf("forgotten contact remained known: %+v", got)
	}
}
