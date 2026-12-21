package presence

import (
	"strings"
	"testing"
	"unicode/utf8"
)

func TestTrackerAggregatesResourcesAndPriority(t *testing.T) {
	tr := New()
	if got := tr.Summary("alice@example.org"); got.Known || got.Online {
		t.Fatalf("new tracker summary = %+v", got)
	}
	tr.Update("Alice@Example.org", "phone", true, "away", "walking", "", 5)
	tr.Update("alice@example.org", "laptop", true, "", "working", "", 10)
	got := tr.Summary("alice@example.org")
	if !got.Known || !got.Online || got.Status != "working" || got.Priority != 10 || got.ResourceCount != 2 {
		t.Fatalf("aggregate = %+v", got)
	}
	tr.Update("alice@example.org", "laptop", false, "", "", "", 0)
	got = tr.Summary("alice@example.org")
	if !got.Online || got.Status != "walking" || got.Show != "away" || got.Priority != 5 || got.ResourceCount != 1 {
		t.Fatalf("after one resource left = %+v", got)
	}
	tr.Update("alice@example.org", "", false, "", "", "", 0)
	got = tr.Summary("alice@example.org")
	if !got.Known || got.Online || got.ResourceCount != 0 {
		t.Fatalf("after bare unavailable = %+v", got)
	}
}

func TestTrackerNewestResourceOverridesOtherShows(t *testing.T) {
	tr := New()
	// The newest online client wins over an older high-priority away client.
	tr.Update("alice@example.org", "a-away", true, "away", "old", "", 100)
	tr.Update("alice@example.org", "phone", true, "", "here", "", -10)
	got := tr.Summary("alice@example.org")
	if !got.Online || got.Show != "" || got.Status != "here" || got.Priority != -10 {
		t.Fatalf("newest online resource was masked by away resource: %+v", got)
	}
	// A newer away transition must be reflected even while another resource
	// remains online, so the latest user action is always visible.
	tr.Update("alice@example.org", "phone", true, "away", "idle", "", -10)
	got = tr.Summary("alice@example.org")
	if got.Show != "away" || got.Status != "idle" {
		t.Fatalf("newest away state was masked by online resource: %+v", got)
	}
	// Switching among away/xa/dnd is also represented by the newest resource.
	tr.Update("alice@example.org", "phone", true, "xa", "gone", "", -10)
	got = tr.Summary("alice@example.org")
	if got.Show != "xa" || got.Status != "gone" {
		t.Fatalf("newest xa state = %+v", got)
	}
	tr.Update("alice@example.org", "phone", true, "dnd", "busy", "", -10)
	got = tr.Summary("alice@example.org")
	if got.Show != "dnd" || got.Status != "busy" {
		t.Fatalf("newest dnd state = %+v", got)
	}
	tr.Update("alice@example.org", "phone", true, "chat", "available", "", -10)
	got = tr.Summary("alice@example.org")
	if got.Show != "chat" || got.Status != "available" {
		t.Fatalf("newest chat state = %+v", got)
	}
}

func TestTrackerNewestResourceProvidesStatusMessage(t *testing.T) {
	tr := New()
	// Equal priorities: lexical resource order must not pin an old status.
	tr.Update("alice@example.org", "a-old", true, "", "old status", "", 0)
	tr.Update("alice@example.org", "z-phone", true, "", "new status", "", 0)
	got := tr.Summary("alice@example.org")
	if got.Status != "new status" || got.Show != "" {
		t.Fatalf("status message did not follow newest resource: %+v", got)
	}
	// Even a higher priority on the older resource cannot hide later changes.
	tr.Update("alice@example.org", "a-old", true, "", "high priority status", "", 50)
	got = tr.Summary("alice@example.org")
	if got.Status != "high priority status" || got.Priority != 50 {
		t.Fatalf("newest online update was not selected: %+v", got)
	}
	tr.Update("alice@example.org", "z-phone", true, "chat", "latest", "", -50)
	got = tr.Summary("alice@example.org")
	if got.Status != "latest" || got.Show != "chat" || got.Priority != -50 {
		t.Fatalf("latest update was not selected: %+v", got)
	}
	// Removing the newest resource falls back to the remaining one.
	tr.Update("alice@example.org", "z-phone", false, "", "", "", 0)
	got = tr.Summary("alice@example.org")
	if got.Status != "high priority status" || got.Show != "" || got.Priority != 50 {
		t.Fatalf("fallback summary = %+v", got)
	}
}

func TestTrackerNormalizesAndBoundsInput(t *testing.T) {
	tr := New()
	tr.Update("alice@example.org", "desktop", true, "bogus", strings.Repeat("x", MaxStatusBytes+50), "", 999)
	got := tr.Summary("alice@example.org")
	if got.Show != "" || got.Priority != 0 || len(got.Status) > MaxStatusBytes {
		t.Fatalf("not normalized: %+v", got)
	}
	for i := 0; i < MaxBareJIDs+50; i++ {
		tr.Update(string(rune('a'+i%26))+string(rune('a'+(i/26)%26))+"@example.org", "r", true, "", "", "", 0)
	}
	if len(tr.resources) > MaxBareJIDs {
		t.Fatalf("resources = %d, max %d", len(tr.resources), MaxBareJIDs)
	}
	tr.Reset()
	if got := tr.Summary("alice@example.org"); got.Known {
		t.Fatalf("reset left state: %+v", got)
	}
}

func TestNormalizeStatusProducesBoundedXMLSafeUTF8(t *testing.T) {
	if got := NormalizeStatus("  work\x00\x07\u0085\ufffe\nnow\t "); got != "work\nnow" {
		t.Fatalf("control characters were not removed: %q", got)
	}
	invalid := strings.Repeat("\xff", MaxStatusBytes)
	got := NormalizeStatus(invalid)
	if len(got) > MaxStatusBytes || !utf8.ValidString(got) {
		t.Fatalf("invalid input expanded past limit: len=%d valid=%v", len(got), utf8.ValidString(got))
	}
	multibyte := NormalizeStatus(strings.Repeat("é", MaxStatusBytes))
	if len(multibyte) > MaxStatusBytes || !utf8.ValidString(multibyte) {
		t.Fatalf("multibyte status was cut mid-rune: len=%d valid=%v", len(multibyte), utf8.ValidString(multibyte))
	}
}

func TestResourcePartsRemainCaseSensitive(t *testing.T) {
	tr := New()
	tr.Update("alice@example.org", "Phone", true, "", "", "", 1)
	tr.Update("alice@example.org", "phone", true, "", "", "", 2)
	if got := tr.Summary("alice@example.org"); got.ResourceCount != 2 || got.Priority != 2 {
		t.Fatalf("resource parts were folded: %+v", got)
	}
	tr.Update("alice@example.org", "Phone", false, "", "", "", 0)
	if got := tr.Summary("alice@example.org"); got.ResourceCount != 1 || got.Priority != 2 {
		t.Fatalf("wrong resource removed: %+v", got)
	}
}

func TestForgetRemovesKnownOfflineMarker(t *testing.T) {
	tr := New()
	tr.Update("alice@example.org", "phone", false, "", "", "", 0)
	if got := tr.Summary("alice@example.org"); !got.Known || got.Online {
		t.Fatalf("unavailable summary = %+v", got)
	}
	tr.Forget("Alice@Example.org")
	if got := tr.Summary("alice@example.org"); got.Known {
		t.Fatalf("forgotten contact remained known: %+v", got)
	}
}

func TestParseModeAndOwnPresencePolicy(t *testing.T) {
	for input, want := range map[string]Mode{"auto": ModeAuto, " ONLINE ": ModeOnline, "Away": ModeAway} {
		got, ok := ParseMode(input)
		if !ok || got != want {
			t.Errorf("ParseMode(%q) = %q, %v; want %q", input, got, ok, want)
		}
	}
	for _, input := range []string{"", "offline", "dnd"} {
		if _, ok := ParseMode(input); ok {
			t.Errorf("ParseMode(%q) accepted", input)
		}
	}
	base := Options{Show: "chat", Status: "base", Priority: 4}
	offline := MatrixState{Presence: MatrixPresenceOffline, Status: "gone"}
	got := OwnPresence(ModeAuto, offline, base)
	if got.Show != "away" || got.Status != "gone" || got.Priority != 4 {
		t.Fatalf("auto offline = %+v", got)
	}
	got = OwnPresence(ModeAuto, MatrixState{Presence: MatrixPresenceUnavailable}, base)
	if got.Show != "away" || got.Status != "base" {
		t.Fatalf("auto unavailable = %+v", got)
	}
	got = OwnPresence(ModeAuto, MatrixState{Presence: MatrixPresenceOnline, Status: "here"}, base)
	if got.Show != "chat" || got.Status != "here" || got.Priority != 4 {
		t.Fatalf("auto online = %+v", got)
	}
	got = OwnPresence(ModeAuto, MatrixState{}, base)
	if got != base {
		t.Fatalf("auto unknown = %+v, want base %+v", got, base)
	}
	if got := OwnPresence(ModeOnline, offline, base); got.Show != "chat" || got.Status != "base" {
		t.Fatalf("online override = %+v", got)
	}
	if got := OwnPresence(ModeAway, MatrixState{Presence: MatrixPresenceOnline}, base); got.Show != "away" || got.Status != "base" {
		t.Fatalf("away override = %+v", got)
	}
}

func TestMatrixStateMapping(t *testing.T) {
	cases := map[Summary]MatrixState{
		{}:            {Presence: MatrixPresenceOffline},
		{Known: true}: {Presence: MatrixPresenceOffline},
		{Known: true, Online: true, Status: "working"}:           {Presence: MatrixPresenceOnline, Status: "working"},
		{Known: true, Online: true, Show: "chat", Status: "hi"}:  {Presence: MatrixPresenceOnline, Status: "Chat: hi"},
		{Known: true, Online: true, Show: "away", Status: "brb"}: {Presence: MatrixPresenceUnavailable, Status: "Away: brb"},
		{Known: true, Online: true, Show: "xa"}:                  {Presence: MatrixPresenceUnavailable, Status: "Extended away"},
		{Known: true, Online: true, Show: "dnd"}:                 {Presence: MatrixPresenceUnavailable, Status: "Do not disturb"},
		{Known: true, Online: true, Show: "dnd", Status: "busy"}: {Presence: MatrixPresenceUnavailable, Status: "Do not disturb: busy"},
	}
	for summary, want := range cases {
		if got := MatrixStateForSummary(summary); got != want {
			t.Errorf("MatrixStateForSummary(%+v) = %+v, want %+v", summary, got, want)
		}
	}
	if got := NormalizeMatrixPresence("unavailable"); got != MatrixPresenceUnavailable {
		t.Fatalf("normalize unavailable = %q", got)
	}
	if got := NormalizeMatrixPresence("bogus"); got != MatrixPresenceUnknown {
		t.Fatalf("normalize bogus = %q", got)
	}
}

func TestMatrixStateMappingDistinguishesShowStates(t *testing.T) {
	status := "same status"
	seen := make(map[MatrixState]string)
	for _, show := range []string{"", "chat", "away", "xa", "dnd"} {
		state := MatrixStateForSummary(Summary{Known: true, Online: true, Show: show, Status: status})
		if previous, exists := seen[state]; exists {
			t.Fatalf("show %q and %q mapped to identical Matrix state %+v", previous, show, state)
		}
		seen[state] = show
	}
	long := MatrixStateForSummary(Summary{
		Known: true, Online: true, Show: "dnd", Status: strings.Repeat("é", MaxStatusBytes),
	})
	if len(long.Status) > MaxStatusBytes || !utf8.ValidString(long.Status) || !strings.HasPrefix(long.Status, "Do not disturb: ") {
		t.Fatalf("bounded DND status = %q (len %d, valid %v)", long.Status, len(long.Status), utf8.ValidString(long.Status))
	}
}

func TestAdvertisedNicknameFollowsAvailableResources(t *testing.T) {
	tracker := New()
	tracker.Update("alice@example.org", "phone", true, "", "", "Alice Phone", 5)
	tracker.Update("alice@example.org", "laptop", true, "", "", "", 10)
	if got := tracker.AdvertisedNickname("alice@example.org"); got != "Alice Phone" {
		t.Fatalf("aggregated nickname = %q", got)
	}
	tracker.Update("alice@example.org", "phone", true, "", "", "", 5)
	if got := tracker.AdvertisedNickname("alice@example.org"); got != "" {
		t.Fatalf("nickname after resource cleared = %q", got)
	}
	tracker.Update("alice@example.org", "b", true, "", "", "B", 5)
	tracker.Update("alice@example.org", "a", true, "", "", "A", 5)
	if got := tracker.AdvertisedNickname("alice@example.org"); got != "A" {
		t.Fatalf("tie-break nickname = %q", got)
	}
	tracker.Update("alice@example.org", "b", true, "", "", "B", 6)
	if got := tracker.AdvertisedNickname("alice@example.org"); got != "B" {
		t.Fatalf("priority nickname = %q", got)
	}
	tracker.Update("alice@example.org", "b", false, "", "", "", 0)
	if got := tracker.AdvertisedNickname("alice@example.org"); got != "A" {
		t.Fatalf("nickname after unavailable = %q", got)
	}
}
