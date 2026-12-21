package nick

import (
	"testing"

	xmppwire "github.com/mautrix-xmpp/mautrix-xmpp/src/xmpp/wire"
)

func TestDecodePresenceRequiresNickNamespace(t *testing.T) {
	presence := xmppwire.New(xmppwire.NSClient, "presence")
	presence.Add(xmppwire.WithText(NS, "nick", "Alice"))
	if got := DecodePresence(presence); got != "Alice" {
		t.Fatalf("nickname = %q", got)
	}
	wrong := xmppwire.New(xmppwire.NSClient, "presence")
	wrong.Add(xmppwire.WithText("urn:example:other", "nick", "Mallory"))
	if got := DecodePresence(wrong); got != "" {
		t.Fatalf("wrong-namespace nickname = %q", got)
	}
	complex := xmppwire.New(xmppwire.NSClient, "presence")
	nick := xmppwire.New(NS, "nick")
	nick.Add(xmppwire.WithText(NS, "span", "Nested"))
	complex.Add(nick)
	if got := DecodePresence(complex); got != "" {
		t.Fatalf("nested nickname accepted: %q", got)
	}
}

func TestTrackerKeepsNicknameUntilOnlineResourcesStopAdvertising(t *testing.T) {
	tracker := NewTracker()
	tracker.Update("alice@example.org", "phone", "Alice Phone", 5, true)
	tracker.Update("alice@example.org", "laptop", "", 10, true)
	if got := tracker.Nickname("alice@example.org"); got != "Alice Phone" {
		t.Fatalf("aggregated nickname = %q", got)
	}
	// A higher-priority resource without a nickname does not hide one that is
	// still advertised by another resource.
	tracker.Update("alice@example.org", "phone", "", 5, true)
	if got := tracker.Nickname("alice@example.org"); got != "" {
		t.Fatalf("nickname after resource cleared = %q", got)
	}
	tracker.Update("alice@example.org", "phone", "Alice", 5, true)
	tracker.Update("alice@example.org", "phone", "", 0, false)
	if got := tracker.Nickname("alice@example.org"); got != "" {
		t.Fatalf("nickname after unavailable = %q", got)
	}
}

func TestTrackerPriorityAndTieBreak(t *testing.T) {
	tracker := NewTracker()
	tracker.Update("alice@example.org", "b", "B", 5, true)
	tracker.Update("alice@example.org", "a", "A", 5, true)
	if got := tracker.Nickname("alice@example.org"); got != "A" {
		t.Fatalf("tie-break nickname = %q", got)
	}
	tracker.Update("alice@example.org", "b", "B", 6, true)
	if got := tracker.Nickname("alice@example.org"); got != "B" {
		t.Fatalf("priority nickname = %q", got)
	}
	tracker.Reset()
	if got := tracker.Nickname("alice@example.org"); got != "" {
		t.Fatalf("reset nickname = %q", got)
	}
}
