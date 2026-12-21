package store

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/decisions"
)

func TestSQLDecisionRequestsQueueAndPersistence(t *testing.T) {
	ctx := context.Background()
	s, _ := newSQLStore(t)
	base := time.Now().UTC().Truncate(time.Second)
	first := decisions.Request{
		ID: "first", Owner: "@alice:test", Account: "me@example.com", Kind: "example",
		Scope: "contact-scope", Payload: json.RawMessage(`{"value":1}`), DirectPeer: "peer@example.org",
		DestinationRoom: "!dm:test", CreatedAt: base,
	}
	second := first
	second.ID, second.Payload, second.CreatedAt = "second", json.RawMessage(`{"value":2}`), base.Add(time.Second)
	for _, req := range []decisions.Request{first, first, second} {
		if err := s.PutDecisionRequest(ctx, req); err != nil {
			t.Fatal(err)
		}
	}
	next, err := s.NextDecisionRequestForRoom(ctx, first.Owner, first.DestinationRoom)
	if err != nil || next == nil || next.ID != "first" || next.CreatedAt.Unix() != base.Unix() || string(next.Payload) != `{"value":1}` {
		t.Fatalf("next = %+v, err=%v", next, err)
	}
	if err := s.MarkDecisionRequestPresented(ctx, first.ID, first.DestinationRoom, "$prompt:test"); err != nil {
		t.Fatal(err)
	}
	if err := s.PutDecisionRequest(ctx, first); err != nil {
		t.Fatal(err)
	}
	presented, err := s.PresentedDecisionRequestInRoom(ctx, first.Owner, first.DestinationRoom)
	if err != nil || presented == nil || presented.ID != "first" || presented.PromptEventID != "$prompt:test" || !presented.Presented {
		t.Fatalf("presented = %+v, err=%v", presented, err)
	}
	next, err = s.NextDecisionRequestForRoom(ctx, first.Owner, first.DestinationRoom)
	if err != nil || next == nil || next.ID != "second" {
		t.Fatalf("second next = %+v, err=%v", next, err)
	}
	if err := s.DeleteDecisionRequest(ctx, first.ID); err != nil {
		t.Fatal(err)
	}
	if err := s.MarkDecisionRequestPresented(ctx, second.ID, "!bot:test", "$bot-prompt:test"); err != nil {
		t.Fatal(err)
	}
	list, err := s.ListDecisionRequestsForScope(ctx, first.Owner, first.Scope)
	if err != nil || len(list) != 1 || list[0].DestinationRoom != "!bot:test" || !list[0].Presented {
		t.Fatalf("list = %+v, err=%v", list, err)
	}
	if err := s.DeleteDecisionRequestsForAccount(ctx, first.Owner, first.Account); err != nil {
		t.Fatal(err)
	}
	list, err = s.ListDecisionRequestsForScope(ctx, first.Owner, first.Scope)
	if err != nil || len(list) != 0 {
		t.Fatalf("list after account delete = %+v, err=%v", list, err)
	}
}

func TestSQLDeletePortalDataRemovesMatchingDecisionRequests(t *testing.T) {
	ctx := context.Background()
	s, _ := newSQLStore(t)
	now := time.Now().UTC()
	for _, req := range []decisions.Request{
		{ID: "dm-peer", Owner: "@alice:test", Account: "me@example.com", Kind: "example", Scope: "scope-a", Payload: json.RawMessage(`{}`), DirectPeer: "peer@example.org", DestinationRoom: "!dm:test", CreatedAt: now},
		{ID: "dm-other", Owner: "@alice:test", Account: "me@example.com", Kind: "example", Scope: "scope-b", Payload: json.RawMessage(`{}`), DirectPeer: "other@example.org", DestinationRoom: "!other:test", CreatedAt: now},
	} {
		if err := s.PutDecisionRequest(ctx, req); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.DeletePortalData(ctx, acct, "dm:peer@example.org"); err != nil {
		t.Fatal(err)
	}
	if left, err := s.ListDecisionRequestsForScope(ctx, "@alice:test", "scope-a"); err != nil || len(left) != 0 {
		t.Fatalf("deleted portal decision requests = %+v, err=%v", left, err)
	}
	if left, err := s.ListDecisionRequestsForScope(ctx, "@alice:test", "scope-b"); err != nil || len(left) != 1 {
		t.Fatalf("unrelated decision requests = %+v, err=%v", left, err)
	}
}
