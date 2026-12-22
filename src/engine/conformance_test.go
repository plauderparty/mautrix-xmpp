package engine

import (
	"context"
	"testing"
	"time"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/messaging"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/xmpp/wire"
)

func TestForgedEnvelopesAreNotDelivered(t *testing.T) {
	parallelTest(t)
	conn := newFakeConn()
	e, _, sink, _ := newTestEngine(conn)
	startEngine(t, e)
	eventually(t, "connection", func() bool { return e.connection() != nil })

	forgedCarbon := xmppwire.New(xmppwire.NSClient, "message").SetAttr("from", "attacker@example.org").SetAttr("to", "me@example.com").SetAttr("type", "chat")
	received := xmppwire.New(xmppwire.NSCarbons, "received")
	forwarded := xmppwire.New(xmppwire.NSForward, "forwarded")
	inner := xmppwire.New(xmppwire.NSClient, "message").SetAttr("from", "victim@example.org/phone").SetAttr("to", "me@example.com").SetAttr("type", "chat")
	inner.Add(xmppwire.WithText(xmppwire.NSClient, "body", "spoofed carbon"))
	forwarded.Add(inner)
	received.Add(forwarded)
	forgedCarbon.Add(received)
	conn.in <- forgedCarbon

	forgedMAM := xmppwire.New(xmppwire.NSClient, "message").SetAttr("from", "attacker@example.org").SetAttr("to", "me@example.com")
	result := xmppwire.New(xmppwire.NSMAM, "result").SetAttr("queryid", "not-active").SetAttr("id", "arc")
	fwd := xmppwire.New(xmppwire.NSForward, "forwarded")
	inner2 := xmppwire.New(xmppwire.NSClient, "message").SetAttr("from", "victim@example.org").SetAttr("to", "me@example.com").SetAttr("type", "chat")
	inner2.Add(xmppwire.WithText(xmppwire.NSClient, "body", "spoofed archive"))
	fwd.Add(inner2)
	result.Add(fwd)
	forgedMAM.Add(result)
	conn.in <- forgedMAM

	conn.in <- directMessage("legit")
	eventually(t, "legitimate message", func() bool { return sink.count() == 1 })
	sink.mu.Lock()
	defer sink.mu.Unlock()
	if sink.events[0].Body != "hello" || sink.events[0].Sender.String() != peer.String() {
		t.Fatalf("delivered event = %#v", sink.events[0])
	}
}

func TestMAMRejectsResultFromWrongArchiveDuringActiveQuery(t *testing.T) {
	parallelTest(t)
	conn := newFakeConn()
	conn.onSend = func(stanza *xmppwire.Element) {
		query := stanza.Child(xmppwire.NSMAM, "query")
		if query == nil {
			return
		}
		queryID := query.Attr("queryid")
		go func() {
			forged := xmppwire.New(xmppwire.NSClient, "message").SetAttr("from", "attacker@example.org").SetAttr("to", "me@example.com")
			res := xmppwire.New(xmppwire.NSMAM, "result").SetAttr("queryid", queryID).SetAttr("id", "arc-forged")
			fwd := xmppwire.New(xmppwire.NSForward, "forwarded")
			inner := xmppwire.New(xmppwire.NSClient, "message").SetAttr("from", "victim@example.org/phone").SetAttr("to", "me@example.com").SetAttr("type", "chat")
			inner.Add(xmppwire.WithText(xmppwire.NSClient, "body", "forged"))
			fwd.Add(inner)
			res.Add(fwd)
			forged.Add(res)
			conn.in <- forged

			valid := xmppwire.New(xmppwire.NSClient, "message").SetAttr("from", account.String()).SetAttr("to", "me@example.com")
			res = xmppwire.New(xmppwire.NSMAM, "result").SetAttr("queryid", queryID).SetAttr("id", "arc-valid")
			fwd = xmppwire.New(xmppwire.NSForward, "forwarded")
			inner = xmppwire.New(xmppwire.NSClient, "message").SetAttr("from", peer.String()+"/phone").SetAttr("to", "me@example.com").SetAttr("type", "chat")
			inner.Add(xmppwire.WithText(xmppwire.NSClient, "body", "valid archive"))
			fwd.Add(inner)
			res.Add(fwd)
			valid.Add(res)
			conn.in <- valid
			conn.in <- mamFinResult(account.String(), queryID, true, "arc-valid", "arc-valid", "1")
		}()
	}
	e, _, sink, _ := newTestEngine(conn)
	startEngine(t, e)
	eventually(t, "connection", func() bool { return e.connection() != nil })
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	res, err := e.FetchMAM(ctx, messaging.DirectChat(peer), "")
	if err != nil {
		t.Fatal(err)
	}
	if !res.Complete || res.Last != "arc-valid" || sink.count() != 1 {
		t.Fatalf("result=%#v sink=%d", res, sink.count())
	}
	sink.mu.Lock()
	defer sink.mu.Unlock()
	if sink.events[0].Body != "valid archive" {
		t.Fatalf("forged archive event leaked: %#v", sink.events[0])
	}
}

func TestUnsupportedIQSetGetsProperErrorResponse(t *testing.T) {
	parallelTest(t)
	conn := newFakeConn()
	e, _, _, _ := newTestEngine(conn)
	startEngine(t, e)
	eventually(t, "connection", func() bool { return e.connection() != nil })
	req := xmppwire.New(xmppwire.NSClient, "iq").SetAttr("type", "set").SetAttr("id", "set-1").
		SetAttr("from", "peer@example.org/phone").SetAttr("to", account.String()+"/bridge")
	payload := xmppwire.New("urn:example:test", "thing")
	req.Add(payload)
	conn.in <- req
	deadline := time.After(time.Second)
	for {
		select {
		case resp := <-conn.sent:
			if resp.Name.Local != "iq" || resp.Attr("id") != "set-1" {
				continue
			}
			if resp.Attr("type") != "error" || resp.Attr("to") != "peer@example.org/phone" ||
				resp.Attr("from") != account.String()+"/bridge" {
				t.Fatalf("IQ response addressing = %#v", resp)
			}
			if resp.Child("urn:example:test", "thing") == nil {
				t.Fatal("IQ error omitted original payload")
			}
			return
		case <-deadline:
			t.Fatal("unsupported IQ set received no error response")
		}
	}
}
