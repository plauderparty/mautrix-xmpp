package connector

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/messaging"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/xmpp/wire"
)

func TestBridgeOutboundMatrixGIFUsesURLBodyAndOOB(t *testing.T) {
	parallelTest(t)
	uploads := make(chan []byte, 4)
	getURL := ""
	uploadServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		data, _ := io.ReadAll(r.Body)
		uploads <- data
		w.WriteHeader(http.StatusCreated)
	}))
	defer uploadServer.Close()
	getURL = uploadServer.URL + "/get/holiday.gif"

	tb := newTestBridge(t, func(c *Config) {
		c.AllowHTTPAttachments = true
		c.UploadService = "upload.example.com"
	})
	client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
	peer := identity.MustParseJID("peer@example.org")
	chat := messaging.DirectChat(peer)
	if err := client.HandleEvent(tb.ctx, &messaging.Event{
		Kind: messaging.EventMessage, Account: client.Account, Chat: chat, Sender: peer,
		RemoteID: "remote-1", Body: "hello", Timestamp: time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}
	portal, err := tb.bridge.GetPortalByKey(tb.ctx, portalKey(client.UserLogin.ID, chat))
	if err != nil {
		t.Fatal(err)
	}
	conn := tb.replaceEngineWithTestConnection(client)
	conn.setSendHook(func(stanza *xmppwire.Element) {
		if stanza.Name.Local != "iq" || stanza.Attr("type") != "get" || stanza.Child(xmppwire.NSHTTPUpload, "request") == nil {
			return
		}
		reply := xmppwire.New(xmppwire.NSClient, "iq").SetAttr("type", "result").SetAttr("id", stanza.Attr("id")).SetAttr("from", "upload.example.com")
		slot := xmppwire.New(xmppwire.NSHTTPUpload, "slot")
		slot.Add(xmppwire.New(xmppwire.NSHTTPUpload, "put").SetAttr("url", uploadServer.URL+"/upload"))
		slot.Add(xmppwire.New(xmppwire.NSHTTPUpload, "get").SetAttr("url", getURL))
		reply.Add(slot)
		conn.enqueue(reply)
	})
	runCtx, cancel := context.WithCancel(tb.ctx)
	defer cancel()
	client.Connect(runCtx)
	defer client.Disconnect()
	waitDeadline := time.Now().Add(3 * time.Second)
	for !client.connected.Load() && time.Now().Before(waitDeadline) {
		time.Sleep(time.Millisecond)
	}
	if !client.connected.Load() {
		t.Fatal("engine did not reach connected state")
	}

	gifData := append([]byte("GIF89a"), bytes.Repeat([]byte{0x21, 0xf9, 0x04}, 32)...)
	tb.matrix.mu.Lock()
	tb.matrix.downloads["mxc://test/gif"] = gifData
	tb.matrix.mu.Unlock()
	content := &event.MessageEventContent{
		MsgType:  event.MsgImage,
		Body:     "holiday.gif",
		FileName: "holiday.gif",
		URL:      id.ContentURIString("mxc://test/gif"),
		// Deliberately omit Info to exercise nil-safe MIME/dimension handling.
	}
	resp, err := client.HandleMatrixMessage(tb.ctx, &bridgev2.MatrixMessage{
		MatrixEventBase: bridgev2.MatrixEventBase[*event.MessageEventContent]{
			Event:  &event.Event{ID: "$gif:test", Sender: "@alice:test", RoomID: portal.MXID},
			Portal: portal, Content: content,
		},
	})
	if err != nil || resp == nil || !resp.Pending {
		t.Fatalf("HandleMatrixMessage = %#v, %v", resp, err)
	}
	var stanza *xmppwire.Element
	waitDeadline = time.Now().Add(3 * time.Second)
	for time.Now().Before(waitDeadline) {
		for _, candidate := range conn.snapshot() {
			if candidate.Name.Local == "message" {
				stanza = candidate
				break
			}
		}
		if stanza != nil {
			break
		}
		time.Sleep(time.Millisecond)
	}
	if stanza == nil {
		t.Fatal("engine did not send the media message")
	}
	body := stanza.Child(xmppwire.NSClient, "body")
	if body == nil || body.Text != getURL {
		t.Fatalf("media body = %#v, want URL %q", body, getURL)
	}
	oob := stanza.Child(xmppwire.NSOOB, "x")
	if oob == nil || oob.Child(xmppwire.NSOOB, "url") == nil || oob.Child(xmppwire.NSOOB, "url").Text != getURL {
		t.Fatalf("media OOB = %#v", oob)
	}
	if oob.Attr("filename") != "holiday.gif" {
		t.Fatalf("media OOB filename = %q", oob.Attr("filename"))
	}
	select {
	case uploaded := <-uploads:
		if !bytes.Equal(uploaded, gifData) {
			t.Fatalf("uploaded data differs: got %d bytes, want %d", len(uploaded), len(gifData))
		}
	case <-time.After(time.Second):
		t.Fatal("no upload received")
	}

	// A real caption is sent as a separate text message because Gajim requires
	// the media body to be the attachment URL.
	content = &event.MessageEventContent{
		MsgType: event.MsgImage, Body: "Look at this GIF", FileName: "second.gif",
		URL: id.ContentURIString("mxc://test/gif"), Info: &event.FileInfo{MimeType: "image/gif", Width: 10, Height: 20},
	}
	if _, err := client.HandleMatrixMessage(tb.ctx, &bridgev2.MatrixMessage{
		MatrixEventBase: bridgev2.MatrixEventBase[*event.MessageEventContent]{
			Event:  &event.Event{ID: "$gif-caption:test", Sender: "@alice:test", RoomID: portal.MXID},
			Portal: portal, Content: content,
		},
	}); err != nil {
		t.Fatal(err)
	}
	waitDeadline = time.Now().Add(3 * time.Second)
	var bodies []string
	for time.Now().Before(waitDeadline) {
		bodies = nil
		for _, candidate := range conn.snapshot() {
			if candidate.Name.Local == "message" && candidate.Child(xmppwire.NSOOB, "x") == nil {
				if b := candidate.Child(xmppwire.NSClient, "body"); b != nil {
					bodies = append(bodies, b.Text)
				}
			}
		}
		if len(bodies) > 0 && strings.Contains(strings.Join(bodies, "\n"), "Look at this GIF") {
			break
		}
		time.Sleep(time.Millisecond)
	}
	foundCaption := false
	for _, b := range bodies {
		if b == "Look at this GIF" {
			foundCaption = true
		}
	}
	if !foundCaption {
		t.Fatalf("caption not sent as separate message: %v", bodies)
	}
}
