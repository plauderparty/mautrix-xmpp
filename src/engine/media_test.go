package engine

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/media"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/messaging"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/omemo"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/reliability"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/xmpp/wire"
)

func uploadTestServer(t *testing.T) (*httptest.Server, <-chan []byte) {
	t.Helper()
	uploaded := make(chan []byte, 4)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPut {
			t.Errorf("upload method = %s, want PUT", r.Method)
		}
		data, _ := io.ReadAll(r.Body)
		uploaded <- data
		w.WriteHeader(http.StatusCreated)
	}))
	t.Cleanup(server.Close)
	return server, uploaded
}

func TestPrepareOutboundMediaPlaintextUploadsOriginalBytes(t *testing.T) {
	parallelTest(t)
	server, uploaded := uploadTestServer(t)
	conn := newFakeConn()
	conn.onSend = func(stanza *xmppwire.Element) {
		id := stanza.Attr("id")
		if stanza.Name.Local != "iq" || stanza.Attr("type") != "get" || stanza.Child(xmppwire.NSHTTPUpload, "request") == nil {
			return
		}
		reply := xmppwire.New(xmppwire.NSClient, "iq").SetAttr("type", "result").SetAttr("id", id).SetAttr("from", "upload.example.com")
		slot := xmppwire.New(xmppwire.NSHTTPUpload, "slot")
		slot.Add(xmppwire.New(xmppwire.NSHTTPUpload, "put").SetAttr("url", server.URL+"/upload"))
		slot.Add(xmppwire.New(xmppwire.NSHTTPUpload, "get").SetAttr("url", server.URL+"/get/photo.gif"))
		reply.Add(slot)
		conn.in <- reply
	}
	eng, _, _, _ := newTestEngine(conn)
	eng.cfg.UploadService = "upload.example.com"
	eng.cfg.AllowHTTP = true
	eng.cfg.AllowPrivateHTTP = true
	startEngine(t, eng)
	eventually(t, "connection", func() bool { return eng.connection() != nil })

	data := []byte("GIF89a-plain")
	att, err := eng.PrepareOutboundMedia(context.Background(), messaging.DirectChat(peer), "../photo.gif", "image/gif", data)
	if err != nil {
		t.Fatal(err)
	}
	if att.Encrypted() || att.URL != server.URL+"/get/photo.gif" || att.Filename != "photo.gif" ||
		att.MIMEType != "image/gif" || att.Size != int64(len(data)) {
		t.Fatalf("attachment = %+v", att)
	}
	select {
	case got := <-uploaded:
		if !bytes.Equal(got, data) {
			t.Fatalf("uploaded bytes = %q, want %q", got, data)
		}
	case <-time.After(time.Second):
		t.Fatal("no upload received")
	}
}

func waitOMEMOActive(t *testing.T, eng *Engine, jid identity.JID) OMEMOStatus {
	t.Helper()
	var status OMEMOStatus
	waitFor(t, 3*time.Second, "OMEMO active for "+jid.String(), func() bool {
		var err error
		status, err = eng.OMEMOStatus(context.Background())
		return err == nil && status.Status == omemo.StatusActive && status.DeviceID != 0
	})
	return status
}

func TestPrepareOutboundMediaOMEMOEncryptsBeforeUploadAndRoundTrips(t *testing.T) {
	parallelTest(t)
	uploadServer, uploaded := uploadTestServer(t)
	server := newOMEMOTestServer()
	server.uploadPutURL = uploadServer.URL + "/upload"
	server.uploadGetURL = "https://files.example.org/files/photo.gif"
	connA := newOMEMOTestConn(server, account.String())
	connB := newOMEMOTestConn(server, peer.String())
	engA, _, sinkA, _ := newOMEMOTestEngine(t, account, connA)
	engA.cfg.UploadService = "upload.example.com"
	engA.cfg.AllowHTTP = true
	engA.cfg.AllowPrivateHTTP = true
	engB, _, sinkB, _ := newOMEMOTestEngine(t, peer, connB)
	startEngine(t, engA)
	startEngine(t, engB)
	_ = waitOMEMOActive(t, engA, account)
	bobStatus := waitOMEMOActive(t, engB, peer)
	_ = sinkA

	// Pin Bob's device and approve it. The first text message fails closed
	// because outbound OMEMO requires explicit trust, which records the device.
	first := &messaging.Event{
		Account: account, Chat: messaging.DirectChat(peer), Sender: account,
		OriginID: "pin-1", Kind: messaging.EventMessage, Body: "pin", Timestamp: time.Now().UTC(),
	}
	job, err := engA.Enqueue(context.Background(), first)
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, 2*time.Second, "untrusted send fails closed", func() bool {
		j, err := engA.store.(*testOMEMOStore).Get(context.Background(), job)
		return err == nil && j.State == reliability.JobBlocked
	})
	if err := engA.SetOMEMOTrust(context.Background(), peer.String(), bobStatus.DeviceID, omemo.TrustTrusted); err != nil {
		t.Fatal(err)
	}

	data := append([]byte("GIF89a"), bytes.Repeat([]byte("animated-frame"), 64)...)
	att, err := engA.PrepareOutboundMedia(context.Background(), messaging.DirectChat(peer), "photo.gif", "image/gif", data)
	if err != nil {
		t.Fatal(err)
	}
	if !att.Encrypted() || att.URL != "https://files.example.org/files/photo.gif" ||
		att.Filename != "photo.gif" || att.Size != int64(len(data)) {
		t.Fatalf("encrypted attachment = %+v", att)
	}
	if _, err := media.FormatAESGCMURL(att.URL, att.Encryption.IV, att.Encryption.Key); err != nil {
		t.Fatalf("returned attachment cannot form aesgcm URL: %v", err)
	}
	var ciphertext []byte
	select {
	case ciphertext = <-uploaded:
	case <-time.After(time.Second):
		t.Fatal("no encrypted upload received")
	}
	if len(ciphertext) != len(data)+media.AESGCMTagSize {
		t.Fatalf("uploaded encrypted size = %d, want %d", len(ciphertext), len(data)+media.AESGCMTagSize)
	}
	if bytes.Contains(ciphertext, []byte("GIF89a")) || bytes.Contains(ciphertext, []byte("animated-frame")) {
		t.Fatal("uploaded ciphertext contains plaintext")
	}
	decrypted, err := media.DecryptAESGCM(ciphertext, att.Encryption)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(decrypted, data) {
		t.Fatal("uploaded ciphertext does not decrypt to original bytes")
	}

	// Send the prepared attachment through OMEMO 2 and verify Bob's bridge
	// receives the encrypted attachment metadata with the same key.
	mediaEvent := &messaging.Event{
		Account: account, Chat: messaging.DirectChat(peer), Sender: account,
		OriginID: "media-1", Kind: messaging.EventMessage, Timestamp: time.Now().UTC(),
		Attachments: []media.Attachment{att},
	}
	if _, err := engA.Enqueue(context.Background(), mediaEvent); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 3*time.Second, "bob receives OMEMO attachment", func() bool { return sinkB.count() == 1 })
	sinkB.mu.Lock()
	got := sinkB.events[0]
	sinkB.mu.Unlock()
	if got.Body != "" || len(got.Attachments) != 1 || len(got.Unsupported) != 0 {
		t.Fatalf("bob attachment event = %+v", got)
	}
	gotAtt := got.Attachments[0]
	if gotAtt.URL != att.URL || gotAtt.Filename != "photo.gif" || gotAtt.Encryption == nil ||
		!bytes.Equal(gotAtt.Encryption.Key, att.Encryption.Key) || !bytes.Equal(gotAtt.Encryption.IV, att.Encryption.IV) ||
		gotAtt.Encryption.Scheme != media.EncryptionAESGCM {
		t.Fatalf("bob attachment = %+v, want %+v", gotAtt, att)
	}
	server.mu.Lock()
	for _, msg := range server.messages {
		if msg.Child(xmppwire.NSOMEMO2, "encrypted") == nil {
			continue
		}
		if msg.Child(xmppwire.NSClient, "body") != nil || msg.Child(xmppwire.NSOOB, "x") != nil {
			t.Fatalf("OMEMO attachment leaked plaintext body or OOB: %+v", msg)
		}
	}
	server.mu.Unlock()

	// A queued plaintext attachment must fail closed rather than downgrade.
	plain := &messaging.Event{
		Account: account, Chat: messaging.DirectChat(peer), Sender: account,
		OriginID: "media-plain", Kind: messaging.EventMessage, Timestamp: time.Now().UTC(),
		Attachments: []media.Attachment{{URL: "https://files.example.org/plain.png", Filename: "plain.png"}},
	}
	plainJob, err := engA.Enqueue(context.Background(), plain)
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, 2*time.Second, "plaintext attachment rejected in OMEMO chat", func() bool {
		j, err := engA.store.(*testOMEMOStore).Get(context.Background(), plainJob)
		return err == nil && j.State == reliability.JobDead && strings.Contains(j.LastError, "not encrypted")
	})
	if sinkB.count() != 1 {
		t.Fatalf("plaintext attachment was delivered: %d", sinkB.count())
	}
}

func TestPrepareOutboundMediaLegacyOMEMORoundTrips(t *testing.T) {
	parallelTest(t)
	uploadServer, uploaded := uploadTestServer(t)
	server := newOMEMOTestServer()
	server.uploadPutURL = uploadServer.URL + "/upload"
	server.uploadGetURL = "https://files.example.org/files/legacy.gif"
	connA := newOMEMOTestConn(server, account.String())
	connB := newOMEMOTestConn(server, peer.String())
	engA, _, _, _ := newOMEMOTestEngine(t, account, connA)
	engA.cfg.UploadService = "upload.example.com"
	engA.cfg.AllowHTTP = true
	engA.cfg.AllowPrivateHTTP = true
	engB, _, sinkB, _ := newOMEMOTestEngine(t, peer, connB)
	startEngine(t, engA)
	startEngine(t, engB)
	_ = waitOMEMOActive(t, engA, account)
	bobStatus := waitOMEMOActive(t, engB, peer)

	server.mu.Lock()
	delete(server.nodes[account.String()], xmppwire.OMEMONodeDevices)
	delete(server.nodes[peer.String()], xmppwire.OMEMONodeDevices)
	server.mu.Unlock()

	first := &messaging.Event{
		Account: account, Chat: messaging.DirectChat(peer), Sender: account,
		OriginID: "legacy-pin", Kind: messaging.EventMessage, Body: "pin", Timestamp: time.Now().UTC(),
	}
	job, err := engA.Enqueue(context.Background(), first)
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, 2*time.Second, "legacy untrusted send fails closed", func() bool {
		j, err := engA.store.(*testOMEMOStore).Get(context.Background(), job)
		return err == nil && j.State == reliability.JobBlocked
	})
	if err := engA.SetOMEMOTrust(context.Background(), peer.String(), bobStatus.DeviceID, omemo.TrustTrusted); err != nil {
		t.Fatal(err)
	}

	data := []byte("GIF89a-legacy-image")
	att, err := engA.PrepareOutboundMedia(context.Background(), messaging.DirectChat(peer), "legacy.gif", "image/gif", data)
	if err != nil {
		t.Fatal(err)
	}
	if !att.Encrypted() || att.URL != "https://files.example.org/files/legacy.gif" {
		t.Fatalf("legacy attachment = %+v", att)
	}
	select {
	case ciphertext := <-uploaded:
		if len(ciphertext) != len(data)+media.AESGCMTagSize {
			t.Fatalf("legacy upload size = %d", len(ciphertext))
		}
	case <-time.After(time.Second):
		t.Fatal("no legacy encrypted upload received")
	}
	mediaEvent := &messaging.Event{
		Account: account, Chat: messaging.DirectChat(peer), Sender: account,
		OriginID: "legacy-media", Kind: messaging.EventMessage, Timestamp: time.Now().UTC(),
		Attachments: []media.Attachment{att},
	}
	if _, err := engA.Enqueue(context.Background(), mediaEvent); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 3*time.Second, "bob receives legacy OMEMO attachment", func() bool { return sinkB.count() == 1 })
	sinkB.mu.Lock()
	got := sinkB.events[0]
	sinkB.mu.Unlock()
	if got.Body != "" || len(got.Attachments) != 1 || got.Attachments[0].Encryption == nil ||
		!bytes.Equal(got.Attachments[0].Encryption.Key, att.Encryption.Key) {
		t.Fatalf("legacy decoded attachment = %+v", got)
	}
	server.mu.Lock()
	for _, msg := range server.messages {
		if msg.Child(xmppwire.NSLegacyOMEMO, "encrypted") == nil {
			continue
		}
		if msg.Child(xmppwire.NSClient, "body") != nil || msg.Child(xmppwire.NSOOB, "x") != nil {
			t.Fatalf("legacy OMEMO attachment leaked plaintext body or OOB: %+v", msg)
		}
	}
	server.mu.Unlock()
}
