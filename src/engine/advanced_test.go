package engine

import (
	"context"
	"encoding/xml"
	"strings"
	"testing"
	"time"

	"github.com/rs/zerolog"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/capabilities"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/groups"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/messaging"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/reliability"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/security"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/xmpp/wire"
)

func TestPrivateMessageResolutionFollowsOccupantNotNick(t *testing.T) {
	parallelTest(t)
	account := identity.MustParseJID("me@example.com")
	room := identity.MustParseJID("room@conference.example.org")
	e := New(Config{Account: account}, nil, nil, nil, testLogger())
	e.rooms[room.String()] = &mucRoom{
		room: room, joined: true,
		occupants: map[string]groups.Occupant{"occ-1": {ID: "occ-1", Nick: "Alice"}},
	}
	info := &xmppwire.MessageInfo{From: identity.MustParseJID(room.String() + "/Alice"), Type: "chat"}
	chat, err := e.resolveChat(info)
	if err != nil || chat.Kind != messaging.ChatPM || chat.OccupantID != "occ-1" {
		t.Fatalf("private chat = %#v, %v", chat, err)
	}
	// A nick change keeps the occupant ID and therefore the portal.
	e.rooms[room.String()].occupants["occ-1"] = groups.Occupant{ID: "occ-1", Nick: "Alicia"}
	target, ok := e.privateTarget(room, chat.OccupantID)
	if !ok || target.String() != room.String()+"/Alicia" {
		t.Fatalf("target after rename = %s, ok=%v", target, ok)
	}
	delete(e.rooms[room.String()].occupants, "occ-1")
	if _, ok := e.privateTarget(room, chat.OccupantID); ok {
		t.Fatal("departed occupant remained addressable")
	}
}

func TestRoomConfigSubmissionAndPrivacyVerification(t *testing.T) {
	parallelTest(t)
	form := &xmppwire.DataForm{Type: "form", Fields: []xmppwire.DataField{
		{Var: "FORM_TYPE", Type: "hidden", Values: []string{formRoomConfig}},
		{Var: fieldPublic, Type: "boolean", Values: []string{"1"}},
		{Var: fieldMembers, Type: "boolean", Values: []string{"0"}},
		{Var: fieldModerated, Type: "boolean", Values: []string{"0"}},
		{Var: fieldInvites, Type: "boolean", Values: []string{"1"}},
		{Var: fieldPersist, Type: "boolean", Values: []string{"1"}},
		{Var: fieldWhois, Values: []string{"moderators"}},
		{Var: "server-required", Values: []string{"keep"}},
	}}
	cfg := RoomConfig{Public: false, MembersOnly: true, WhoIs: "moderators"}
	applyRoomConfig(form, cfg)
	if form.Value(fieldPublic) != "0" || form.Value(fieldMembers) != "1" || form.Value("server-required") != "keep" {
		t.Fatalf("configuration mutation = %#v", form)
	}
	if !roomConfigMatches(form, cfg) {
		t.Fatal("matching config rejected")
	}
	form.Set(fieldPublic, "1")
	if roomConfigMatches(form, cfg) {
		t.Fatal("public room passed a private configuration check")
	}
	// Missing privacy fields must never prove that a room is private.
	empty := &xmppwire.DataForm{Type: "form"}
	if roomConfigMatches(empty, RoomConfig{}) {
		t.Fatal("unverifiable privacy settings were accepted")
	}
}

func TestCapabilitiesAreScopedAndExpire(t *testing.T) {
	parallelTest(t)
	now := time.Unix(100, 0).UTC()
	table := capabilities.NewTable(func() time.Time { return now })
	room := identity.MustParseJID("room@conference.example.org")
	table.Put(capabilities.Set{
		Entity: room.String(), Features: []capabilities.Feature{capabilities.MUCAvatar},
		ExpiresAt: now.Add(time.Minute),
	})
	if ok, known := table.Has(room.String(), capabilities.MUCAvatar); !ok || !known {
		t.Fatal("advertised capability not visible")
	}
	if ok, known := table.Get(room.String()); known && ok.Has(capabilities.MAM) {
		t.Fatal("unadvertised feature inferred")
	}
	if _, known := table.Has("other@conference.example.org", capabilities.MUCAvatar); known {
		t.Fatal("capability leaked between entities")
	}
	now = now.Add(2 * time.Minute)
	if _, known := table.Has(room.String(), capabilities.MUCAvatar); known {
		t.Fatal("expired capability remained known")
	}
}

func TestInvitationPasswordIsEncryptedBeforeSpool(t *testing.T) {
	parallelTest(t)
	box, err := testBox()
	if err != nil {
		t.Fatal(err)
	}
	account := identity.MustParseJID("me@example.com")
	room := identity.MustParseJID("room@conference.example.org")
	sealed, err := box.Seal([]byte("secret"), security.InviteAAD(account.String(), room.String()))
	if err != nil {
		t.Fatal(err)
	}
	ev := &messaging.Event{
		Kind: messaging.EventInvite, Account: account, Chat: messaging.GroupChat(room),
		Sender: identity.MustParseJID("alice@example.org"), Inviter: identity.MustParseJID("alice@example.org"),
		InvitePassword: sealed,
	}
	if ev.Validate() != nil {
		t.Fatal("valid encrypted invitation rejected")
	}
	if ev.InvitePassword == "secret" {
		t.Fatal("invitation password stored in plaintext")
	}
}

func testLogger() zerolog.Logger { return zerolog.Nop() }

func testBox() (*security.Box, error) {
	key, err := security.GenerateKey(nil)
	if err != nil {
		return nil, err
	}
	return security.ParseKey(key)
}

func TestIncomingInviteIsSpooledWithSealedPassword(t *testing.T) {
	parallelTest(t)
	box, err := testBox()
	if err != nil {
		t.Fatal(err)
	}
	account := identity.MustParseJID("me@example.com")
	e := New(Config{Account: account, InviteBox: box}, nil, reliability.NewMemoryStore(), newSink(), testLogger())
	conn := newFakeConn()
	stanza := &xmppwire.Element{Name: xml.Name{Space: xmppwire.NSClient, Local: "message"}}
	stanza.SetAttr("from", "room@conference.example.org").SetAttr("to", account.String()).SetAttr("type", "normal").SetAttr("id", "inv-1")
	x := xmppwire.New(xmppwire.NSMUCUser, "x")
	invite := xmppwire.New(xmppwire.NSMUCUser, "invite").SetAttr("from", "alice@example.org")
	invite.Add(xmppwire.WithText(xmppwire.NSMUCUser, "reason", "come in"))
	x.Add(invite, xmppwire.WithText(xmppwire.NSMUCUser, "password", "secret"))
	stanza.Add(x)
	if err := e.handleMessage(context.Background(), conn, stanza); err != nil {
		t.Fatal(err)
	}
	sink := e.sink.(*collectingSink)
	if sink.count() != 1 {
		t.Fatalf("delivered invites = %d", sink.count())
	}
	ev := sink.events[0]
	if ev.Kind != messaging.EventInvite || ev.InviteReason != "come in" || ev.InvitePassword == "" || ev.InvitePassword == "secret" {
		t.Fatalf("invite event = %#v", ev)
	}
	password, err := InvitePassword(box, account.String(), ev.Chat.Peer.String(), ev.InvitePassword)
	if err != nil || password != "secret" {
		t.Fatalf("decrypted invite password = %q, %v", password, err)
	}
}

func TestIncomingDirectInviteIsSpooled(t *testing.T) {
	parallelTest(t)
	box, err := testBox()
	if err != nil {
		t.Fatal(err)
	}
	account := identity.MustParseJID("me@example.com")
	e := New(Config{Account: account, InviteBox: box}, nil, reliability.NewMemoryStore(), newSink(), testLogger())
	conn := newFakeConn()
	el := &xmppwire.Element{Name: xml.Name{Space: xmppwire.NSClient, Local: "message"}}
	el.SetAttr("from", "alice@example.org/phone").SetAttr("to", account.String()).SetAttr("type", "normal").SetAttr("id", "direct-1")
	el.Add(xmppwire.New(xmppwire.NSDirectInvite, "x").
		SetAttr("jid", "room@conference.example.org").
		SetAttr("password", "secret").
		SetAttr("reason", "come in"))
	if err := e.handleMessage(context.Background(), conn, el); err != nil {
		t.Fatal(err)
	}
	sink := e.sink.(*collectingSink)
	if sink.count() != 1 {
		t.Fatalf("delivered invites = %d", sink.count())
	}
	ev := sink.events[0]
	if ev.Kind != messaging.EventInvite || ev.Chat.Peer.String() != "room@conference.example.org" || ev.Inviter.String() != "alice@example.org" || ev.InviteReason != "come in" || ev.InvitePassword == "" {
		t.Fatalf("direct invite event = %#v", ev)
	}
	password, err := InvitePassword(box, account.String(), ev.Chat.Peer.String(), ev.InvitePassword)
	if err != nil || password != "secret" {
		t.Fatalf("decrypted direct invite password = %q, %v", password, err)
	}
}

func TestCreateMUCVerifiesConfiguration(t *testing.T) {
	parallelTest(t)
	conn := newFakeConn()
	dialer := &fakeDialer{conns: []Connection{conn}}
	e := New(Config{
		Account:   identity.MustParseJID("me@example.com"),
		Reconnect: reliability.BackoffConfig{Base: time.Hour, Max: time.Hour},
		Now:       time.Now, RandomFloat: func() float64 { return 0.5 },
	}, dialer, reliability.NewMemoryStore(), newSink(), testLogger())
	stop, _ := startEngine(t, e)
	defer stop()
	deadline := time.Now().Add(time.Second)
	for e.connection() == nil && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if e.connection() == nil {
		t.Fatal("engine did not connect")
	}
	room := identity.MustParseJID("new@conference.example.org")
	done := make(chan error, 1)
	go func() {
		done <- e.CreateMUC(context.Background(), room, "me", RoomConfig{Name: "New", Public: false, MembersOnly: true, WhoIs: "moderators"})
	}()
	select {
	case presence := <-conn.sent:
		if presence.Name.Local != "presence" || !strings.HasPrefix(presence.Attr("to"), room.String()+"/me") {
			t.Fatalf("first create stanza = %#v", presence)
		}
	case <-time.After(time.Second):
		t.Fatal("creation join was not sent")
	}
	conn.in <- mucPresence(room.String(), "me", "", "owner", "moderator", "", "201", "110")
	form := func(public, members string) *xmppwire.Element {
		iq := xmppwire.New(xmppwire.NSClient, "iq").SetAttr("type", "result").SetAttr("from", room.String())
		q := xmppwire.New(xmppwire.NSMUCOwner, "query")
		x := xmppwire.New(xmppwire.NSDataForm, "x").SetAttr("type", "form")
		add := func(v, val string) {
			f := xmppwire.New(xmppwire.NSDataForm, "field").SetAttr("var", v)
			f.Add(xmppwire.WithText(xmppwire.NSDataForm, "value", val))
			x.Add(f)
		}
		add("FORM_TYPE", formRoomConfig)
		add(fieldRoomName, "New")
		add(fieldPublic, public)
		add(fieldMembers, members)
		add(fieldModerated, "0")
		add(fieldInvites, "0")
		add(fieldPersist, "1")
		add(fieldWhois, "moderators")
		q.Add(x)
		iq.Add(q)
		return iq
	}
	var submitValues map[string]string
	for step := 0; step < 3; step++ {
	waitIQ:
		for {
			select {
			case req := <-conn.sent:
				if req.Name.Local != "iq" || req.Child(xmppwire.NSMUCOwner, "query") == nil {
					continue waitIQ
				}
				resp := form("0", "1")
				resp.SetAttr("id", req.Attr("id"))
				if step == 1 {
					submitValues = map[string]string{}
					q := req.Child(xmppwire.NSMUCOwner, "query")
					x := q.Child(xmppwire.NSDataForm, "x")
					for _, f := range x.ChildrenNamed(xmppwire.NSDataForm, "field") {
						if v := f.Child(xmppwire.NSDataForm, "value"); v != nil {
							submitValues[f.Attr("var")] = v.Text
						}
					}
					resp = xmppwire.New(xmppwire.NSClient, "iq").SetAttr("type", "result").SetAttr("id", req.Attr("id")).SetAttr("from", room.String())
				}
				conn.in <- resp
				goto next
			case <-time.After(time.Second):
				t.Fatalf("step %d IQ not sent", step)
			}
		}
	next:
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("CreateMUC: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("CreateMUC did not finish")
	}
	if submitValues[fieldPublic] != "0" || submitValues[fieldMembers] != "1" || submitValues[fieldWhois] != "moderators" {
		t.Fatalf("submitted config = %#v", submitValues)
	}
}
