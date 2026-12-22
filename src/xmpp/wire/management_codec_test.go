package xmppwire

import "testing"

func TestBuildMUCDeclineIncludesOptionalRecipientAndReason(t *testing.T) {
	msg := BuildMUCDecline("room@conference.example.org", "inviter@example.org", "not now")
	if msg.Name.Local != "message" || msg.Attr("to") != "room@conference.example.org" || msg.Attr("type") != "normal" {
		t.Fatalf("decline message = %#v", msg)
	}
	x := msg.Child(NSMUCUser, "x")
	if x == nil {
		t.Fatal("decline missing MUC user extension")
	}
	decline := x.Child(NSMUCUser, "decline")
	if decline == nil || decline.Attr("to") != "inviter@example.org" {
		t.Fatalf("decline recipient = %#v", decline)
	}
	reason := decline.Child(NSMUCUser, "reason")
	if reason == nil || reason.Text != "not now" {
		t.Fatalf("decline reason = %#v", reason)
	}
	minimal := BuildMUCDecline("room@conference.example.org", "", "")
	decline = minimal.Child(NSMUCUser, "x").Child(NSMUCUser, "decline")
	if decline == nil || decline.Attr("to") != "" || decline.Child(NSMUCUser, "reason") != nil {
		t.Fatalf("minimal decline = %#v", decline)
	}
}

func TestBuildPubSubConfigureBuildsOwnerNodeForm(t *testing.T) {
	iq := BuildPubSubConfigure("owner@example.org", "urn:test:node",
		[][2]string{{"pubsub#access_model", "open"}, {"pubsub#persist_items", "true"}}, "cfg-1")
	if iq.Name.Local != "iq" || iq.Attr("type") != "set" || iq.Attr("id") != "cfg-1" || iq.Attr("to") != "owner@example.org" {
		t.Fatalf("configure IQ = %#v", iq)
	}
	configure := iq.Child(NSPubSubOwner, "pubsub").Child(NSPubSubOwner, "configure")
	if configure == nil || configure.Attr("node") != "urn:test:node" {
		t.Fatalf("configure element = %#v", configure)
	}
	form := ParseDataForm(configure.Child(NSDataForm, "x"))
	if form == nil || form.Type != "submit" {
		t.Fatalf("configure form = %#v", form)
	}
	if got := form.Value("FORM_TYPE"); got != "http://jabber.org/protocol/pubsub#node_config" {
		t.Fatalf("FORM_TYPE = %q", got)
	}
	if form.Value("pubsub#access_model") != "open" || form.Value("pubsub#persist_items") != "true" {
		t.Fatalf("configure fields = %#v", form.Fields)
	}
	noTo := BuildPubSubConfigure("", "node", nil, "cfg-2")
	if noTo.Attr("to") != "" || noTo.Attr("id") != "cfg-2" {
		t.Fatalf("configure without recipient = %#v", noTo)
	}
}
