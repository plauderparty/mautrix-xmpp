package xep0191

import (
	"fmt"
	"testing"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	wire "github.com/mautrix-xmpp/mautrix-xmpp/src/xmpp/wire"
)

func TestBlockingBuildAndDecode(t *testing.T) {
	jids := []identity.JID{
		identity.MustParseJID("peer@example.org"),
		identity.MustParseJID("user@example.net/resource"),
	}
	req := BuildBlock("block-1", jids)
	if req.Attr("type") != "set" || req.Attr("id") != "block-1" {
		t.Fatalf("block IQ attributes = type=%q id=%q", req.Attr("type"), req.Attr("id"))
	}
	block := req.Child(NSBlocking, "block")
	if block == nil || len(block.Children) != 2 || block.Children[1].Attr("jid") != "user@example.net/resource" {
		t.Fatalf("block IQ = %#v", req)
	}
	unblock := BuildUnblock("unblock-1", jids[:1])
	if unblock.Child(NSBlocking, "unblock") == nil {
		t.Fatal("unblock element missing")
	}
	list := BuildBlocklistGet("list-1")
	if list.Attr("type") != "get" || list.Child(NSBlocking, "blocklist") == nil {
		t.Fatalf("blocklist IQ = %#v", list)
	}

	result := wire.New(wire.NSClient, "iq").SetAttr("type", "result").SetAttr("id", "list-1")
	bl := wire.New(NSBlocking, "blocklist")
	bl.Add(wire.New(NSBlocking, "item").SetAttr("jid", "Peer@Example.org"))
	bl.Add(wire.New(NSBlocking, "item").SetAttr("jid", "peer@example.org"))
	bl.Add(wire.New(NSBlocking, "item").SetAttr("jid", "example.net"))
	result.Add(bl)
	decoded, err := DecodeBlocklist(result)
	if err != nil {
		t.Fatal(err)
	}
	if len(decoded) != 2 || decoded[0].String() != "peer@example.org" || decoded[1].String() != "example.net" {
		t.Fatalf("decoded blocklist = %#v", decoded)
	}
}

func TestBlockingDecodePush(t *testing.T) {
	push := wire.New(wire.NSClient, "iq").SetAttr("type", "set").SetAttr("id", "push-1")
	block := wire.New(NSBlocking, "block")
	block.Add(wire.New(NSBlocking, "item").SetAttr("jid", "peer@example.org"))
	push.Add(block)
	decoded, handled, err := DecodeBlockingPush(push)
	if err != nil || !handled || decoded == nil || !decoded.Block || len(decoded.JIDs) != 1 {
		t.Fatalf("decode push = %#v, handled=%v, err=%v", decoded, handled, err)
	}
	unblock := wire.New(wire.NSClient, "iq").SetAttr("type", "set").SetAttr("id", "push-2")
	u := wire.New(NSBlocking, "unblock")
	u.Add(wire.New(NSBlocking, "item").SetAttr("jid", "peer@example.org"))
	unblock.Add(u)
	decoded, handled, err = DecodeBlockingPush(unblock)
	if err != nil || !handled || decoded == nil || decoded.Block {
		t.Fatalf("decode unblock push = %#v, handled=%v, err=%v", decoded, handled, err)
	}
}

func TestBlockingRejectsMalformedInput(t *testing.T) {
	for _, iq := range []*wire.Element{
		nil,
		wire.New(wire.NSClient, "iq").SetAttr("type", "result"),
	} {
		if _, err := DecodeBlocklist(iq); err == nil {
			t.Errorf("DecodeBlocklist(%#v) accepted", iq)
		}
	}
	badList := wire.New(wire.NSClient, "iq").SetAttr("type", "result")
	bl := wire.New(NSBlocking, "blocklist")
	bl.Add(wire.New(NSBlocking, "item").SetAttr("jid", "bad jid"))
	badList.Add(bl)
	if _, err := DecodeBlocklist(badList); err == nil {
		t.Fatal("invalid JID in blocklist accepted")
	}

	badPush := wire.New(wire.NSClient, "iq").SetAttr("type", "set").SetAttr("id", "p")
	badPush.Add(wire.New(NSBlocking, "block"))
	if _, handled, err := DecodeBlockingPush(badPush); !handled || err == nil {
		t.Fatalf("empty block push = handled=%v err=%v", handled, err)
	}
	multiple := wire.New(wire.NSClient, "iq").SetAttr("type", "set").SetAttr("id", "p")
	multiple.Add(wire.New(NSBlocking, "block"), wire.New(NSBlocking, "unblock"))
	if _, handled, err := DecodeBlockingPush(multiple); !handled || err == nil {
		t.Fatalf("multiple blocking push = handled=%v err=%v", handled, err)
	}
	tooMany := wire.New(NSBlocking, "blocklist")
	for i := 0; i <= MaxBlocklistItems; i++ {
		tooMany.Add(wire.New(NSBlocking, "item").SetAttr("jid", fmt.Sprintf("user%d@example.org", i)))
	}
	if _, err := decodeBlockingItems(tooMany); err == nil {
		t.Fatal("oversized block list accepted")
	}
}
