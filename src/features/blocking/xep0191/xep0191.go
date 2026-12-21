// Package xep0191 encodes and decodes the XEP-0191 block list protocol.
// It is a pure XML adapter: policy, durable pending changes and enforcement
// live in the parent blocking package and in the account engine.
package xep0191

import (
	"errors"
	"fmt"
	"strings"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	wire "github.com/mautrix-xmpp/mautrix-xmpp/src/xmpp/wire"
)

// NSBlocking is the XEP-0191 blocking namespace.
const NSBlocking = "urn:xmpp:blocking"

// MaxBlocklistItems bounds the number of JIDs accepted from one server
// response or push. It matches the bridge's local safety limit and prevents a
// malformed server from exhausting memory with a single IQ stanza.
const MaxBlocklistItems = 4096

// BlockingPush is a server-originated XEP-0191 block/unblock push.
type BlockingPush struct {
	Block bool
	JIDs  []identity.JID
	// All is set for an empty <unblock/> notification, which XEP-0191 §3.5
	// defines as a server-to-client signal that the entire list was cleared.
	All bool
}

// BuildBlocklistGet requests the account's server-side block list.
func BuildBlocklistGet(id string) *wire.Element {
	iq := wire.New(wire.NSClient, "iq").SetAttr("type", "get").SetAttr("id", id)
	iq.Add(wire.New(NSBlocking, "blocklist"))
	return iq
}

// BuildBlock requests server-side blocks for the given JIDs.
func BuildBlock(id string, jids []identity.JID) *wire.Element {
	return buildBlockingSet(id, "block", jids)
}

// BuildUnblock requests server-side unblocks for the given JIDs.
func BuildUnblock(id string, jids []identity.JID) *wire.Element {
	return buildBlockingSet(id, "unblock", jids)
}

func buildBlockingSet(id, action string, jids []identity.JID) *wire.Element {
	iq := wire.New(wire.NSClient, "iq").SetAttr("type", "set").SetAttr("id", id)
	container := wire.New(NSBlocking, action)
	seen := make(map[string]struct{}, len(jids))
	for _, jid := range jids {
		if jid.IsZero() {
			continue
		}
		normalized := jid.String()
		if _, duplicate := seen[normalized]; duplicate {
			continue
		}
		seen[normalized] = struct{}{}
		container.Add(wire.New(NSBlocking, "item").SetAttr("jid", normalized))
	}
	iq.Add(container)
	return iq
}

// DecodeBlocklist parses an XEP-0191 blocklist IQ result. The blocklist element
// must be present; an empty block list is valid.
func DecodeBlocklist(iq *wire.Element) ([]identity.JID, error) {
	if iq == nil {
		return nil, errors.New("blocklist response is nil")
	}
	list := iq.Child(NSBlocking, "blocklist")
	if list == nil {
		return nil, errors.New("blocklist response has no blocklist element")
	}
	return decodeBlockingItems(list)
}

// DecodeBlockingPush recognises a server-originated XEP-0191 IQ set. handled
// is true when the stanza contains a blocking namespace child, even if the
// push is malformed, so the caller can return a protocol error.
func DecodeBlockingPush(iq *wire.Element) (push *BlockingPush, handled bool, err error) {
	if iq == nil || iq.Name.Local != "iq" || iq.Attr("type") != "set" {
		return nil, false, nil
	}
	var action string
	var container *wire.Element
	count := 0
	for _, child := range iq.Children {
		if child.Name.Space != NSBlocking || (child.Name.Local != "block" && child.Name.Local != "unblock") {
			continue
		}
		count++
		if count > 1 {
			break
		}
		action, container = child.Name.Local, child
	}
	if count == 0 {
		return nil, false, nil
	}
	if count > 1 {
		return nil, true, errors.New("blocking push contains multiple block/unblock elements")
	}
	items, err := decodeBlockingItems(container)
	if err != nil {
		return nil, true, err
	}
	if len(items) == 0 {
		if action == "unblock" {
			return &BlockingPush{Block: false, All: true}, true, nil
		}
		return nil, true, errors.New("blocking push contains no items")
	}
	return &BlockingPush{Block: action == "block", JIDs: items}, true, nil
}

func decodeBlockingItems(container *wire.Element) ([]identity.JID, error) {
	var out []identity.JID
	seen := make(map[string]struct{})
	for _, child := range container.Children {
		if child.Name.Space != NSBlocking || child.Name.Local != "item" {
			continue
		}
		raw := strings.TrimSpace(child.Attr("jid"))
		if raw == "" {
			return nil, errors.New("blocking item has no JID")
		}
		jid, err := identity.ParseJID(raw)
		if err != nil {
			return nil, fmt.Errorf("blocking item has an invalid JID: %w", err)
		}
		key := jid.String()
		if _, duplicate := seen[key]; duplicate {
			continue
		}
		if len(out) >= MaxBlocklistItems {
			return nil, fmt.Errorf("block list exceeds %d entries", MaxBlocklistItems)
		}
		seen[key] = struct{}{}
		out = append(out, jid)
	}
	return out, nil
}
