package xmppwire

import (
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/messaging"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/omemo"
)

// ErrPubSubItemNotFound means a fetched node did not contain the requested item.
var ErrPubSubItemNotFound = errors.New("pubsub item not found")

const (
	OMEMONodeDevices   = "urn:xmpp:omemo:2:devices"
	OMEMONodeBundles   = "urn:xmpp:omemo:2:bundles"
	LegacyNodeDevices  = "eu.siacs.conversations.axolotl.devicelist"
	LegacyBundlePrefix = "eu.siacs.conversations.axolotl.bundles:"
)

// DeviceIDString formats a validated OMEMO device id.
func DeviceIDString(id uint32) string {
	return strconv.FormatUint(uint64(id), 10)
}

// OMEMODevice is one entry of an OMEMO 2 device list.
type OMEMODevice struct {
	ID       uint32
	Label    string
	LabelSig []byte
}

// OMEMO2Key is one recipient key entry in an outgoing OMEMO 2 header.
type OMEMO2Key struct {
	JID    string
	Device uint32
	Data   []byte
	Kex    bool
}

// OMEMO2Envelope is a parsed inbound OMEMO 2 encrypted element after selecting
// the key addressed to this bridge device.
type OMEMO2Envelope struct {
	SID        uint32
	Key        []byte
	Kex        bool
	Payload    []byte
	HasPayload bool
}

// LegacyEnvelope is a parsed inbound OMEMO 0.3 encrypted element after
// selecting the key addressed to this bridge device.
type LegacyEnvelope struct {
	SID        uint32
	Key        []byte
	PreKey     bool
	IV         []byte
	Payload    []byte
	HasPayload bool
}

// EncryptedInbound is a message stanza whose content is encrypted. Base holds
// routing, sender and deduplication metadata that does not depend on the
// decrypted content. Protocol is empty for an unsupported encrypted format.
type EncryptedInbound struct {
	Base     *messaging.Event
	Inner    *Element
	Protocol string
	OMEMO2   *OMEMO2Envelope
	Legacy   *LegacyEnvelope
}

// DecodeEncryptedInbound detects an encrypted message and parses the envelope
// for this account and device. When found is false, callers should use the
// normal DecodeMessage path. Unsupported encrypted namespaces return found=true
// with an empty Protocol so the fallback body is never exposed.
func DecodeEncryptedInbound(root *Element, opts DecodeOptions, ownJID identity.JID, ownDevice uint32) (*EncryptedInbound, bool, error) {
	env, err := unwrapMessage(root, opts)
	if err != nil {
		return nil, false, err
	}
	var encrypted []*Element
	for _, child := range env.inner.Children {
		if child.Name.Local == "encrypted" {
			encrypted = append(encrypted, child)
		}
	}
	if len(encrypted) == 0 {
		return nil, false, nil
	}
	if len(encrypted) != 1 {
		return nil, true, fmt.Errorf("%w: multiple encrypted elements", omemo.ErrMalformed)
	}
	base, err := decodeMessageBase(env, opts)
	if err != nil {
		return nil, true, err
	}
	out := &EncryptedInbound{Base: base, Inner: env.inner}
	el := encrypted[0]
	switch el.Name.Space {
	case NSOMEMO2:
		parsed, err := parseOMEMO2Envelope(el, ownJID, ownDevice)
		if err != nil {
			return out, true, err
		}
		out.Protocol = omemo.Protocol2
		out.OMEMO2 = parsed
	case NSLegacyOMEMO:
		parsed, err := parseLegacyEnvelope(el, ownDevice)
		if err != nil {
			return out, true, err
		}
		out.Protocol = omemo.ProtocolLegacy
		out.Legacy = parsed
	default:
		out.Protocol = ""
	}
	return out, true, nil
}

func parseUint32Attr(el *Element, name string) (uint32, error) {
	v := el.Attr(name)
	if v == "" {
		return 0, fmt.Errorf("%w: missing %s", omemo.ErrMalformed, name)
	}
	n, err := strconv.ParseUint(v, 10, 32)
	if err != nil || n > 0x7fffffff || n == 0 {
		return 0, fmt.Errorf("%w: invalid %s", omemo.ErrMalformed, name)
	}
	return uint32(n), nil
}

func parseOMEMO2Envelope(el *Element, ownJID identity.JID, ownDevice uint32) (*OMEMO2Envelope, error) {
	headers := el.ChildrenNamed(NSOMEMO2, "header")
	payloads := el.ChildrenNamed(NSOMEMO2, "payload")
	if len(headers) != 1 || len(payloads) > 1 {
		return nil, fmt.Errorf("%w: OMEMO header/payload", omemo.ErrMalformed)
	}
	for _, child := range el.Children {
		if child.Name.Space != NSOMEMO2 || (child.Name.Local != "header" && child.Name.Local != "payload") {
			return nil, fmt.Errorf("%w: unexpected OMEMO child", omemo.ErrMalformed)
		}
	}
	header := headers[0]
	sid, err := parseUint32Attr(header, "sid")
	if err != nil {
		return nil, err
	}
	ownBare := ownJID.Bare()
	var found *OMEMO2Envelope
	totalKeys := 0
	for _, keys := range header.ChildrenNamed(NSOMEMO2, "keys") {
		for _, child := range keys.Children {
			if child.Name.Space != NSOMEMO2 || child.Name.Local != "key" {
				return nil, fmt.Errorf("%w: unexpected keys child", omemo.ErrMalformed)
			}
		}
		if len(keys.Children) == 0 {
			return nil, fmt.Errorf("%w: empty keys", omemo.ErrMalformed)
		}
		jid, err := identity.ParseJID(keys.Attr("jid"))
		if err != nil || jid.Resource != "" {
			return nil, fmt.Errorf("%w: keys jid", omemo.ErrMalformed)
		}
		for _, keyEl := range keys.Children {
			totalKeys++
			if totalKeys > omemo.MaxDevices*2 {
				return nil, fmt.Errorf("%w: too many recipient keys", omemo.ErrMalformed)
			}
			rid, err := parseUint32Attr(keyEl, "rid")
			if err != nil {
				return nil, err
			}
			kexAttr := keyEl.Attr("kex")
			if kexAttr != "" && kexAttr != "true" && kexAttr != "false" && kexAttr != "1" && kexAttr != "0" {
				return nil, fmt.Errorf("%w: invalid kex attribute", omemo.ErrMalformed)
			}
			kex := kexAttr == "true" || kexAttr == "1"
			// XEP-0384 §5.1/§5.6: device IDs are unique only within one
			// account. Skip keys for other JIDs even when their numeric rid
			// collides with ours.
			if rid != ownDevice || !jid.EqualBare(ownBare) {
				continue
			}
			if found != nil {
				return nil, fmt.Errorf("%w: duplicate key for this device", omemo.ErrMalformed)
			}
			data, err := omemo.DecodeBase64(strings.TrimSpace(keyEl.Text), omemo.MaxWireMessageSize)
			if err != nil || len(data) == 0 {
				return nil, fmt.Errorf("%w: key content", omemo.ErrMalformed)
			}
			found = &OMEMO2Envelope{SID: sid, Key: data, Kex: kex}
		}
	}
	if found == nil {
		return nil, omemo.ErrNotForUs
	}
	if len(payloads) == 1 {
		data, err := omemo.DecodeBase64(strings.TrimSpace(payloads[0].Text), omemo.MaxWireMessageSize)
		if err != nil || len(data) == 0 {
			return nil, fmt.Errorf("%w: payload content", omemo.ErrMalformed)
		}
		found.Payload = data
		found.HasPayload = true
	}
	return found, nil
}

func parseLegacyEnvelope(el *Element, ownDevice uint32) (*LegacyEnvelope, error) {
	headers := el.ChildrenNamed(NSLegacyOMEMO, "header")
	payloads := el.ChildrenNamed(NSLegacyOMEMO, "payload")
	if len(headers) != 1 || len(payloads) > 1 {
		return nil, fmt.Errorf("%w: legacy OMEMO header/payload", omemo.ErrMalformed)
	}
	for _, child := range el.Children {
		if child.Name.Space != NSLegacyOMEMO || (child.Name.Local != "header" && child.Name.Local != "payload") {
			return nil, fmt.Errorf("%w: unexpected legacy OMEMO child", omemo.ErrMalformed)
		}
	}
	header := headers[0]
	sid, err := parseUint32Attr(header, "sid")
	if err != nil {
		return nil, err
	}
	var found *LegacyEnvelope
	var ivElement *Element
	for _, child := range header.Children {
		if child.Name.Space != NSLegacyOMEMO {
			return nil, fmt.Errorf("%w: legacy header child namespace", omemo.ErrMalformed)
		}
		switch child.Name.Local {
		case "key":
			rid, err := parseUint32Attr(child, "rid")
			if err != nil {
				return nil, err
			}
			preAttr := child.Attr("prekey")
			if preAttr != "" && preAttr != "true" && preAttr != "false" && preAttr != "1" && preAttr != "0" {
				return nil, fmt.Errorf("%w: invalid prekey attribute", omemo.ErrMalformed)
			}
			if rid != ownDevice {
				continue
			}
			if found != nil {
				return nil, fmt.Errorf("%w: duplicate legacy key", omemo.ErrMalformed)
			}
			data, err := omemo.DecodeBase64(strings.TrimSpace(child.Text), omemo.MaxWireMessageSize)
			if err != nil || len(data) == 0 {
				return nil, fmt.Errorf("%w: legacy key content", omemo.ErrMalformed)
			}
			found = &LegacyEnvelope{SID: sid, Key: data, PreKey: preAttr == "true" || preAttr == "1"}
		case "iv":
			if ivElement != nil {
				return nil, fmt.Errorf("%w: duplicate legacy iv", omemo.ErrMalformed)
			}
			ivElement = child
		default:
			return nil, fmt.Errorf("%w: unexpected legacy header child", omemo.ErrMalformed)
		}
	}
	if found == nil {
		return nil, omemo.ErrNotForUs
	}
	if ivElement != nil {
		iv, err := omemo.DecodeBase64(strings.TrimSpace(ivElement.Text), 32)
		if err != nil || len(iv) != 12 {
			return nil, fmt.Errorf("%w: legacy iv", omemo.ErrMalformed)
		}
		found.IV = iv
	}
	if len(payloads) == 1 {
		data, err := omemo.DecodeBase64(strings.TrimSpace(payloads[0].Text), omemo.MaxWireMessageSize)
		if err != nil || len(data) == 0 {
			return nil, fmt.Errorf("%w: legacy payload content", omemo.ErrMalformed)
		}
		found.Payload = data
		found.HasPayload = true
	}
	if found.HasPayload && len(found.IV) != 12 {
		return nil, fmt.Errorf("%w: legacy message without iv", omemo.ErrMalformed)
	}
	return found, nil
}

// BuildOMEMO2Message builds an encrypted OMEMO 2 message stanza. Content is
// only inside the SCE payload encrypted by the caller; no fallback body is
// added. The store hint ensures OMEMO messages are archived.
func BuildOMEMO2Message(event *messaging.Event, sid uint32, keys []OMEMO2Key, payload []byte, hasPayload bool) (*Element, error) {
	if event == nil {
		return nil, errors.New("nil message")
	}
	if !omemo.ValidDeviceID(sid) || len(keys) == 0 || len(keys) > omemo.MaxDevices*2 {
		return nil, fmt.Errorf("%w: OMEMO recipients", omemo.ErrMalformed)
	}
	envelope := New(NSOMEMO2, "encrypted")
	header := New(NSOMEMO2, "header").SetAttr("sid", strconv.FormatUint(uint64(sid), 10))
	byJID := make(map[string][]OMEMO2Key)
	for _, key := range keys {
		parsed, err := identity.ParseJID(key.JID)
		if err != nil || parsed.Resource != "" || parsed.Local == "" || parsed.Domain == "" {
			return nil, fmt.Errorf("%w: key JID", omemo.ErrMalformed)
		}
		if !omemo.ValidDeviceID(key.Device) || len(key.Data) == 0 || len(key.Data) > omemo.MaxWireMessageSize {
			return nil, fmt.Errorf("%w: key entry", omemo.ErrMalformed)
		}
		byJID[parsed.Bare().String()] = append(byJID[parsed.Bare().String()], key)
	}
	jids := make([]string, 0, len(byJID))
	for jid := range byJID {
		jids = append(jids, jid)
	}
	sort.Strings(jids)
	for _, jid := range jids {
		entries := byJID[jid]
		sort.Slice(entries, func(i, j int) bool { return entries[i].Device < entries[j].Device })
		keysEl := New(NSOMEMO2, "keys").SetAttr("jid", jid)
		for i, entry := range entries {
			if i > 0 && entries[i-1].Device == entry.Device {
				return nil, fmt.Errorf("%w: duplicate recipient device", omemo.ErrMalformed)
			}
			keyEl := WithText(NSOMEMO2, "key", omemo.EncodeBase64(entry.Data)).SetAttr("rid", strconv.FormatUint(uint64(entry.Device), 10))
			if entry.Kex {
				keyEl.SetAttr("kex", "true")
			}
			keysEl.Add(keyEl)
		}
		header.Add(keysEl)
	}
	envelope.Add(header)
	if hasPayload {
		if len(payload) == 0 || len(payload) > omemo.MaxWireMessageSize {
			return nil, fmt.Errorf("%w: payload", omemo.ErrMalformed)
		}
		envelope.Add(WithText(NSOMEMO2, "payload", omemo.EncodeBase64(payload)))
	}
	msg, err := buildMessageEnvelope(event)
	if err != nil {
		return nil, err
	}
	msg.Add(envelope)
	msg.Add(New(NSHints, "store"))
	return msg, nil
}

// BuildLegacyMessage builds an OMEMO 0.3 encrypted stanza. Legacy messages
// authenticate only their payload; XEP-0461 reply metadata and the XEP-0308
// correction target are carried outside the encrypted element because the
// legacy payload is body-only. A correction carries no empty fallback marker:
// the decrypted body is the actual replacement content, not fallback text.
func BuildLegacyMessage(event *messaging.Event, sid uint32, iv []byte, keys []LegacyKey, payload []byte, hasPayload bool) (*Element, error) {
	if event == nil {
		return nil, errors.New("nil message")
	}
	if event.Kind == messaging.EventEdit && event.Replaces == "" {
		return nil, errors.New("legacy edit requires a replacement target")
	}
	if !omemo.ValidDeviceID(sid) || len(iv) != 12 || len(keys) == 0 || len(keys) > omemo.MaxDevices*2 {
		return nil, fmt.Errorf("%w: legacy OMEMO message", omemo.ErrMalformed)
	}
	envelope := New(NSLegacyOMEMO, "encrypted")
	header := New(NSLegacyOMEMO, "header").SetAttr("sid", strconv.FormatUint(uint64(sid), 10))
	sort.Slice(keys, func(i, j int) bool { return keys[i].Device < keys[j].Device })
	for i, key := range keys {
		if !omemo.ValidDeviceID(key.Device) || len(key.Data) == 0 || len(key.Data) > omemo.MaxWireMessageSize {
			return nil, fmt.Errorf("%w: legacy key entry", omemo.ErrMalformed)
		}
		if i > 0 && keys[i-1].Device == key.Device {
			return nil, fmt.Errorf("%w: duplicate legacy recipient", omemo.ErrMalformed)
		}
		keyEl := WithText(NSLegacyOMEMO, "key", omemo.EncodeBase64(key.Data)).SetAttr("rid", strconv.FormatUint(uint64(key.Device), 10))
		if key.PreKey {
			keyEl.SetAttr("prekey", "true")
		}
		header.Add(keyEl)
	}
	header.Add(WithText(NSLegacyOMEMO, "iv", omemo.EncodeBase64(iv)))
	envelope.Add(header)
	if hasPayload {
		if len(payload) == 0 || len(payload) > omemo.MaxWireMessageSize {
			return nil, fmt.Errorf("%w: legacy payload", omemo.ErrMalformed)
		}
		envelope.Add(WithText(NSLegacyOMEMO, "payload", omemo.EncodeBase64(payload)))
	}
	msg, err := buildMessageEnvelope(event)
	if err != nil {
		return nil, err
	}
	msg.Add(envelope)
	if event.Kind == messaging.EventMessage {
		addReplyElement(msg, event)
	}
	if event.Kind == messaging.EventEdit {
		msg.Add(New(NSCorrection, "replace").SetAttr("id", event.Replaces))
	}
	msg.Add(New(NSHints, "store"))
	return msg, nil
}

// LegacyKey is one recipient key in an outgoing OMEMO 0.3 header.
type LegacyKey struct {
	Device uint32
	Data   []byte
	PreKey bool
}

// BuildSCEEnvelope constructs the plaintext SCE envelope for OMEMO 2 content.
func BuildSCEEnvelope(content *Element, from, to string, pad []byte) (*Element, error) {
	if content == nil || content.Name.Space != NSClient || content.Name.Local != "message" {
		return nil, errors.New("SCE content must be a synthetic message")
	}
	if len(content.Children) == 0 || len(pad) < 8 {
		return nil, errors.New("SCE envelope requires content and padding")
	}
	envelope := New(NSSCE, "envelope")
	contentEl := New(NSSCE, "content")
	for _, child := range content.Children {
		if child.Name.Local == "encrypted" || child.Name.Local == "rpad" {
			return nil, errors.New("unsupported element inside SCE content")
		}
		contentEl.Add(child)
	}
	envelope.Add(contentEl)
	envelope.Add(WithText(NSSCE, "rpad", omemo.EncodeBase64(pad)))
	if from != "" {
		envelope.Add(New(NSSCE, "from").SetAttr("jid", from))
	}
	if to != "" {
		envelope.Add(New(NSSCE, "to").SetAttr("jid", to))
	}
	return envelope, nil
}

// DecodeSCEEnvelope parses and validates a decrypted SCE envelope, returning a
// synthetic jabber:client message containing the authenticated content.
func DecodeSCEEnvelope(data []byte, expectedFrom, expectedTo string, requireFrom bool) (*Element, error) {
	if len(data) > omemo.MaxSCEBytes {
		return nil, fmt.Errorf("%w: SCE envelope too large", omemo.ErrMalformed)
	}
	root, err := ParseXML(data)
	if err != nil {
		return nil, fmt.Errorf("%w: SCE XML: %v", omemo.ErrMalformed, err)
	}
	if root.Name.Space != NSSCE || root.Name.Local != "envelope" {
		return nil, fmt.Errorf("%w: SCE root", omemo.ErrMalformed)
	}
	var content, rpad, from, to, timestamp *Element
	for _, child := range root.Children {
		if child.Name.Space != NSSCE {
			return nil, fmt.Errorf("%w: SCE child namespace", omemo.ErrMalformed)
		}
		switch child.Name.Local {
		case "content":
			if content != nil {
				return nil, fmt.Errorf("%w: duplicate SCE content", omemo.ErrMalformed)
			}
			content = child
		case "rpad":
			// XEP-0420 §4 allows arbitrarily large padding values within the
			// overall stanza size bound; do not impose a smaller rpad limit.
			if rpad != nil {
				return nil, fmt.Errorf("%w: duplicate SCE rpad", omemo.ErrMalformed)
			}
			rpad = child
		case "from":
			if from != nil {
				return nil, fmt.Errorf("%w: duplicate SCE from", omemo.ErrMalformed)
			}
			from = child
		case "to":
			if to != nil {
				return nil, fmt.Errorf("%w: duplicate SCE to", omemo.ErrMalformed)
			}
			to = child
		case "time":
			if timestamp != nil {
				return nil, fmt.Errorf("%w: duplicate SCE time", omemo.ErrMalformed)
			}
			timestamp = child
			if len(child.Children) > 0 || strings.TrimSpace(child.Text) != "" {
				return nil, fmt.Errorf("%w: SCE time contains content", omemo.ErrMalformed)
			}
			stamp := child.Attr("stamp")
			if _, err := time.Parse(time.RFC3339Nano, stamp); err != nil {
				return nil, fmt.Errorf("%w: invalid SCE time stamp", omemo.ErrMalformed)
			}
		default:
			return nil, fmt.Errorf("%w: unknown SCE affix", omemo.ErrMalformed)
		}
	}
	if content == nil || rpad == nil {
		return nil, fmt.Errorf("%w: missing SCE content or rpad", omemo.ErrMalformed)
	}
	if from == nil {
		if requireFrom {
			return nil, fmt.Errorf("%w: missing SCE from", omemo.ErrMalformed)
		}
	} else {
		fromJID, err := identity.ParseJID(from.Attr("jid"))
		if err != nil || fromJID.Resource != "" {
			return nil, fmt.Errorf("%w: SCE from jid", omemo.ErrMalformed)
		}
		if expectedFrom != "" {
			expected, err := identity.ParseJID(expectedFrom)
			if err != nil || !fromJID.EqualBare(expected.Bare()) {
				return nil, fmt.Errorf("%w: SCE from mismatch", omemo.ErrMalformed)
			}
		}
	}
	if to != nil {
		toJID, err := identity.ParseJID(to.Attr("jid"))
		if err != nil || toJID.Resource != "" {
			return nil, fmt.Errorf("%w: SCE to jid", omemo.ErrMalformed)
		}
		if expectedTo != "" {
			expected, err := identity.ParseJID(expectedTo)
			if err != nil || !toJID.EqualBare(expected.Bare()) {
				return nil, fmt.Errorf("%w: SCE to mismatch", omemo.ErrMalformed)
			}
		}
	} else if expectedTo != "" {
		return nil, fmt.Errorf("%w: missing SCE to", omemo.ErrMalformed)
	}
	msg := New(NSClient, "message")
	for _, child := range content.Children {
		if child.Name.Space == "" {
			return nil, fmt.Errorf("%w: SCE content child has no namespace", omemo.ErrMalformed)
		}
		if child.Name.Local == "encrypted" || child.Name.Local == "message" {
			return nil, fmt.Errorf("%w: forbidden element in SCE content", omemo.ErrMalformed)
		}
		if child.Name.Space == NSHints || child.Name.Space == NSStanzaID || child.Name.Space == NSDelay {
			return nil, fmt.Errorf("%w: server-processed element in SCE content", omemo.ErrMalformed)
		}
		msg.Add(child)
	}
	return msg, nil
}

func appendPubSubForm(parent *Element, formType string, fields [][2]string) {
	x := New(NSDataForm, "x").SetAttr("type", "submit")
	x.Add(New(NSDataForm, "field").SetAttr("var", "FORM_TYPE").SetAttr("type", "hidden").
		Add(WithText(NSDataForm, "value", formType)))
	for _, field := range fields {
		x.Add(New(NSDataForm, "field").SetAttr("var", field[0]).Add(WithText(NSDataForm, "value", field[1])))
	}
	parent.Add(x)
}

// BuildPubSubFetch requests items from a PEP/pubsub node.
func BuildPubSubFetch(to, node string, itemIDs []string, id string) *Element {
	iq := New(NSClient, "iq").SetAttr("type", "get").SetAttr("id", id)
	if to != "" {
		iq.SetAttr("to", to)
	}
	items := New(NSPubSub, "items").SetAttr("node", node)
	for _, itemID := range itemIDs {
		items.Add(New(NSPubSub, "item").SetAttr("id", itemID))
	}
	iq.Add(New(NSPubSub, "pubsub").Add(items))
	return iq
}

// BuildPubSubPublish publishes one item, optionally setting node options via
// publish-options.
func BuildPubSubPublish(to, node, itemID string, payload *Element, options [][2]string, id string) *Element {
	iq := New(NSClient, "iq").SetAttr("type", "set").SetAttr("id", id)
	if to != "" {
		iq.SetAttr("to", to)
	}
	pubsub := New(NSPubSub, "pubsub")
	item := New(NSPubSub, "item")
	if itemID != "" {
		item.SetAttr("id", itemID)
	}
	item.Add(payload)
	pubsub.Add(New(NSPubSub, "publish").SetAttr("node", node).Add(item))
	if len(options) > 0 {
		po := New(NSPubSub, "publish-options")
		appendPubSubForm(po, "http://jabber.org/protocol/pubsub#publish-options", options)
		pubsub.Add(po)
	}
	iq.Add(pubsub)
	return iq
}

// BuildPubSubConfigure reconfigures an existing PEP node through the owner
// namespace after a publish-options conflict.
func BuildPubSubConfigure(to, node string, fields [][2]string, id string) *Element {
	iq := New(NSClient, "iq").SetAttr("type", "set").SetAttr("id", id)
	if to != "" {
		iq.SetAttr("to", to)
	}
	pubsub := New(NSPubSubOwner, "pubsub")
	configure := New(NSPubSubOwner, "configure").SetAttr("node", node)
	appendPubSubForm(configure, "http://jabber.org/protocol/pubsub#node_config", fields)
	iq.Add(pubsub.Add(configure))
	return iq
}

// BuildPubSubRetract removes one item from our own PEP node.
func BuildPubSubRetract(to, node, itemID, id string) *Element {
	iq := New(NSClient, "iq").SetAttr("type", "set").SetAttr("id", id)
	if to != "" {
		iq.SetAttr("to", to)
	}
	pubsub := New(NSPubSub, "pubsub")
	retract := New(NSPubSub, "retract").SetAttr("node", node).SetAttr("notify", "true")
	retract.Add(New(NSPubSub, "item").SetAttr("id", itemID))
	iq.Add(pubsub.Add(retract))
	return iq
}

func pubSubItems(iq *Element, node string) ([]*Element, error) {
	if iq == nil || iq.Attr("type") == "error" {
		return nil, errors.New("pubsub IQ failed")
	}
	pubsub := iq.Child(NSPubSub, "pubsub")
	if pubsub == nil {
		return nil, fmt.Errorf("%w: missing pubsub element", omemo.ErrMalformed)
	}
	var found []*Element
	for _, items := range pubsub.ChildrenNamed(NSPubSub, "items") {
		if items.Attr("node") != node {
			continue
		}
		found = append(found, items.ChildrenNamed(NSPubSub, "item")...)
	}
	return found, nil
}

// BuildOMEMODeviceList builds the <devices> payload.
func BuildOMEMODeviceList(devices []OMEMODevice) *Element {
	root := New(NSOMEMO2, "devices")
	seen := make(map[uint32]struct{}, len(devices))
	// Sort for deterministic output and drop duplicate ids.
	sorted := append([]OMEMODevice(nil), devices...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].ID < sorted[j].ID })
	for _, dev := range sorted {
		if !omemo.ValidDeviceID(dev.ID) {
			continue
		}
		if _, ok := seen[dev.ID]; ok {
			continue
		}
		seen[dev.ID] = struct{}{}
		el := New(NSOMEMO2, "device").SetAttr("id", strconv.FormatUint(uint64(dev.ID), 10))
		if dev.Label != "" && len(dev.LabelSig) > 0 {
			el.SetAttr("label", dev.Label).SetAttr("labelsig", omemo.EncodeBase64(dev.LabelSig))
		}
		root.Add(el)
	}
	return root
}

// DecodeOMEMODeviceList parses a fetched OMEMO 2 devices node.
func DecodeOMEMODeviceList(iq *Element) ([]OMEMODevice, error) {
	items, err := pubSubItems(iq, OMEMONodeDevices)
	if err != nil {
		return nil, err
	}
	if len(items) == 0 {
		return nil, nil
	}
	var chosen *Element
	for _, item := range items {
		if item.Attr("id") == "current" {
			if chosen != nil {
				return nil, fmt.Errorf("%w: duplicate current device list", omemo.ErrMalformed)
			}
			chosen = item
		}
	}
	if chosen == nil {
		if len(items) != 1 {
			return nil, fmt.Errorf("%w: multiple device list items", omemo.ErrMalformed)
		}
		chosen = items[0]
	}
	var list *Element
	for _, child := range chosen.Children {
		if child.Name.Space == NSOMEMO2 && child.Name.Local == "devices" {
			if list != nil {
				return nil, fmt.Errorf("%w: duplicate devices element", omemo.ErrMalformed)
			}
			list = child
		} else {
			return nil, fmt.Errorf("%w: unexpected device list child", omemo.ErrMalformed)
		}
	}
	if list == nil {
		return nil, fmt.Errorf("%w: missing devices element", omemo.ErrMalformed)
	}
	if len(list.Children) > omemo.MaxDevices {
		return nil, fmt.Errorf("%w: too many devices", omemo.ErrMalformed)
	}
	var out []OMEMODevice
	seen := make(map[uint32]struct{})
	for _, dev := range list.Children {
		if dev.Name.Space != NSOMEMO2 || dev.Name.Local != "device" {
			return nil, fmt.Errorf("%w: unexpected device list child", omemo.ErrMalformed)
		}
		id, err := parseUint32Attr(dev, "id")
		if err != nil {
			return nil, err
		}
		if _, ok := seen[id]; ok {
			return nil, fmt.Errorf("%w: duplicate device id", omemo.ErrMalformed)
		}
		seen[id] = struct{}{}
		device := OMEMODevice{ID: id}
		if label := dev.Attr("label"); label != "" {
			if len([]rune(label)) <= 106 {
				device.Label = label
			}
			if sig := dev.Attr("labelsig"); sig != "" {
				raw, err := omemo.DecodeBase64(sig, 128)
				if err == nil && len(raw) == 64 {
					device.LabelSig = raw
				}
			}
		}
		if len(out)+1 > omemo.MaxDevices {
			return nil, fmt.Errorf("%w: too many devices", omemo.ErrMalformed)
		}
		out = append(out, device)
	}
	return out, nil
}

// BuildOMEMOBundle builds the <bundle> payload for our device.
func BuildOMEMOBundle(bundle *omemo.Bundle) *Element {
	root := New(NSOMEMO2, "bundle")
	root.Add(WithText(NSOMEMO2, "spk", omemo.EncodeBase64(bundle.SignedPreKey)).SetAttr("id", strconv.FormatUint(uint64(bundle.SignedPreKeyID), 10)))
	root.Add(WithText(NSOMEMO2, "spks", omemo.EncodeBase64(bundle.SignedPreKeySignature)))
	root.Add(WithText(NSOMEMO2, "ik", omemo.EncodeBase64(bundle.IdentityKey)))
	prekeys := New(NSOMEMO2, "prekeys")
	for _, pk := range bundle.PreKeys {
		prekeys.Add(WithText(NSOMEMO2, "pk", omemo.EncodeBase64(pk.Public)).SetAttr("id", strconv.FormatUint(uint64(pk.ID), 10)))
	}
	root.Add(prekeys)
	return root
}

// DecodeOMEMOBundle parses the fetched bundle for expectedDevice.
func DecodeOMEMOBundle(iq *Element, expectedDevice uint32) (*omemo.Bundle, error) {
	items, err := pubSubItems(iq, OMEMONodeBundles)
	if err != nil {
		return nil, err
	}
	var chosen *Element
	for _, item := range items {
		if item.Attr("id") == strconv.FormatUint(uint64(expectedDevice), 10) {
			if chosen != nil {
				return nil, fmt.Errorf("%w: duplicate bundle item", omemo.ErrMalformed)
			}
			chosen = item
		}
	}
	if chosen == nil {
		return nil, ErrPubSubItemNotFound
	}
	var bundleEl *Element
	for _, child := range chosen.Children {
		if child.Name.Space == NSOMEMO2 && child.Name.Local == "bundle" {
			if bundleEl != nil {
				return nil, fmt.Errorf("%w: duplicate bundle", omemo.ErrMalformed)
			}
			bundleEl = child
		}
	}
	if bundleEl == nil {
		return nil, fmt.Errorf("%w: missing bundle element", omemo.ErrMalformed)
	}
	b := &omemo.Bundle{}
	seenSPK := false
	seenPrekeys := false
	for _, child := range bundleEl.Children {
		if child.Name.Space != NSOMEMO2 {
			return nil, fmt.Errorf("%w: bundle child namespace", omemo.ErrMalformed)
		}
		switch child.Name.Local {
		case "spk":
			if seenSPK {
				return nil, fmt.Errorf("%w: duplicate spk", omemo.ErrMalformed)
			}
			id, err := parseUint32Attr(child, "id")
			if err != nil {
				return nil, err
			}
			raw, err := omemo.DecodeBase64(strings.TrimSpace(child.Text), 64)
			if err != nil || len(raw) != 32 {
				return nil, fmt.Errorf("%w: bundle spk", omemo.ErrMalformed)
			}
			b.SignedPreKeyID = id
			b.SignedPreKey = raw
			seenSPK = true
		case "spks":
			if len(b.SignedPreKeySignature) != 0 {
				return nil, fmt.Errorf("%w: duplicate spks", omemo.ErrMalformed)
			}
			raw, err := omemo.DecodeBase64(strings.TrimSpace(child.Text), 128)
			if err != nil || len(raw) != 64 {
				return nil, fmt.Errorf("%w: bundle spks", omemo.ErrMalformed)
			}
			b.SignedPreKeySignature = raw
		case "ik":
			if len(b.IdentityKey) != 0 {
				return nil, fmt.Errorf("%w: duplicate ik", omemo.ErrMalformed)
			}
			raw, err := omemo.DecodeBase64(strings.TrimSpace(child.Text), 64)
			if err != nil || len(raw) != 32 {
				return nil, fmt.Errorf("%w: bundle ik", omemo.ErrMalformed)
			}
			b.IdentityKey = raw
		case "prekeys":
			if seenPrekeys {
				return nil, fmt.Errorf("%w: duplicate prekeys", omemo.ErrMalformed)
			}
			seenPrekeys = true
			if len(child.Children) > omemo.MaxPreKeys {
				return nil, fmt.Errorf("%w: too many prekeys", omemo.ErrMalformed)
			}
			for _, pk := range child.Children {
				if pk.Name.Space != NSOMEMO2 || pk.Name.Local != "pk" {
					return nil, fmt.Errorf("%w: prekey child", omemo.ErrMalformed)
				}
				id, err := parseUint32Attr(pk, "id")
				if err != nil {
					return nil, err
				}
				raw, err := omemo.DecodeBase64(strings.TrimSpace(pk.Text), 64)
				if err != nil || len(raw) != 32 {
					return nil, fmt.Errorf("%w: prekey", omemo.ErrMalformed)
				}
				b.PreKeys = append(b.PreKeys, omemo.PreKeyPublic{ID: id, Public: raw})
			}
		default:
			return nil, fmt.Errorf("%w: unknown bundle child", omemo.ErrMalformed)
		}
	}
	if !seenSPK || len(b.IdentityKey) == 0 || len(b.SignedPreKeySignature) == 0 {
		return nil, fmt.Errorf("%w: incomplete bundle", omemo.ErrMalformed)
	}
	if err := omemo.VerifyBundle(b); err != nil {
		return nil, err
	}
	return b, nil
}

// DecodeDecryptedContent converts authenticated content from an SCE envelope
// (or a legacy body) into a messaging event using the already decoded routing
// metadata. The base event is copied; callers own the result.
func DecodeDecryptedContent(base *messaging.Event, content *Element, opts DecodeOptions) (*messaging.Event, error) {
	if base == nil || content == nil {
		return nil, errors.New("missing decrypted content")
	}
	event := *base
	event.Unsupported = nil
	event.Attachments = nil
	event.Body = ""
	event.Kind = ""
	event.Reactions = nil
	event.Formatting = nil
	event.Retracts = ""
	event.Replaces = ""
	event.ReactsTo = ""
	event.ReplyTo = ""
	event.ReplyToJID = identity.JID{}
	event.ReplyFallback = nil
	opts.Decrypted = true
	return decodeMessageContent(content, &event, opts)
}

// BuildBodyMessage builds a synthetic message carrying just a body, used for
// legacy OMEMO payloads whose plaintext is a bare body string.
func BuildBodyMessage(body string) *Element {
	msg := New(NSClient, "message")
	if body != "" {
		msg.Add(WithText(NSClient, "body", body))
	}
	return msg
}
