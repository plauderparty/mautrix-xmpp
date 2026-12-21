package xmppwire

import (
	"fmt"
	"sort"
	"strconv"
	"strings"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/omemo"
)

// LegacyDeviceIDString formats a legacy OMEMO device id.
func LegacyDeviceIDString(id uint32) string { return strconv.FormatUint(uint64(id), 10) }

// LegacyBundleNode returns the per-device PEP node for OMEMO 0.3 bundles.
func LegacyBundleNode(device uint32) string {
	return LegacyBundlePrefix + LegacyDeviceIDString(device)
}

// BuildLegacyDeviceList builds the <list> payload for the legacy devicelist node.
func BuildLegacyDeviceList(devices []uint32) *Element {
	list := New(NSLegacyOMEMO, "list")
	sorted := append([]uint32(nil), devices...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	seen := make(map[uint32]struct{}, len(sorted))
	for _, id := range sorted {
		if !omemo.ValidDeviceID(id) {
			continue
		}
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		list.Add(New(NSLegacyOMEMO, "device").SetAttr("id", LegacyDeviceIDString(id)))
	}
	return list
}

// DecodeLegacyDeviceList parses the OMEMO 0.3 devicelist node.
func DecodeLegacyDeviceList(iq *Element) ([]uint32, error) {
	items, err := pubSubItems(iq, LegacyNodeDevices)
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
				return nil, fmt.Errorf("%w: duplicate legacy device list", omemo.ErrMalformed)
			}
			chosen = item
		}
	}
	if chosen == nil {
		if len(items) != 1 {
			return nil, fmt.Errorf("%w: multiple legacy device list items", omemo.ErrMalformed)
		}
		chosen = items[0]
	}
	var list *Element
	for _, child := range chosen.Children {
		if child.Name.Space == NSLegacyOMEMO && child.Name.Local == "list" {
			if list != nil {
				return nil, fmt.Errorf("%w: duplicate legacy list", omemo.ErrMalformed)
			}
			list = child
		} else {
			return nil, fmt.Errorf("%w: unexpected legacy device list child", omemo.ErrMalformed)
		}
	}
	if list == nil {
		return nil, fmt.Errorf("%w: missing legacy list", omemo.ErrMalformed)
	}
	if len(list.Children) > omemo.MaxDevices {
		return nil, fmt.Errorf("%w: too many legacy devices", omemo.ErrMalformed)
	}
	seen := make(map[uint32]struct{}, len(list.Children))
	out := make([]uint32, 0, len(list.Children))
	for _, dev := range list.Children {
		if dev.Name.Space != NSLegacyOMEMO || dev.Name.Local != "device" {
			return nil, fmt.Errorf("%w: unexpected legacy device entry", omemo.ErrMalformed)
		}
		id, err := parseUint32Attr(dev, "id")
		if err != nil {
			return nil, err
		}
		if _, ok := seen[id]; ok {
			return nil, fmt.Errorf("%w: duplicate legacy device id", omemo.ErrMalformed)
		}
		seen[id] = struct{}{}
		out = append(out, id)
	}
	return out, nil
}

// BuildLegacyBundle builds the OMEMO 0.3 <bundle> payload.
func BuildLegacyBundle(b *omemo.LegacyBundle) *Element {
	root := New(NSLegacyOMEMO, "bundle")
	root.Add(WithText(NSLegacyOMEMO, "signedPreKeyPublic", omemo.EncodeBase64(b.SignedPreKey)).
		SetAttr("signedPreKeyId", LegacyDeviceIDString(b.SignedPreKeyID)))
	root.Add(WithText(NSLegacyOMEMO, "signedPreKeySignature", omemo.EncodeBase64(b.SignedPreKeySignature)))
	root.Add(WithText(NSLegacyOMEMO, "identityKey", omemo.EncodeBase64(b.IdentityKey)))
	prekeys := New(NSLegacyOMEMO, "prekeys")
	for _, pk := range b.PreKeys {
		prekeys.Add(WithText(NSLegacyOMEMO, "preKeyPublic", omemo.EncodeBase64(pk.Public)).
			SetAttr("preKeyId", LegacyDeviceIDString(pk.ID)))
	}
	root.Add(prekeys)
	return root
}

// DecodeLegacyBundle parses an OMEMO 0.3 bundle for expectedDevice.
func DecodeLegacyBundle(iq *Element, expectedDevice uint32) (*omemo.LegacyBundle, error) {
	node := LegacyBundleNode(expectedDevice)
	items, err := pubSubItems(iq, node)
	if err != nil {
		return nil, err
	}
	if len(items) == 0 {
		return nil, ErrPubSubItemNotFound
	}
	var chosen *Element
	for _, item := range items {
		if item.Attr("id") == "current" || item.Attr("id") == LegacyDeviceIDString(expectedDevice) {
			if chosen != nil {
				return nil, fmt.Errorf("%w: duplicate legacy bundle item", omemo.ErrMalformed)
			}
			chosen = item
		}
	}
	if chosen == nil {
		if len(items) == 1 {
			chosen = items[0]
		} else {
			return nil, ErrPubSubItemNotFound
		}
	}
	var bundleEl *Element
	for _, child := range chosen.Children {
		if child.Name.Space == NSLegacyOMEMO && child.Name.Local == "bundle" {
			if bundleEl != nil {
				return nil, fmt.Errorf("%w: duplicate legacy bundle", omemo.ErrMalformed)
			}
			bundleEl = child
		}
	}
	if bundleEl == nil {
		return nil, fmt.Errorf("%w: missing legacy bundle", omemo.ErrMalformed)
	}
	b := &omemo.LegacyBundle{}
	seenSPK, seenIdentity, seenPrekeys := false, false, false
	for _, child := range bundleEl.Children {
		if child.Name.Space != NSLegacyOMEMO {
			return nil, fmt.Errorf("%w: legacy bundle child namespace", omemo.ErrMalformed)
		}
		switch child.Name.Local {
		case "signedPreKeyPublic":
			if seenSPK {
				return nil, fmt.Errorf("%w: duplicate legacy signed prekey", omemo.ErrMalformed)
			}
			id, err := parseUint32Attr(child, "signedPreKeyId")
			if err != nil {
				return nil, err
			}
			raw, err := omemo.DecodeBase64(strings.TrimSpace(child.Text), 64)
			if err != nil || len(raw) != 33 || raw[0] != 0x05 {
				return nil, fmt.Errorf("%w: legacy signed prekey", omemo.ErrMalformed)
			}
			b.SignedPreKeyID, b.SignedPreKey, seenSPK = id, raw, true
		case "signedPreKeySignature":
			if len(b.SignedPreKeySignature) != 0 {
				return nil, fmt.Errorf("%w: duplicate legacy signature", omemo.ErrMalformed)
			}
			raw, err := omemo.DecodeBase64(strings.TrimSpace(child.Text), 128)
			if err != nil || len(raw) != 64 {
				return nil, fmt.Errorf("%w: legacy signature", omemo.ErrMalformed)
			}
			b.SignedPreKeySignature = raw
		case "identityKey":
			if seenIdentity {
				return nil, fmt.Errorf("%w: duplicate legacy identity", omemo.ErrMalformed)
			}
			raw, err := omemo.DecodeBase64(strings.TrimSpace(child.Text), 64)
			if err != nil || len(raw) != 33 || raw[0] != 0x05 {
				return nil, fmt.Errorf("%w: legacy identity", omemo.ErrMalformed)
			}
			b.IdentityKey, seenIdentity = raw, true
		case "prekeys":
			if seenPrekeys {
				return nil, fmt.Errorf("%w: duplicate legacy prekeys", omemo.ErrMalformed)
			}
			seenPrekeys = true
			if len(child.Children) > omemo.MaxPreKeys {
				return nil, fmt.Errorf("%w: too many legacy prekeys", omemo.ErrMalformed)
			}
			for _, pk := range child.Children {
				if pk.Name.Space != NSLegacyOMEMO || pk.Name.Local != "preKeyPublic" {
					return nil, fmt.Errorf("%w: legacy prekey child", omemo.ErrMalformed)
				}
				id, err := parseUint32Attr(pk, "preKeyId")
				if err != nil {
					return nil, err
				}
				raw, err := omemo.DecodeBase64(strings.TrimSpace(pk.Text), 64)
				if err != nil || len(raw) != 33 || raw[0] != 0x05 {
					return nil, fmt.Errorf("%w: legacy prekey", omemo.ErrMalformed)
				}
				b.PreKeys = append(b.PreKeys, omemo.LegacyBundlePreKey{ID: id, Public: raw})
			}
		default:
			return nil, fmt.Errorf("%w: unknown legacy bundle child", omemo.ErrMalformed)
		}
	}
	if !seenSPK || !seenIdentity || len(b.SignedPreKeySignature) == 0 {
		return nil, fmt.Errorf("%w: incomplete legacy bundle", omemo.ErrMalformed)
	}
	if err := b.VerifyLegacyBundle(); err != nil {
		return nil, err
	}
	return b, nil
}
