package engine

import (
	"context"
	"errors"
	"fmt"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/omemo"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/xmpp/wire"
)

func (e *Engine) omemoFetchLegacyDevices(ctx context.Context, jid identity.JID) ([]uint32, error) {
	iq := xmppwire.BuildPubSubFetch(jid.Bare().String(), xmppwire.LegacyNodeDevices, nil, randomID("omemo-legacy-dev-"))
	res, err := e.omemoRequest(ctx, iq)
	if err != nil {
		if cond, ok := omemoIQError(err); ok && cond == "item-not-found" {
			return nil, nil
		}
		return nil, err
	}
	return xmppwire.DecodeLegacyDeviceList(res)
}

func (e *Engine) omemoFetchLegacyBundle(ctx context.Context, jid identity.JID, device uint32) (*omemo.LegacyBundle, error) {
	iq := xmppwire.BuildPubSubFetch(jid.Bare().String(), xmppwire.LegacyBundleNode(device), nil, randomID("omemo-legacy-bundle-"))
	res, err := e.omemoRequest(ctx, iq)
	if err != nil {
		if cond, ok := omemoIQError(err); ok && cond == "item-not-found" {
			return nil, errOMEMOBundleMissing
		}
		return nil, err
	}
	bundle, err := xmppwire.DecodeLegacyBundle(res, device)
	if errors.Is(err, xmppwire.ErrPubSubItemNotFound) {
		return nil, errOMEMOBundleMissing
	}
	return bundle, err
}

func (e *Engine) omemoPublishOwnLegacy(ctx context.Context, acct *omemo.Account) error {
	accountJID := e.cfg.Account.Bare()
	bundle, err := acct.LegacyBundle()
	if err != nil {
		return err
	}
	node := xmppwire.LegacyBundleNode(acct.DeviceID)
	if err := e.omemoPublish(ctx, node, "current", xmppwire.BuildLegacyBundle(bundle),
		[][2]string{{"pubsub#access_model", "open"}},
		[][2]string{{"pubsub#persist_items", "true"}, {"pubsub#max_items", "1"}, {"pubsub#access_model", "open"}},
		randomID("omemo-pub-legacy-bundle-")); err != nil {
		return err
	}
	devices, err := e.omemoFetchLegacyDevices(ctx, accountJID)
	if err != nil {
		return err
	}
	ids := make([]uint32, 0, len(devices)+1)
	for _, id := range devices {
		if id != acct.DeviceID {
			ids = append(ids, id)
		}
	}
	ids = append(ids, acct.DeviceID)
	if err := e.omemoPublish(ctx, xmppwire.LegacyNodeDevices, "current", xmppwire.BuildLegacyDeviceList(ids),
		[][2]string{{"pubsub#access_model", "open"}},
		[][2]string{{"pubsub#persist_items", "true"}, {"pubsub#max_items", "1"}, {"pubsub#access_model", "open"}},
		randomID("omemo-pub-legacy-devices-")); err != nil {
		return err
	}
	published, err := e.omemoFetchLegacyBundle(ctx, accountJID, acct.DeviceID)
	if err != nil {
		return fmt.Errorf("verify published legacy OMEMO bundle: %w", err)
	}
	if !bytesEqual(published.IdentityKey, bundle.IdentityKey) || published.SignedPreKeyID != bundle.SignedPreKeyID || !bytesEqual(published.SignedPreKey, bundle.SignedPreKey) {
		return errors.New("published legacy OMEMO bundle does not match local state")
	}
	listed, err := e.omemoFetchLegacyDevices(ctx, accountJID)
	if err != nil {
		return fmt.Errorf("verify published legacy OMEMO device list: %w", err)
	}
	found := false
	for _, id := range listed {
		if id == acct.DeviceID {
			found = true
			break
		}
	}
	if !found {
		return errors.New("published legacy OMEMO device list does not contain this device")
	}
	e.storeCachedLegacyDevices(accountJID, listed)
	return nil
}

func (e *Engine) omemoUnpublishLegacy(ctx context.Context, acct *omemo.Account) {
	defer e.invalidateCachedLegacyDevices(e.cfg.Account.Bare())
	accountJID := e.cfg.Account.Bare()
	devices, err := e.omemoFetchLegacyDevices(ctx, accountJID)
	if err == nil {
		ids := make([]uint32, 0, len(devices))
		for _, id := range devices {
			if id != acct.DeviceID {
				ids = append(ids, id)
			}
		}
		_ = e.omemoPublish(ctx, xmppwire.LegacyNodeDevices, "current", xmppwire.BuildLegacyDeviceList(ids),
			[][2]string{{"pubsub#access_model", "open"}},
			[][2]string{{"pubsub#persist_items", "true"}, {"pubsub#max_items", "1"}, {"pubsub#access_model", "open"}},
			randomID("omemo-unpub-legacy-devices-"))
	}
	req := xmppwire.BuildPubSubRetract(accountJID.String(), xmppwire.LegacyBundleNode(acct.DeviceID), "current", randomID("omemo-unpub-legacy-bundle-"))
	_, _ = e.omemoRequest(ctx, req)
}
