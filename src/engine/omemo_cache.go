package engine

import (
	"context"
	"time"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/xmpp/wire"
)

type omemoDeviceListCacheEntry struct {
	devices []xmppwire.OMEMODevice
	expires time.Time
}

type omemoLegacyDeviceListCacheEntry struct {
	devices []uint32
	expires time.Time
}

func (e *Engine) clearOMEMODeviceCache() {
	e.omemoDeviceMu.Lock()
	e.omemoDevices = make(map[string]omemoDeviceListCacheEntry)
	e.omemoLegacyDevs = make(map[string]omemoLegacyDeviceListCacheEntry)
	e.omemoDeviceMu.Unlock()
}

func (e *Engine) omemoDeviceCacheKey(jid identity.JID) string {
	return jid.Bare().String()
}

func (e *Engine) cachedOMEMODevices(jid identity.JID) ([]xmppwire.OMEMODevice, bool) {
	key := e.omemoDeviceCacheKey(jid)
	now := e.cfg.Now()
	e.omemoDeviceMu.Lock()
	entry, ok := e.omemoDevices[key]
	if ok && !now.Before(entry.expires) {
		delete(e.omemoDevices, key)
		ok = false
	}
	if ok {
		entry.devices = append([]xmppwire.OMEMODevice(nil), entry.devices...)
	}
	e.omemoDeviceMu.Unlock()
	if !ok {
		return nil, false
	}
	return entry.devices, true
}

func (e *Engine) storeCachedOMEMODevices(jid identity.JID, devices []xmppwire.OMEMODevice) {
	key := e.omemoDeviceCacheKey(jid)
	expires := e.cfg.Now().Add(e.cfg.OMEMODeviceCacheTTL)
	e.omemoDeviceMu.Lock()
	e.omemoDevices[key] = omemoDeviceListCacheEntry{
		devices: append([]xmppwire.OMEMODevice(nil), devices...),
		expires: expires,
	}
	e.omemoDeviceMu.Unlock()
}

func (e *Engine) invalidateCachedOMEMODevices(jid identity.JID) {
	key := e.omemoDeviceCacheKey(jid)
	e.omemoDeviceMu.Lock()
	delete(e.omemoDevices, key)
	e.omemoDeviceMu.Unlock()
}

func (e *Engine) cachedLegacyDevices(jid identity.JID) ([]uint32, bool) {
	key := e.omemoDeviceCacheKey(jid)
	now := e.cfg.Now()
	e.omemoDeviceMu.Lock()
	entry, ok := e.omemoLegacyDevs[key]
	if ok && !now.Before(entry.expires) {
		delete(e.omemoLegacyDevs, key)
		ok = false
	}
	if ok {
		entry.devices = append([]uint32(nil), entry.devices...)
	}
	e.omemoDeviceMu.Unlock()
	if !ok {
		return nil, false
	}
	return entry.devices, true
}

func (e *Engine) storeCachedLegacyDevices(jid identity.JID, devices []uint32) {
	key := e.omemoDeviceCacheKey(jid)
	expires := e.cfg.Now().Add(e.cfg.OMEMODeviceCacheTTL)
	e.omemoDeviceMu.Lock()
	e.omemoLegacyDevs[key] = omemoLegacyDeviceListCacheEntry{
		devices: append([]uint32(nil), devices...),
		expires: expires,
	}
	e.omemoDeviceMu.Unlock()
}

func (e *Engine) invalidateCachedLegacyDevices(jid identity.JID) {
	key := e.omemoDeviceCacheKey(jid)
	e.omemoDeviceMu.Lock()
	delete(e.omemoLegacyDevs, key)
	e.omemoDeviceMu.Unlock()
}

// omemoFetchDevicesCached returns a cached PEP device list when fresh,
// otherwise fetches and caches it. Empty lists are cached too so legacy-only
// contacts do not trigger an OMEMO 2 lookup on every send.
func (e *Engine) omemoFetchDevicesCached(ctx context.Context, jid identity.JID) ([]xmppwire.OMEMODevice, error) {
	if devices, ok := e.cachedOMEMODevices(jid); ok {
		e.log.Debug().Str("jid", jid.Bare().String()).Int("devices", len(devices)).Msg("Using cached OMEMO device list")
		return devices, nil
	}
	start := time.Now()
	devices, err := e.omemoFetchDevices(ctx, jid)
	if err != nil {
		return nil, err
	}
	e.log.Debug().Str("jid", jid.Bare().String()).Dur("duration", time.Since(start)).Int("devices", len(devices)).Msg("Fetched OMEMO device list")
	e.storeCachedOMEMODevices(jid, devices)
	return devices, nil
}

func (e *Engine) omemoFetchLegacyDevicesCached(ctx context.Context, jid identity.JID) ([]uint32, error) {
	if devices, ok := e.cachedLegacyDevices(jid); ok {
		e.log.Debug().Str("jid", jid.Bare().String()).Int("devices", len(devices)).Msg("Using cached legacy OMEMO device list")
		return devices, nil
	}
	start := time.Now()
	devices, err := e.omemoFetchLegacyDevices(ctx, jid)
	if err != nil {
		return nil, err
	}
	e.log.Debug().Str("jid", jid.Bare().String()).Dur("duration", time.Since(start)).Int("devices", len(devices)).Msg("Fetched legacy OMEMO device list")
	e.storeCachedLegacyDevices(jid, devices)
	return devices, nil
}

// invalidateOMEMODeviceIfUnknown drops a cached peer device list when an
// authenticated inbound stanza shows a device that the cache does not list.
// The next send refreshes from PEP instead of missing the new device.
func (e *Engine) invalidateOMEMODeviceIfUnknown(sender identity.JID, legacy bool, device uint32) {
	key := e.omemoDeviceCacheKey(sender)
	e.omemoDeviceMu.Lock()
	defer e.omemoDeviceMu.Unlock()
	if legacy {
		entry, ok := e.omemoLegacyDevs[key]
		if !ok {
			return
		}
		for _, id := range entry.devices {
			if id == device {
				return
			}
		}
		delete(e.omemoLegacyDevs, key)
		return
	}
	entry, ok := e.omemoDevices[key]
	if !ok {
		return
	}
	for _, dev := range entry.devices {
		if dev.ID == device {
			return
		}
	}
	delete(e.omemoDevices, key)
}
