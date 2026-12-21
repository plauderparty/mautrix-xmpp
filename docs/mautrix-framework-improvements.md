# mautrix framework gaps

The connector uses released `bridgev2` APIs and works around a few missing extension points. These are local, documented workarounds, not framework patches:

- **Non-portal room events:** personal spaces are ordinary rooms, so connector callbacks do not see owner membership changes there. The connector installs handlers directly on the concrete `matrix.Connector.EventProcessor` to observe them; a non-portal room observer API would remove the concrete adapter dependency.
- **Reopen message request:** accepting a request is one-way. Removing a direct portal from a space sets `portal.MessageRequest=true` and saves the portal; a supported transition API would avoid relying on re-saving this field.
- **Consume local commands:** trust answers (`yes`/`no`/numbers) must be consumed without sending to XMPP. `HandleMatrixMessage` has no "handled locally, no remote message" result; returning an error creates noisy status, so the connector returns a user-facing status error.
- **Management-room welcome:** static `management_room_texts` config is unused by the current framework release, so the connector wraps the bot intent to replace the welcome and send help. A real welcome config or bot-intent decorator API would remove the wrapper.
- **Presence/ghost presence:** `MatrixAPI` lacks presence methods. Connector code uses concrete `matrix.ASIntent` (`GetPresence`/`SetPresence`) and observes ephemeral `m.presence` where available, falling back to polling a shared room.
- **Matrix profile updates:** `NetworkAPI` has no callback for owner profile changes and no generic way to read a user profile from the connector. Connector code observes `m.room.member` events and reads the profile through the concrete `ASIntent`; profile-to-network sync is implemented connector-side. A profile-change hook and profile read/write API would remove these adapters.
