# mautrix framework improvements

This connector uses the released `bridgev2` APIs without replacing or patching the framework. The following gaps are worked around locally and would be cleaner as public framework extension points.

## Observe Matrix events outside portals

Personal filtering spaces are ordinary Matrix rooms, not portals. Connector callbacks receive portal events, so they never see the owner joining, leaving or rejecting an invite to the space, or removing a direct-chat child.

The connector registers two handlers directly on the concrete `*matrix.Connector.EventProcessor` in `src/connector/space_lifecycle.go`. That works with the current implementation, but it depends on a concrete matrix adapter and its internal event processor rather than a `bridgev2` extension interface.

A suitable framework API would let a `NetworkConnector` register a non-portal room observer (or receive personal-space membership and child-state changes directly) with the room ID, sender, state key and parsed content. Delivery should include events decrypted by the appservice and identify events written by the bridge itself so connectors can ignore their own state changes.

## Reopen a direct message request

Accepting a message request is a one-way transition in `bridgev2`. A connector can set `portal.MessageRequest = true` and save the portal to require acceptance again, but there is no supported API for that transition, no generated state change for clients, and no guarantee that future framework code treats an old portal as a fresh request. The connector currently did this when a direct channel is removed from the personal filtering space.

A framework method that explicitly resets or retires a direct portal's message-request state would make this safe. It should define whether the room is retained, whether existing messages remain visible, and how a new inbound message is presented while the request is pending.
