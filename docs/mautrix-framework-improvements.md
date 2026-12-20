# mautrix framework improvements

This connector uses the released `bridgev2` APIs without replacing or patching the framework. The following gaps are worked around locally and would be cleaner as public framework extension points.

## Observe Matrix events outside portals

Personal filtering spaces are ordinary Matrix rooms, not portals. Connector callbacks receive portal events, so they never see the owner joining, leaving or rejecting an invite to the space, or removing a direct-chat child.

The connector registers two handlers directly on the concrete `*matrix.Connector.EventProcessor` in `src/connector/space_lifecycle.go`. That works with the current implementation, but it depends on a concrete matrix adapter and its internal event processor rather than a `bridgev2` extension interface.

A suitable framework API would let a `NetworkConnector` register a non-portal room observer (or receive personal-space membership and child-state changes directly) with the room ID, sender, state key and parsed content. Delivery should include events decrypted by the appservice and identify events written by the bridge itself so connectors can ignore their own state changes.

## Reopen a direct message request

Accepting a message request is a one-way transition in `bridgev2`. A connector can set `portal.MessageRequest = true` and save the portal to require acceptance again, but there is no supported API for that transition, no generated state change for clients, and no guarantee that future framework code treats an old portal as a fresh request. The connector currently did this when a direct channel is removed from the personal filtering space.

A framework method that explicitly resets or retires a direct portal's message-request state would make this safe. It should define whether the room is retained, whether existing messages remain visible, and how a new inbound message is presented while the request is pending.

## Consume a Matrix event locally without failing it

The decision gate records a local trust answer and must not forward the
`yes`/`no` message to the contact. `HandleMatrixMessage` has no way to accept
and discard an event: returning nil without a database message is treated as a
connector bug, while returning an error makes bridgev2 log
`Failed to handle Matrix message` at error level and mark the event as failed.
The connector currently returns a user-facing `RespError` explaining that the
answer was recorded but not sent.

A framework result or response flag for "consumed locally, no remote message"
would let those events complete quietly (or carry an informational status)
without pretending a matrix message was saved or reporting an error.

## Custom management room welcome

`bridgev2` sends a hardcoded welcome message when a user invites the bot into a new management room. The `management_room_texts` config fields exist in the framework but are not used by the current release. The connector wraps the bridge bot intent in `src/connector/management_room.go` to replace the management-room welcome and send the regular user help menu immediately afterwards. The wrapper forwards `GetJoinedRooms` for the framework's unknown-room cleanup and replaces the framework `set-pl` handler because that handler type-asserts the bot intent to `*matrix.ASIntent`.

A framework API for configuring management-room welcome messages, or a bot intent decorator that preserves optional interfaces and concrete-intent commands, would remove this workaround.

## Presence observation and ghost presence

`bridgev2.MatrixAPI` has no presence methods. The connector reads the owner's
presence and writes ghost presence through concrete `matrix.ASIntent` clients
(`GetPresence`/`SetPresence`) and observes ephemeral `m.presence` events through
the concrete event processor where homeservers deliver them, falling back to
polling a shared room's presence. A framework API for user presence observation
and ghost presence updates, plus a supported source for Matrix user presence,
would remove these assertions and the polling fallback.
