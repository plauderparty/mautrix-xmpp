# Groups — MUC occupants, anonymity and roles

## Purpose

Policy and identity rules for multi-user chat rooms: how occupants are named
and tracked, when a real JID may be disclosed, and how affiliations map to
Matrix power levels.

## Owns

- `occupant.go`: occupant identity, roster changes and anonymous-room rules.
- `presence.go`: MUC presence interpretation into occupant state.
- Affiliation/role to power-level mapping and tests for hidden JIDs, renames
  and privilege changes.

## Does not own

- Joining, leaving or inviting over the network; `src/engine/muc.go` and
  `invites.go` own those operations. XML presence/invite parsing is in
  `src/xmpp/wire`.
- Matrix ghost creation, room power-level writes or space membership;
  `src/connector/groups.go` and `space*.go` adapt those.
- Persisting desired joins or invitations; `src/store` stores the state.

## Interactions

The engine applies join confirmation, room configuration and presence to the
feature state, then updates ghosts and powers through the connector sink.
Outbound group messages use the occupant identity rules here before routing as
a normal group message or a private MUC message. Message requests and blocking
still take precedence over room membership.

## Invariants

- The occupant ID is authoritative in a room. Nicknames change; occupant IDs
  and real JIDs (when disclosed) are the stable identity inputs.
- Never use a real JID to construct a ghost ID unless the room disclosed it and
  `allowRealJID` is true.
- Unknown affiliation/role values map to unprivileged, never to admin.
- An outcast always maps to banned even if a stale role says moderator.
- A room is only bridgeable after the server confirms the join through
  self-presence. Never mark it joined when sending the join request.
- Desired MUC memberships are persisted before the join and rolled back if a
  first join fails. Reconnect re-sends joins before the outbox starts, so a
  queued group message cannot overtake room presence.
- A confirmed self-presence starts a fresh occupant list; emit leaves for the
  previous cached occupants so stale Matrix ghosts are removed.
- Do not auto-accept MUC invitations. Only an explicit start-chat request joins
  a room.
- Do not add Matrix API calls here. Return IDs, transitions and levels only.
