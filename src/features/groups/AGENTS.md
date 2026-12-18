# Groups feature — instructions for contributors and AI agents

Scope: MUC occupant identity, anonymous-room policy and affiliation/role to Matrix power mapping.

Invariants:

- The occupant ID is authoritative in a room. Nicknames change; occupant IDs and real JIDs (when disclosed) are the stable identity inputs.
- Never use a real JID to construct a ghost ID unless the room disclosed it and `allowRealJID` is true.
- Unknown affiliation/role values map to unprivileged, never to admin.
- An outcast always maps to power level -1 even if a stale role says moderator.
- Do not add Matrix API calls here. Returns IDs and levels only.
- Tests must include hidden-JID, rename, moderator, owner and outcast cases.
- A room is only bridgeable after the server confirms self-presence with status 110. Never mark it joined when sending the join request.
- Desired MUC memberships are persisted before the join and rolled back if a first join fails. Reconnect re-sends joins before the outbox starts, so a queued group message cannot overtake room presence.
- A confirmed self-presence starts a fresh occupant list; emit leaves for the previous cached occupants so stale Matrix ghosts are removed.
- Do not auto-accept MUC invitations. Only a user's explicit start-chat request joins a room.
