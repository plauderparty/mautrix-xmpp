# Groups (MUC)

An XMPP Multi-User Chat room maps to one Matrix room scoped to one XMPP login.

## Joining

Use the bridge bot's standard start-chat command with a `muc:` identifier:

```text
!xmpp start-chat muc:room@conference.example.org
```

When the Matrix user has several XMPP logins, pass the bare JID of the login as the first argument. The bridge joins the MUC with the login's configured nickname, waits for the server's self-presence (status 110), then creates or opens the Matrix room. Joining an existing room is supported; creating a new MUC from a Matrix room is not implemented yet.

The desired room membership is persisted in `mautrix_xmpp_mucs`. A reconnect or bridge restart rejoins the room without user action. The join deliberately requests no MUC history; history is handled through MAM rather than replaying old groupchat messages during join.

## Membership and identity

Occupant presence becomes Matrix membership and power levels. Owner maps to 100, admin and moderator to at least 50, members to 0, outcasts (bans) to -1. Unknown roles grant nothing.

- If a room discloses a real JID and `allow_real_jid` is enabled, that JID identifies the ghost across rooms.
- In anonymous rooms the ghost is scoped to the room and occupant ID, so hidden JIDs never leak.
- A nick change appears as the old occupant leaving and the new nick joining. In an anonymous room this is a different ghost because the server gives no stable identity.
- Self-presence is not forwarded as another member; the Matrix user owns the room. A group message from the account's own nick in another XMPP client appears as the Matrix user's own message.
- A self nick change (status 303) preserves the other cached occupants instead of treating the room as freshly joined.

The room subject updates the Matrix name and topic. An empty subject clears the topic. A Matrix topic change is sent back as a MUC subject change. Deleting the bridged Matrix chat leaves the MUC and removes its persisted subscription; direct chats are only unbridged locally.

## Limits

- MUC private messages (type `chat` addressed to an occupant), invitations, room avatars and room configuration forms are not bridged yet. Invitations are not auto-accepted.
- MIX is not implemented. See [advanced](../advanced/README.md).
- Two XMPP accounts joining one MUC produce two independent Matrix rooms by design.
