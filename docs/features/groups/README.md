# Groups (MUC)

An XMPP Multi-User Chat room maps to one Matrix room scoped to one XMPP login.

## Joining

Use the bridge bot's standard start-chat command with a `muc:` identifier:

```text
!xmpp start-chat muc:room@conference.example.org
```

When the Matrix user has several XMPP logins, pass the bare JID of the login as the first argument. The bridge joins the MUC with the login's configured nickname, waits for the server's self-presence confirmation, then creates or opens the Matrix room.

To create a new room explicitly, use a `muc-new:` identifier:

```text
!xmpp start-chat muc-new:room@conference.example.org
```

A newly created room defaults to persistent, members-only, moderator-only JIDs and allows invitations. Add `?public=true` for a public room or `?nick=<nick>` to choose an occupant nick. The bridge verifies that the server reported successful room creation, submits the configuration form, re-reads it, and refuses to adopt a pre-existing room. A failed configuration leaves the room instead of deleting it.

## Invitations

A mediated MUC invitation creates a Matrix invitation from the inviter ghost. The bridge does not join until the Matrix user accepts. Acceptance joins with the account's configured nick and the invitation password, which is stored encrypted only while the invitation is pending. Declining sends an XMPP decline without joining. Incoming invitations are never auto-accepted.

## Private messages

A private message from a room occupant (`type='chat'` from the room nick) maps to a separate direct Matrix portal. That portal is scoped to the room and the occupant ID, never to the real JID, so it cannot merge with a normal direct chat or reveal a hidden JID. A nick change keeps the same portal because addressing is resolved from the current roster. When the occupant leaves, pending sends fail rather than going to whoever later receives the nick. XMPP addresses private messages by room nick, so a race between the final roster check and delivery cannot be eliminated; the bridge never falls back to a real JID to avoid it.

## Room avatars

Where a room advertises `vcard-temp` support and XEP-0486 room info, the advertised avatar hash is verified before the image is uploaded to Matrix media. Only passive raster images in the formats and within the size limit defined in `src/xmpp/wire` are accepted; SVG and remote fetches are refused. Matrix room-avatar changes are mirrored only when the bridge account is an XMPP room owner. Removal publishes an empty vCard. Support is experimental and is not inferred for rooms that do not advertise it.

The desired room membership is persisted in `mautrix_xmpp_mucs`. A reconnect or bridge restart rejoins the room without user action. The join deliberately requests no MUC history; history is handled through MAM rather than replaying old groupchat messages during join.

## Membership and identity

Occupant presence becomes Matrix membership and power levels through `PowerLevel` in `src/features/groups`: owner, admin, moderator and member roles map to their corresponding Matrix levels, outcasts (bans) map to banned, and unknown roles grant nothing.

- If a room discloses a real JID and `allow_real_jid` is enabled, that JID identifies the ghost across rooms.
- In anonymous rooms the ghost is scoped to the room and occupant ID, so hidden JIDs never leak.
- A nick change appears as the old occupant leaving and the new nick joining. In an anonymous room this is a different ghost because the server gives no stable identity.
- Self-presence is not forwarded as another member; the Matrix user owns the room. A group message from the account's own nick in another XMPP client appears as the Matrix user's own message.
- A self nick change preserves the other cached occupants instead of treating the room as freshly joined.

The room subject updates the Matrix topic and is used as the Matrix name only when the room has no separate configured name. An empty subject clears the topic. A Matrix topic change is sent back as a MUC subject change. A Matrix room-name change updates the MUC configuration name, requires owner or admin rights, and is verified by reading the configuration back. Room mapping always uses the immutable room JID (`muc:<room@service>`), never the name, subject or description, so renaming a room cannot detach it from its XMPP room. Deleting the bridged Matrix chat leaves the MUC and removes its persisted subscription; direct chats are only unbridged locally.

## Limits

- Room configuration forms are read only during creation; later Matrix name, topic and access changes are not comprehensive MUC configuration synchronization.
- MUC private-message history is not imported from archives, and a new occupancy that happens to reuse an occupant ID is not merged across rooms.
- Private messages sent from another XMPP client are not yet imported from their sent carbons; they are ignored rather than misaddressed to the room. Replies and new messages from Matrix work through the participant-scoped portal.
- Avatars are unavailable unless the joined room advertises the feature. A service may update its room-info hash only after a configuration change.
- MIX is not implemented. See [advanced](../advanced/README.md).
- Two XMPP accounts joining one MUC produce two independent Matrix rooms by design.
