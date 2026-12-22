# Groups (MUC)

An XMPP MUC maps to one account-scoped Matrix room. Join with `!xmpp start-chat muc:<room>@<service>`, or create a room with `muc-new:<room>@<service>` (persistent, members-only, moderator-only JIDs and invitations allowed by default; `?public=true`, `?nick=<nick>`). Creation verifies status 201, submits/readbacks room config and refuses to adopt an existing room. Reconnects rejoin desired rooms; self-presence status 110 confirms joins and occupant presence received before it is buffered.

**Invitations:** mediated XEP-0045 invitations and direct XEP-0249 invitations create a Matrix invite from the inviter ghost; passwords stay encrypted while pending. Joining occurs only after Matrix acceptance; declining mediated invitations sends an XMPP decline, while XEP-0249 has no standard decline stanza. Incoming invitations are never auto-accepted.

**Occupants and membership:** owner/admin/moderator/participant/visitor/outcast map to Matrix power levels; outcasts become bans. Self is the Matrix owner, not a ghost. Real JIDs identify ghosts only when disclosed and `allow_real_jid` is enabled; otherwise ghosts are room-scoped `muc:<room>/<occupant>`. When a room advertises XEP-0421, the stable occupant ID is used instead of the nick, so nick changes update the same ghost and reconnect renames do not impersonate a new participant. Rooms without that capability retain the bounded XEP-0045 fallback.

**Topics/names/avatars:** groupchat subject updates the Matrix topic (messages with a body/thread are not treated as subject changes; an empty subject clears it). Matrix topic changes use a subject message; name changes require room owner rights and readback. Room avatars use XEP-0486/vCard-temp where advertised, only passive bounded raster images verified by hash; removal publishes an empty vCard. Avatar support is experimental and requires advertisement.

**Private messages:** room/nick chat messages from known occupants map to separate `pm:` portals scoped by occupant identity (never disclosed real JID). Missing/left occupants fail sends. Sent carbons for MUC PMs are not imported.

## Limits

MUC history is fetched via MAM, not join history. Configuration sync is limited to creation settings and later name/topic. Two accounts joining one room create two Matrix rooms.
