# Presence and chat states

**Own presence:** enabled by default. The bridge reads the owner's Matrix presence from a shared/bot room (ephemeral events when available, 15s poll fallback). Matrix `online` maps to XMPP available; `unavailable`/`offline` map to available with `<show>away</show>` (never `type=unavailable`), keeping message routing working. Configured show/status/priority supply the baseline. `!xmpp presence auto|online|away` stores a per-Matrix-user mode; `presence auto` follows Matrix, `online` advertises the baseline, `away` advertises away. Inspect a contact with `!xmpp presence <contact-jid>`.

**Roster presence:** accepted contacts' full-resource availability is aggregated per bare JID. The most recently updated resource supplies the show state and status message, so the latest XMPP change is always reflected even when other resources remain connected. Unavailable removes one resource; bare unavailable removes all. Stale state is cleared on fresh connections. Existing Matrix ghosts receive queued, best-effort updates; no portal is created and no fake room state is written. Failed presences are retried with isolated per-contact backoff so one failing ghost cannot block others. Multi-account contacts aggregate across logins using the same newest-source policy.

Matrix-standard presence only distinguishes `online`, `unavailable` (shown as away by most clients) and `offline`; there is no room-level or per-client state for XMPP `chat`/`away`/`xa`/`dnd`. The bridge preserves those states in the status text so every XMPP transition emits a distinct Matrix presence update:

| XMPP show | Matrix presence | Matrix status text |
| --- | --- | --- |
| available | `online` | original status |
| `chat` | `online` | `Chat: <status>` |
| `away` | `unavailable` | `Away: <status>` |
| `xa` | `unavailable` | `Extended away: <status>` |
| `dnd` | `unavailable` | `Do not disturb: <status>` |

When the XMPP status is empty, only the label is used. Matrix clients still render the away-class show as unavailable; the exact state is visible through the status message. The connector logs queued XMPP show/status changes and successful Matrix ghost-presence writes at debug level. A successful write means the homeserver accepted the update; clients receive ephemeral `m.presence` through `/sync`, so client-side delays or how prominently the status text is displayed depend on the homeserver and Matrix client.

**Entity capabilities and PEP:** own presence advertises XEP-0115 caps including `urn:xmpp:avatar:metadata+notify` and `http://jabber.org/protocol/nick+notify`, and the client answers disco#info for its caps node. This opt-in lets contact PEP services deliver XEP-0084 avatar metadata notifications and XEP-0172 nickname updates and last-published items. Contact presence XEP-0153 vCard hashes and PEP events both trigger bounded avatar refreshes.

**Profile status and nickname:** raw XMPP `<status>` values (not the Matrix show labels) and XEP-0172 nicknames update existing direct-room descriptions and names as described in [profile](../profile/README.md).

**Chat states (XEP-0085):** independent of message bodies and always ephemeral. Incoming `composing` sets Matrix typing; other states stop it. Incoming states never create portals or message requests, are not persisted, and are only sent for existing portals. Outgoing Matrix typing is coalesced per portal, sent only on the live connection, never stored in the outbox, and discarded on disconnect. A body and chat state in one stanza both work.
