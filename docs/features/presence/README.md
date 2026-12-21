# Presence and chat states

The bridge synchronizes availability in both directions while keeping the
XMPP account connected when Matrix reports the owner as offline or away.

- **Own account presence:** the XMPP account advertises presence automatically.
  The bridge reads the owning Matrix user's presence from a room shared with
  the bot (the management/bot room is preferred, otherwise the first joined
  room containing the user). Matrix `online` maps to XMPP available, while
  Matrix `unavailable` and `offline` map to an available XMPP stanza with
  `<show>away</show>` (never `type="unavailable"`), so XMPP message routing is
  not disrupted. The Matrix status message becomes the XMPP status when set.
  Ephemeral `m.presence` events are used when the homeserver pushes them, with
  a periodic presence poll (15 seconds) over a shared room as the fallback.
- **Presence mode:** `!xmpp presence auto` follows Matrix automatically
  (default), `!xmpp presence online` always advertises the configured baseline
  available presence, and `!xmpp presence away` always advertises XMPP away.
  The mode is stored per Matrix user and applies to all of that user's XMPP
  accounts. `presence_show`, `presence_status` and `presence_priority` in the
  connector config remain the baseline available presence for online/auto
  modes.
- **Roster contact presence:** presence received from accepted roster contacts
  is aggregated per bare JID and full resource. Priority selects the summary
  resource; any available resource makes the contact online. Unavailable
  presence removes only that resource, while bare-JID unavailable removes all
  resources. Data is bounded and discarded on a fresh connection until the
  server replays it. Changes are forwarded asynchronously to Matrix: available
  and chat shows become `online`, away/xa/dnd become `unavailable` with the
  XMPP status as status text, and no available resource becomes `offline`.
  Multiple XMPP logins for the same contact ghost are aggregated, preferring an
  online resource by priority.
- **Advertised nicknames:** an XEP-0172 nickname in available presence is
  remembered per resource and persisted as a display hint for accepted
  contacts. Going offline or reconnecting keeps the last nickname, while an
  online presence that stops advertising one clears it. It can name a direct
  chat when the account owner has not set a roster name for the contact.
- **Ghost updates are best-effort:** Matrix has no reliable appservice-ghost
  presence API on every homeserver, and many Matrix clients do not display
  presence for bridged users. Updates only apply to ghosts that already exist,
  never create portals or fake presence with room messages/state, and are
  retried on the next presence change if the homeserver rejects them.

Inspect cached roster availability without changing your own mode using:

```text
!xmpp presence <contact-jid> [account-jid]
```

`offline or not yet observed` also covers contacts who do not share presence
with the account or who have not sent presence since the last fresh connection.
Presence is only available for contacts known to the roster.

XEP-0085 chat states are independent of message content. Incoming `composing`
sets Matrix typing with a timeout, and any other state stops it. Incoming chat
states never create portals or message requests and are not persisted. Outgoing
Matrix typing is ephemeral, coalesced per portal, dropped while disconnected and
never placed in the durable outbox, so it cannot be replayed after reconnecting.
A message that carries both a body and a chat state delivers both; the body
remains the durable message. The client advertises XEP-0085 and its other
message features through disco#info.
