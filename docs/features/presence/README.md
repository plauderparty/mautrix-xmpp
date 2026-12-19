# Presence and chat states

The bridge keeps two separate notions of availability:

- **Own account presence:** while connected, the XMPP account advertises available
  presence. `presence_show` (empty, `chat`, `away`, `xa` or `dnd`),
  `presence_status` and `presence_priority` (-128 to 127) configure that
  presence. It does not follow individual Matrix client activity, because the
  XMPP account may also be used by other clients and must stay reachable while
  the bridge is connected.
- **Roster contact presence:** presence received from accepted roster contacts
  is aggregated per bare JID and full resource. Priority selects the summary
  resource; any available resource makes the contact online. Unavailable
  presence removes only that resource, while bare-JID unavailable removes all
  resources. Data is bounded and discarded on a fresh connection until the
  server replays it.

Matrix has no reliable appservice-ghost presence API, and most Matrix clients do
not display presence for bridged users. The bridge therefore does not fake
presence with messages or room state. Inspect cached roster availability with:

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
