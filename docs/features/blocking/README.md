# Blocking

XMPP users can be blocked from their direct Matrix portal. Blocking is stored per XMPP account and enforced locally for direct and MUC private messages before any event can be delivered to Matrix. Outbound messages to a blocked peer are refused instead of being queued.

When the XMPP server advertises XEP-0191 Blocking Command (`urn:xmpp:blocking`), block and unblock operations are synchronized to the server, server pushes update Matrix portal state, and pending changes are retried after reconnecting. Servers without XEP-0191 are still supported through local enforcement. Unsupported spam reporting is ignored; blocking itself works.

The bridge bot sends a private notice to the Matrix user in the bridge management room whenever a block entry is added or removed, whether the change came from Matrix or the XMPP side.

Blocking affects direct chats and MUC private conversations from the blocked JID. Public group messages are not dropped by the local filter; servers that enforce XEP-0191 may still filter traffic according to the server's implementation.
