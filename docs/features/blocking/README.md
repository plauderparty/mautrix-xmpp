# Blocking

XMPP users can be blocked from their direct Matrix portal. Blocking is stored per XMPP account and applied locally before the Matrix request returns, for direct and MUC private messages, before any event can be delivered to Matrix. Outbound messages to a blocked peer are refused instead of being queued.

When the XMPP server advertises XEP-0191 Blocking Command (`urn:xmpp:blocking`), a background worker synchronizes block and unblock operations to the server, reconciles the server's list on each connection (so blocks created by other XMPP clients are imported), handles server pushes, and retries pending changes after reconnecting. Servers without XEP-0191 are still supported through local enforcement. Unsupported spam reporting is ignored; blocking itself works.

The bridge bot sends a private notice to the Matrix user in the bridge management room whenever a block entry is added or removed, whether the change came from Matrix or the XMPP side. Busy server changes are summarized in one bounded notice. Matrix-initiated notices state that local enforcement is active immediately and that server synchronization runs in the background when supported.

Matrix portal `UserBlocked` reflects the effective state of the bare peer. A server entry for a full JID or domain may affect matching messages without marking every direct portal blocked; removing a bare entry does not clear the state while a domain entry still blocks the peer.

Blocking affects direct chats and MUC private conversations from the blocked JID. For MUC private messages the bridge can enforce a block when the room discloses the occupant's real JID (with `allow_real_jid` enabled); if XMPP does not reveal the participant, the message can only be filtered by the server. Public group messages are not dropped by the local filter; servers that enforce XEP-0191 may still filter traffic according to the server's implementation.
