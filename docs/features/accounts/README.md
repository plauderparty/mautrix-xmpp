# Accounts, login and double puppeting

A Matrix user logs in one or more XMPP accounts through the bridge's standard login UI. The login flow is a single form: bare JID and password. Credentials are proven by a real TLS/SASL connection before the login is saved.

## Multiple accounts

Each XMPP account is a separate `bridgev2` login. Accounts can belong to the same Matrix user and are never merged. The portal receiver is always the login ID, so the same XMPP peer or MUC reached through two accounts produces two independent rooms. This avoids misattributing a sender or mixing two archives.

Two Matrix users cannot own the same XMPP JID. A login conflict is rejected rather than silently reassigning the account.

## Private space per account

`bridgev2`'s personal filtering space is enabled by the connector. Every login therefore has a private space containing the portals that account is in. Users can find each account under its own space, and removing a room from the space does not unbridge it.

The connector embeds the XMPP PNG at build time and uploads it through the appservice bot during startup. New spaces use that uploaded `mxc://` URI as their avatar; when the embedded image changes, existing personal spaces are updated as well.

## Double puppeting

- **XMPP side:** the bridge is logged in as the XMPP account. Messages sent from the user's other XMPP clients arrive through carbons or the archive and appear in Matrix as the Matrix user. Messages sent from Matrix go out from that XMPP account.
- **Matrix side:** `bridgev2` uses the appservice to send as the user. Optional real Matrix double-puppeting can be configured through `bridgev2`'s standard mechanisms. It is not required for text rooms. Encrypted Matrix rooms still terminate encryption at the bridge, which must see plaintext to translate.

Messages sent by the bridge are tagged with a bridge origin ID before sending. The engine suppresses their MUC reflections and archive copies so they are not echoed as new Matrix messages. A message sent from another XMPP client has no such marker and is mirrored normally. The bridge also records the XMPP stanza ID for every bridged message so replies, edits, reactions and retractions can address the original message.

A send that timed out in the Matrix request is marked pending and completed in the background when the XMPP write succeeds. If the bridge process restarts while that send is still pending, the durable outbox still delivers it and echo suppression prevents a duplicate, but `bridgev2`'s in-memory pending mapping is gone. The original Matrix event then has no remote-ID reference, so later edits or replies targeting that specific event may not bridge. Delivery itself is not lost.

## Security

See [the security model](../../security.md). Passwords are encrypted with a key kept outside the database.
