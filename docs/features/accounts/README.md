# Accounts, login and double puppeting

A Matrix user logs in one or more bare XMPP JIDs through the bridge login form (JID, MUC nickname or `-`, password). Credentials are verified over TLS/SASL before the encrypted password is saved. A JID can belong to only one login; attempts to share it are rejected.

Each login is a separate `bridgev2` login and gets its own account-scoped portals: `dm:<peer>`, `muc:<room>`, `pm:<room>/<occupant>`. The same peer reached by two accounts becomes two Matrix rooms. Direct portals have only the Matrix owner and the peer ghost as active members (the owner's own XMPP ghost is never invited), while the bridge bot stays as the hidden functional member. Startup repair reconciles legacy direct rooms, removes only a stale self-ghost, repairs missing owner membership and preserves message-request/blocked state. When enabled, each login gets a private filtering space; room removal from the space does not unbridge it. The embedded bridge icon is uploaded by the appservice bot and refreshed on startup/space changes; explicit bot avatar config (`mxc://` or `remove`) wins.

Every XMPP login owned by one Matrix user receives that user's current Matrix profile avatar automatically. Matrix is authoritative on reconnect and conflict. With double puppeting, an XMPP-side avatar change on the owner's account updates the real Matrix profile (and then all linked logins); without double puppeting the Matrix-side avatar is restored and the account's own `xmpp:<bare JID>` ghost avatar is kept as the fallback for mirrored owner messages. See [avatars](../avatars/README.md).

Messages sent from another XMPP client are mirrored to Matrix as the owner (`FromSelf`); messages sent by the bridge carry an origin ID and are suppressed on echo. Updates to direct-chat names/topics come from roster/presence display-name hints. Matrix sends become pending until XEP-0198 acknowledgement or write acceptance; process restarts mark unconfirmed initial sends failed/uncertain rather than replaying an unmapped send.

Optional Matrix double-puppeting follows bridgev2 configuration. Matrix room encryption still terminates at the bridge, which needs plaintext to translate.

## Language

Default copy is English; `network.xmpp.language` can select `en` or `de`. `!xmpp language <en|de>` stores a per-Matrix-user override and `!xmpp language reset` clears it. Unsupported overrides fall back to English. Command names, arguments, JIDs, fingerprints and wire data never change with language.

See [security](../../security.md) for credential/key handling.
