# Accounts, login and double puppeting

A Matrix user logs in one or more bare XMPP JIDs through the bridge login form (JID, MUC nickname or `-`, password). Credentials are verified over TLS/SASL before the encrypted password is saved. A JID can belong to only one login; attempts to share it are rejected.

Each login is a separate `bridgev2` login and gets its own account-scoped portals: `dm:<peer>`, `muc:<room>`, `pm:<room>/<occupant>`. The same peer reached by two accounts becomes two Matrix rooms. When enabled, each login gets a private filtering space; room removal from the space does not unbridge it. The embedded bridge icon is uploaded by the appservice bot and refreshed on startup/space changes; explicit bot avatar config (`mxc://` or `remove`) wins.

Messages sent from another XMPP client are mirrored to Matrix as the owner (`FromSelf`); messages sent by the bridge carry an origin ID and are suppressed on echo. Updates to direct-chat names/topics come from roster/presence display-name hints. Matrix sends become pending until XEP-0198 acknowledgement or write acceptance; process restarts mark unconfirmed initial sends failed/uncertain rather than replaying an unmapped send.

Optional Matrix double-puppeting follows bridgev2 configuration. Matrix room encryption still terminates at the bridge, which needs plaintext to translate.

## Language

Default copy is English; `network.xmpp.language` can select `en` or `de`. `!xmpp language <en|de>` stores a per-Matrix-user override and `!xmpp language reset` clears it. Unsupported overrides fall back to English. Command names, arguments, JIDs, fingerprints and wire data never change with language.

See [security](../../security.md) for credential/key handling.
