# Accounts, login and double puppeting

A Matrix user logs in one or more XMPP accounts through the bridge's standard login UI. The login flow is a single form: bare JID, group-chat nickname, and password. Enter `-` as the nickname to use the JID localpart. Credentials are proven by a real TLS/SASL connection before the login is saved.

## Multiple accounts

Each XMPP account is a separate `bridgev2` login. Accounts can belong to the same Matrix user and are never merged. The portal receiver is always the login ID, so the same XMPP peer or MUC reached through two accounts produces two independent rooms. This avoids misattributing a sender or mixing two archives.

Two Matrix users cannot own the same XMPP JID. A login conflict is rejected rather than silently reassigning the account.

## Private space per account

Personal filtering spaces are a bridge-level setting, not a connector side effect. When enabled in the bridge configuration, every login has a private space containing the portals that account is in. Users can find each account under its own space, and removing a room from the space does not unbridge it.

The connector embeds the XMPP PNG at build time and uploads it through the appservice bot during startup. The upload is cached by content hash, but the bot profile and personal space avatars are reconciled on every startup and whenever a space is created or loaded, so missing or externally changed avatars are repaired. When the embedded image changes, a new file is uploaded and all personal spaces are updated to it. The same icon is applied to the appservice bot itself when `appservice.bot.avatar` is empty. An explicit `mxc://` avatar or `remove` in that setting remains authoritative and is not overwritten.

## Double puppeting

- **XMPP side:** the bridge is logged in as the XMPP account. Messages sent from the user's other XMPP clients arrive through carbons or the archive and appear in Matrix as the Matrix user. Messages sent from Matrix go out from that XMPP account.
- **Matrix side:** `bridgev2` uses the appservice to send as the user. Optional real Matrix double-puppeting can be configured through `bridgev2`'s standard mechanisms. It is not required for text rooms. Encrypted Matrix rooms still terminate encryption at the bridge, which must see plaintext to translate.

Messages sent by the bridge are tagged with a bridge origin ID before sending. The engine suppresses their MUC reflections and archive copies so they are not echoed as new Matrix messages. A message sent from another XMPP client has no such marker and is mirrored normally. The bridge also records the XMPP stanza ID for every bridged message so replies, edits, reactions and retractions can address the original message.

A Matrix send becomes pending while the server is accepting it and is completed through `bridgev2` once stream management or the server's write acknowledgement confirms it. Reconnects within the same process can continue the send, but a process restart does not replay an unconfirmed initial send: the pending mapping no longer exists, so the original Matrix event is marked failed or uncertain and the user can retry it explicitly. This avoids both unmapped remote messages and duplicate sends.

## Security

See [the security model](../../security.md). Passwords are encrypted with a key kept outside the database.

## Interface language

The connector defaults to English and ships English and German catalogs. Set
`network.xmpp.language` to `en` or `de` to change the bridge default. Matrix
users can override it for their own account with `!xmpp language <en|de>` and
return to the default with `!xmpp language reset`; the override is stored in
the connector preference table and survives restarts and XMPP logout.

Unsupported or stale saved preferences fall back to English, or to the first
available catalog if English is unavailable. Command names and arguments are
never translated. Login instructions, help, notices, OMEMO and presence
replies, and decision prompts use the selected language at delivery time.
Device approval prompts show the localized answer words; both those words and
English `yes`/`no` remain accepted. Message history, JIDs, fingerprints,
protocol identifiers and other network data are untouched.
