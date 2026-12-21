# OMEMO

OMEMO protects conversations on the **XMPP leg** between this bridge account and
other OMEMO-capable XMPP clients. The bridge is an OMEMO endpoint: it decrypts
content before bridging it to Matrix, and Matrix room encryption protects the
Matrix leg only up to the bridge. This is not end-to-end encryption between an
XMPP user and a Matrix user.

## Defaults and lifecycle

OMEMO is enabled by default for every XMPP account; there is no feature flag.
After a connection is authenticated, the bridge probes the account's PEP
service, generates keys if needed, publishes bundles and device lists, and
verifies the result by reading it back. The PEP capability check requires
persistent items, publish-options and item retrieval. Open node access is
requested during publication and checked by read-back rather than requiring a
`pubsub#access-open` advertisement, which some PEP servers omit.

If the server lacks required PEP support or publication/verification fails
definitively, the account's OMEMO is disabled and the Matrix owner receives one
direct notice. It stays disabled across reconnects and restarts without repeated
notices. An inbound OMEMO direct message (OMEMO 2 or legacy) adds one narrowly
scoped trigger: for an account auto-disabled by unsupported PEP or setup
failure, the bridge retries setup once per failure generation in the background,
without blocking the receive loop. Explicitly user-disabled accounts and
integrity/key-file failures never recover automatically. The triggering
encrypted message is retained durably while setup runs; once recovery succeeds
it is decrypted and delivered in arrival order, followed by the local
chat-enabled notice. If recovery or decryption ultimately fails, the retained
message falls back to the normal placeholder. Later messages decrypt normally
once recovery succeeds. The user can inspect state and retry manually with:

```text
!xmpp omemo status [account-jid]
!xmpp omemo enable [account-jid]
!xmpp omemo disable [account-jid]
!xmpp omemo chat <peer-jid> [auto|encrypted|plaintext] [account-jid]
```

`enable` retries setup immediately when connected (or on next connection) and
reports failure through the command response rather than a second notice.
Disabling removes this bridge device from PEP on a best-effort basis, keeps the
encrypted identity, and suppresses plaintext downgrade for chats that already
used OMEMO. Logging out attempts PEP removal and then deletes local OMEMO state.

Transient network timeouts never disable the account. A peer's invalid device
list, missing bundle or failed decryption only affects that peer/message.
When inbound OMEMO first makes a direct chat encrypted, or automatic recovery
succeeds for a chat that triggered it, the bridge sends one local Matrix notice
in that DM. The notice contains no account JID, device identifier, fingerprint
or trust state and is never sent over XMPP.

## Protocols

- **OMEMO 2** (`urn:xmpp:omemo:2`): Ed25519 identity, X3DH, Double Ratchet,
  SCE (`urn:xmpp:sce:1`) envelope with mandatory padding and authenticated
  sender/group recipient, AES-256-CBC + HMAC-SHA256 payload.
- **Legacy OMEMO 0.3** (`eu.siacs.conversations.axolotl`): libsignal-compatible
  Curve25519/XEdDSA sessions and AES-128-GCM payload. Only a plain text body is
  protected; reactions, edits, retractions and replies are not leaked outside
  encryption and fail visibly instead. Attachments are protected as an
  XEP-0454 `aesgcm://` URL in the encrypted body.
- **OMEMO media sharing** (XEP-0454): a direct-chat attachment is encrypted with
  a random AES-256-GCM key and IV before XEP-0363 upload. The `aesgcm://` URL
  carrying the 88-character hex IV+key fragment is sent only inside OMEMO:
  OMEMO 2 places the body and OOB element inside SCE, while legacy OMEMO places
  only the encrypted body. Inbound `aesgcm://` media is fetched and decrypted
  only after authenticated OMEMO decryption. XEP-0447/0448 stateless file
  sharing is not implemented.

The bridge publishes both versions. Per direct chat, `auto` (the default)
chooses OMEMO 2 when a peer lists any OMEMO 2 devices, otherwise legacy OMEMO
when it lists legacy devices, and plaintext only when the peer advertises
neither. Once an automatic chat has used OMEMO it becomes sticky `encrypted` and
never falls back to plaintext. `encrypted` requires OMEMO and fails rather than
sending cleartext; `plaintext` explicitly sends cleartext even if the peer
supports OMEMO and is never changed back by inbound encrypted traffic. Use
`!xmpp omemo chat` to inspect or change the policy. Live unencrypted content in
an encrypted chat is delivered with a leading 🔓 marker. Scheduled key rotation
and prekey replenishment happen during setup/refresh; a used one-time prekey is
removed from the published bundle after successful decryption.

## Trust and verification

Devices are pinned on first sight but outbound content only uses explicitly
trusted devices. Unknown peer devices are skipped when at least one trusted
peer device is usable; own trusted devices never satisfy the peer requirement.
If no trusted peer device is usable, the send is parked instead of being
discarded, and all unknown devices blocking that conversation are shown
together as a numbered list. Answers select all devices, specific numbers, or
reject all. The engine validates every selected fingerprint before changing any
of them, and unselected devices remain pending for the next send; approving at
least one device lets queued messages proceed while unselected devices stay
unused.

When a replayable Matrix message is parked for approval, the bridge removes the
original Matrix event (as the owner through double-puppeting, with the bridge
bot as fallback and a deterministic transaction ID), keeps its content in
`mautrix_xmpp_blocked_sends`, and asks for the decision without marking the
event as a failed send. After approval the preserved outbound job is requeued;
when the XMPP send succeeds, the saved content is posted again as a new Matrix
message at the newest position and the snapshot is deleted. Redaction is
retried on reconnect if the Matrix request failed. Rejecting the devices
discards the parked job and its snapshot; non-replayable control events such as
edits or reactions fall back to the normal failure notice and status. If no
answer arrives within 2 hours, the saved content and payload are deleted
automatically, the decision prompt is retired, and the portal receives a
localized notice that the message was not sent because no approval response
arrived in time. Deleting a chat or logging out removes snapshots, pending
message cache entries and decision requests for that conversation or account.

Incoming messages from a newly seen device may be decrypted (so the user sees
them) while the device remains untrusted. Identity changes and messages from
rejected devices are blocked. Enabling OMEMO or auto-recovering an account after
inbox OMEMO never auto-trusts a peer device. Other devices of the same XMPP
account are trusted automatically on first sight so multi-client delivery
works without asking the user to approve their own client; explicit rejection
is still honored, and an identity change is still a hard error.

```text
!xmpp omemo devices [account-jid]
!xmpp omemo trust  <peer-jid> <device-id> [omemo2|omemo0]
!xmpp omemo verify <peer-jid> <device-id> [omemo2|omemo0]
!xmpp omemo reject <peer-jid> <device-id> [omemo2|omemo0]
!xmpp omemo reset  <peer-jid> <device-id>
```

Fingerprints are SHA-256 of the identity public key and are shown in the bot
DM, never in a portal room. A device listed in both protocol versions with
independent identities requires an explicit protocol argument. `reset` forgets
a pin and session so a reinstalled device can be pinned again.

## Limits

- Direct chats only. Encrypted group chats are not supported; an encrypted MUC
  message makes that room fail closed for outbound plaintext.
- Attachments in OMEMO chats use XEP-0454 `aesgcm://` media sharing; XEP-0447/0448 stateless file sharing metadata is not parsed. An encrypted attachment is always uploaded over HTTPS and fails visibly if encryption or upload is unavailable.
- OMEMO 2 supports text, formatting, replies, edits, retractions, reactions and encrypted attachments inside SCE content.
- MAM/carbon duplicates are suppressed before ratchet use where identifiers are
  available and always treated as silent duplicates by the ratchet. Archived
  MAM and carbon copies encrypted only for other devices (no key for this
  bridge device) are skipped rather than shown as placeholders; live direct
  stanzas in that state still fail closed with a placeholder. History
  restore/desync recovery uses `omemo reset` for the affected device.
- Deferred triggering messages are processed in arrival order and are bounded
  by the same retention and size limits as other inbound work. They never
  rewrite a placeholder already delivered; failed or expired recovery falls
  back to the placeholder.
- One active bridge process per account remains required. OMEMO state uses
  optimistic revisions so a second writer cannot silently fork a ratchet.
- Skipped keys, device lists, prekeys, and XML/base64/protobuf message sizes
  are bounded by the limits in `src/features/omemo`.

## Storage

State lives in `mautrix_xmpp_omemo_accounts`, `mautrix_xmpp_omemo_prepared`,
`mautrix_xmpp_omemo_chats`, `mautrix_xmpp_deferred_inbound` and
`mautrix_xmpp_blocked_sends`. Blocked outbox jobs retain their payload only
while an approval decision is pending; they are cleared on approval delivery,
rejection or automatic expiry after 2 hours. Identity keys,
legacy keys, ratchet sessions and skipped keys are sealed as one account blob
under a key derived from `encryption_key_file`; AAD binds the ciphertext to the
account JID. Prepared
ciphertext lets retries send identical bytes. Backups need the database and
matching key file; a mismatched key disables OMEMO instead of generating a new
identity.
