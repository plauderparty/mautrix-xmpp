# OMEMO — end-to-device encryption state and trust

## Purpose

Implements OMEMO 2 (`urn:xmpp:omemo:2`, including SCE content) and legacy
OMEMO 0.3 (`eu.siacs.conversations.axolotl`) protocol state, device trust,
ratchets, payload encryption/decryption and the constraints that make encrypted
chats fail closed. OMEMO terminates at the bridge and protects only the XMPP
leg.

## Owns

- `account.go`, `crypto.go`, `ratchet.go`, `persist.go`: identity and prekeys,
  sessions, trust, atomic state updates and sealed persistence records.
- `wire.go`, `legacy.go`: inner OMEMO payload formats and legacy conversion.
- Interop fixtures and deterministic tests for trust, ratchets, malformed input
  and multi-device delivery.

## Does not own

- PEP/pubsub IQs, reconnect scheduling, receive-loop ordering or setup retries;
  `src/engine/omemo*.go` owns those. Outer XML element handling and parsing are
  in `src/xmpp/wire/omemo.go` and `legacy_omemo.go`.
- Matrix commands, notices, portal state or secret key files; `connector` owns
  commands/notices and `security` owns at-rest encryption primitives. `store`
  owns the SQL tables.
- Delivery guarantees; the outbox and transport decide whether prepared bytes
  were accepted or must be retransmitted unchanged.

## Interactions

Inbound XML is bounded and parsed before crypto. A valid decrypt commits state
only in the same transaction that accepts the inbox event. Outbound preparation
advances ratchets and stores exact ciphertext atomically with the outbox job;
retries and XEP-0198 resumption reuse those bytes. The connector exposes trust
and enable/disable actions while the engine serializes setup and network I/O.
Media attachments are encrypted before upload and must never fall back to OOB
or plaintext.

## Invariants

- OMEMO terminates at the bridge. It protects the XMPP leg to this endpoint,
  never end-to-end between an XMPP user and a Matrix user. Do not describe it
  as cross-protocol end-to-end encryption.
- Default-enabled per account, with no feature flag. Definitive server or
  setup failures auto-disable the account and generate one notice per failure
  generation. Reconnects and restarts never retry or re-notify a disabled
  account. Only the user's `omemo enable` command clears an explicit disable or
  integrity failure; an inbound OMEMO direct message may trigger at most one
  asynchronous recovery attempt per failure generation for an account
  auto-disabled by unsupported PEP or setup failure. Never auto-recover
  user-disabled or integrity-failed accounts.
- Transient connectivity failures never disable OMEMO. A peer's malformed
  device list, missing bundle or failed decryption must never disable the
  account.
- Never bridge an encrypted message's cleartext fallback body or unauthenticated
  outer extensions. Legacy OMEMO carries only a body; edits, reactions, replies
  and attachments are rejected or stripped rather than leaked.
- New devices are pinned on first sight but block outbound content until
  trusted/verified. Other devices belonging to the same account are trusted on
  first sight and never produce a contact trust prompt; an explicit rejection
  stays rejected. Identity-key changes are hard errors and never overwrite the
  pinned identity. Rejected devices are excluded and their sessions dropped.
- Ratchet state, consumed prekeys, skipped keys and prepared ciphertext are
  updated atomically with inbound inbox insertion or outbound job preparation.
  Failed authentication commits no ratchet state. Retries send the exact stored
  ciphertext and never re-encrypt.
- Never hold `omemoMu` across network I/O. `omemoSetupMu` serializes setup and
  unpublish operations. Inbound runs on the receive loop, so it must not issue
  IQ requests synchronously.
- Private keys and session state are sealed with authenticated encryption using
  a key derived from the separate key file and bound to the account via AAD.
  Missing/wrong key material disables OMEMO; it never regenerates an identity.
- Capability and protocol limits (device counts, prekeys, skipped keys, message
  sizes, base64/XML/SCE bounds) are enforced before crypto work.
- Every protocol, parser, trust transition, notice lifecycle and multiple-device
  scenario needs deterministic tests. Interop changes require checking against
  independent OMEMO implementations (python-twomemo and python-oldmemo).
