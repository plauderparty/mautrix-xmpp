# OMEMO feature — instructions for contributors and AI agents

Scope: OMEMO 2 (`urn:xmpp:omemo:2`) and legacy OMEMO 0.3
(`eu.siacs.conversations.axolotl`) protocol state, trust, transactions, PEP
lifecycle and engine integration.

Invariants:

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
  trusted/verified. Identity-key changes are hard errors and never overwrite the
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
