# OMEMO state and crypto

Implements OMEMO 2 (`urn:xmpp:omemo:2` + SCE) and legacy 0.3 (`eu.siacs.conversations.axolotl`) protocol state, trust, ratchets, wire payloads, persistence records and deterministic tests. No PEP/network/session/Matrix/engine orchestration; those live in engine/connector/store. See `docs/protocols.md`.

Invariants:
- OMEMO terminates at the bridge; never describe as end-to-end across Matrix. Fail closed: no fallback body, legacy supports only plain text + XEP-0454 encrypted URL attachments; legacy edits encrypt the replacement body and carry only the unauthenticated XEP-0308 target outside. XEP-0308 correction targets, XEP-0444 reactions and XEP-0461 reply metadata that the legacy body-only payload cannot carry are sent unauthenticated outside the encrypted element; authenticated OMEMO 2 SCE metadata always takes precedence over outer metadata.
- Identity keys are Ed25519 (converted to Curve25519 for X25519/fingerprint), signed prekeys signed over raw public key, prekeys X25519. Validate every persisted key pair (public matches private), all live signed-prekey IDs are distinct, bind sessions to peer/device/identity, validate stored legacy sessions, and reject malformed limits.
- Standard XEP-0384 fingerprint = SHA-256 of Curve25519 identity public key, lowercase grouped hex. Never use a custom domain prefix.
- Ratchet advances atomically only with accepted inbound inbox or outbound prepared bytes; failed auth/validation commits nothing. Every DH turn persists the advanced root key. Clone-on-decrypt/staged legacy store rollback on error. Keep outbound headers/kex repeat semantics, empty acknowledgements, replay/duplicate handling and bounded skipped keys.
- Trust: first sight pins unknown peers but outbound requires explicit trust; own account devices auto-trust; rejected devices excluded/sessions dropped; identity changes hard error. Legacy bundle parsing verifies signature/signature-bound public keys before pinning.
- Storage records immutable/versioned; state is sealed by engine with separate key and account AAD. Tests: deterministic round trips/tamper/limits, multi-device/interop fixtures; changes need interop checks.
