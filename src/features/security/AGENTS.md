# Security — encryption at rest for recoverable secrets

## Purpose

Provides authenticated encryption for secrets the bridge must recover, such as
XMPP passwords and OMEMO private state, using a key supplied separately from
the database. It defines a small, versioned cryptographic format.

## Owns

- `secretbox.go`: key derivation/sealing/opening with purpose and account
  binding, nonce generation and format validation.
- Tests for tampering, wrong binding, malformed input and key handling.

## Does not own

- Reading, rotating or backing up the key file; the connector and startup path
  supply key material, and a missing key disables affected credentials rather
  than generating a replacement.
- Deciding what state is sensitive or when OMEMO should disable; OMEMO and the
  connector own those lifecycle decisions.
- Database storage or logging policy for encrypted blobs.

## Interactions

The connector encrypts passwords on save and decrypts them only while loading a
login. OMEMO derives a purpose-specific key from the same master material and
binds ciphertext to the account. Unknown ciphertext versions or failed
authentication are reported as unavailable; callers must fail closed rather
than try another key or plaintext fallback.

## Invariants

- Use authenticated encryption with a fresh random nonce for every Seal call;
  the cipher and nonce size are defined by the security package. Never reuse a
  nonce.
- Bind ciphertext to a login/account JID and its purpose through AAD so rows
  cannot be swapped between accounts or uses.
- Do not log plaintext, keys, nonces or decryption errors that contain
  ciphertext.
- Key material is supplied separately from the database and must not be stored
  in the `bridgev2` database.
- Change the ciphertext format only with a new version prefix and a migration
  path.
- Tests must cover tampering, wrong AAD, malformed input and key-file
  permissions.
