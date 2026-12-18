# Security feature — instructions for contributors and AI agents

Scope: encryption at rest for secrets the bridge must recover, such as XMPP passwords.

Invariants:

- AES-256-GCM with a fresh random 96-bit nonce for every Seal call. Never reuse a nonce.
- Bind ciphertext to a login/account JID through AAD so rows cannot be swapped between accounts.
- Do not log plaintext, keys or decryption errors that contain ciphertext.
- Key material is supplied separately from the database and must not be stored in the `bridgev2` database.
- Change the ciphertext format only with a new version prefix and a migration path.
- Tests must cover tampering, wrong AAD, malformed input and key-file permissions.
