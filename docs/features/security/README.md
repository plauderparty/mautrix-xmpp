# Security

XMPP passwords are recoverable secrets because the bridge must log in as the user. They are encrypted with AES-256-GCM before storage, bound to the account JID with associated data and versioned as `v1:<base64>`.

The same key file protects OMEMO 2 and legacy OMEMO 0.3 private keys, sessions and skipped keys. OMEMO uses an HKDF-derived purpose subkey and an account-bound AAD; its state is sealed as one account blob. A missing or unmatched key file disables OMEMO rather than creating a new identity.

The key is a base64 32-byte value in a separate `0600` file. Backups must include the key; losing it requires all users to log in again and prevents decrypting saved OMEMO state. Do not store it in the bridge database.

The bridge is a plaintext endpoint for translation. See [the security model](../../security.md).
