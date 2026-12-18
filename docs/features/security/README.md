# Security

XMPP passwords are recoverable secrets because the bridge must log in as the user. They are encrypted before storage using the versioned authenticated-encryption format defined in `src/features/security`, bound to the account JID with associated data.

The same key file protects OMEMO 2 and legacy OMEMO 0.3 private keys, sessions and skipped keys. OMEMO uses a purpose-derived subkey and an account-bound AAD; its state is sealed as one account blob. A missing or unmatched key file disables OMEMO rather than creating a new identity.

The key is stored separately from the database in a dedicated file whose format and permissions are enforced by the security package. Backups must include the key; losing it requires all users to log in again and prevents decrypting saved OMEMO state. Do not store it in the bridge database.

The bridge is a plaintext endpoint for translation. See [the security model](../../security.md).
