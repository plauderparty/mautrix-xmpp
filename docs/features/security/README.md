# Security

XMPP passwords are recoverable secrets because the bridge must log in as the user. They are encrypted with AES-256-GCM before storage, bound to the account JID with associated data and versioned as `v1:<base64>`.

The key is a base64 32-byte value in a separate `0600` file. Backups must include the key; losing it requires all users to log in again. Do not store it in the bridge database.

The bridge is a plaintext endpoint for translation. See [the security model](../../security.md).
