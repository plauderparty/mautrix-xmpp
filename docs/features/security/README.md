# Security secrets

Passwords, invitation passwords, XEP-0198 resumption state and OMEMO private/ratchet state are recoverable secrets encrypted with versioned AES-256-GCM via `src/features/security`. Ciphertext is bound to its account/purpose via AAD where callers supply it (`InviteAAD`, OMEMO account AAD); OMEMO uses a purpose-derived subkey from the master key file.

The master key is a base64 32-byte value stored in a separate regular file with group/other permissions removed. Missing/mismatched keys disable OMEMO and prevent restoring saved logins; they never silently regenerate identity. Back up database and key separately. The bridge is a translation endpoint and trust boundary; see [the security model](../../security.md).
