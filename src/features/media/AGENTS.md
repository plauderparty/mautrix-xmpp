# Media — attachment metadata, downloads and encryption

## Purpose

Validates attachment metadata, encrypts and decrypts XEP-0454-style AES-GCM
attachments, performs bounded server-side downloads and sanitizes filenames.
This package never trusts remote URLs, headers or names.

## Owns

- `media.go`: attachment and encryption metadata validation.
- `aesgcm.go`: attachment encryption formats and authentication.
- `fetch.go`: policy-enforced HTTP fetching with redirect and address checks.
- Tests for encryption, strict network policy, size limits and filename safety.

## Does not own

- XEP-0363 upload slot IQs or choosing a server upload service; those live in
  `src/engine/upload.go` and `src/xmpp/wire`.
- Matrix media upload/download or event content; `src/connector` owns that.
- Broader outbound message policy such as blocking, encryption fallback or
  portal scope; the engine applies those before media work.

## Interactions

Inbound attachments are validated here before the engine downloads or decrypts
them and before the connector stores them in Matrix. Outbound files are
encrypted here when required, uploaded by the engine and referenced from the
XMPP message built by the wire layer. Any failure must remain visible; it must
never silently degrade into a body-only link or plaintext encrypted media.

## Invariants

- Never disable TLS verification. HTTP is allowed only through the explicit
  config flag.
- Server-side GET must reject URL credentials, non-HTTP redirects and
  private/loopback/link-local/CGNAT addresses unless the fetch policy explicitly
  permits them. Validation must happen again in the dialer to stop DNS
  rebinding.
- Never trust `Content-Length`. Read at most `MaxBytes+1` and fail before
  retaining the extra byte.
- Buffers are capped by policy. Do not read an entire file just to learn its
  size.
- Filenames are untrusted: strip paths and control characters before display or
  upload.
- Matrix to XMPP must fail visibly if upload is unavailable. Never send the file
  as an unannounced body-only message.
- An encrypted XMPP message must not expose its OOB attachment or fallback body.
- Tests use local HTTP servers only with `AllowPrivate` and `AllowHTTP`
  explicitly enabled; strict-policy tests must prove loopback is rejected before
  dial.
