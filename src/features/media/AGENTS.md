# Media feature — instructions for contributors and AI agents

Scope: attachment metadata validation, safe server-side download and filename handling. XMPP upload IQ/HTTP work lives in `src/engine/upload.go`; Matrix conversion lives in `src/connector`.

Invariants:

- Never disable TLS verification. HTTP is allowed only through the explicit config flag.
- Server-side GET must reject URL credentials, non-HTTP redirects and private/loopback/link-local/CGNAT addresses unless the fetch policy explicitly permits them. Validation must happen again in the dialer to stop DNS rebinding.
- Never trust `Content-Length`. Read at most `MaxBytes+1` and fail before retaining the extra byte.
- Buffers are capped by policy. Do not read an entire file just to learn its size.
- Filenames are untrusted: strip paths and control characters before display or upload.
- Matrix to XMPP must fail visibly if upload is unavailable. Never send the file as an unannounced body-only message.
- An encrypted XMPP message must not expose its OOB attachment or fallback body.
- Tests use local HTTP servers only with `AllowPrivate` and `AllowHTTP` explicitly enabled; strict-policy tests must prove loopback is rejected before dial.
