# Media

**Matrix → XMPP:** Matrix image/video/audio/file bytes are downloaded, validated and uploaded via XEP-0363, then sent as a body URL plus an XEP-0066 OOB element carrying the filename (body must match URL for clients like Gajim). Captions are sent as a following text message. In an OMEMO direct chat the attachment is encrypted with a fresh AES-256-GCM key/IV and sent as an XEP-0454 `aesgcm://...#<hex IV+key>` URL inside encryption; legacy OMEMO carries only the encrypted body, OMEMO 2 wraps body/OOB in SCE. Missing upload service fails visibly. XEP-0447/0448 stateless file sharing is detected but not implemented.

**XMPP → Matrix:** OOB URLs and XEP-0454 attachments are fetched server-side, size/type checked, decrypted when encrypted, uploaded to Matrix and attached; encrypted URLs are accepted only after authenticated OMEMO decryption. The fragment is stripped before any HTTP request; keys never enter logs/requests.

The fetcher rejects URL credentials, non-HTTP(S) (HTTP only when configured), private/loopback/link-local/CGNAT/NAT64/special addresses, DNS rebinding and non-HTTP redirects, enforces both Content-Length and streaming byte limits, and disables proxies. One attachment per message. See [security](../../security.md); server fetching means the bridge is a trusted endpoint.
