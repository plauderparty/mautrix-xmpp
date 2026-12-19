# Media

Attachments are validated before any transfer. URLs must use HTTP(S) and carry no embedded credentials; plain HTTP is allowed only when `allow_http_attachments` enables it. Sizes, dimensions and filenames are validated on both sides.

## Matrix to XMPP

Matrix `m.image`, `m.video`, `m.audio` and `m.file` events are downloaded through the bridge's Matrix client. The bytes are uploaded with XEP-0363 HTTP File Upload and the resulting public URL is sent as the message body and in an XEP-0066 OOB element. The body carries the URL because clients such as Gajim ignore messages without body text and only render OOB media when the body matches the URL. The filename travels in the OOB metadata. A caption is sent as a following text message so it does not replace the URL body.

In an OMEMO direct chat the attachment is encrypted before upload using XEP-0454 OMEMO media sharing: a random AES-256-GCM key and IV encrypt the bytes, the ciphertext (with authentication tag) is uploaded over HTTPS, and the `aesgcm://...#<hex IV><hex key>` URL is sent inside the OMEMO-protected message. OMEMO 2 carries the body and OOB element inside SCE; legacy OMEMO carries only the encrypted body so no key-bearing URL is emitted outside encryption. A queued plaintext attachment in an OMEMO chat, or an encrypted attachment in a plaintext chat, fails closed.

If the XMPP server has no upload component, the Matrix send fails visibly. It is never silently converted into a message without the attachment.

## XMPP to Matrix

Incoming OOB URLs and XEP-0454 encrypted attachments are fetched server-side and re-uploaded to Matrix. An `aesgcm://` URL in a message body (optionally followed by an XEP-0454 thumbnail data URI) or OOB element is accepted only after authenticated OMEMO decryption. The fragment is removed before the HTTPS request, the ciphertext is fetched with the normal SSRF-safe policy, and the GCM tag is verified before upload; keys never enter logs or requests.

The fetcher:

- validates the scheme, rejects URL credentials and rejects non-HTTP redirects,
- checks every resolved destination address and refuses private, loopback, link-local and carrier-grade NAT addresses unless the fetch policy explicitly permits them,
- resolves names again in the dialer to prevent DNS rebinding,
- limits the body by both `Content-Length` and a streaming read bound.

The body is then uploaded with `intent.UploadMedia`, and an encrypted Matrix room receives the encrypted file info the Matrix client returned.

## Limits

- One OOB attachment per XMPP message, which matches the XEP.
- XEP-0447 Stateless File Sharing and XEP-0448 Encryption for Stateless File Sharing are not parsed. Encrypted media uses the widely deployed XEP-0454 aesgcm format instead.
- XEP-0454 requires HTTPS for the encrypted upload; plaintext HTTP is allowed for unencrypted attachments only through the explicit configuration flag.
- An encrypted XMPP message never exposes its fallback body or attachment metadata.
- Server-side fetching means the bridge is a trusted endpoint and can see file contents. See [security](../../security.md).
