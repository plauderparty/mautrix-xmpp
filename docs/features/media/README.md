# Media

Attachments are validated before any transfer. URLs must use HTTP(S) and carry no embedded credentials; plain HTTP is allowed only when `allow_http_attachments` enables it. Sizes, dimensions and filenames are validated on both sides.

## Matrix to XMPP

Matrix `m.image`, `m.video`, `m.audio` and `m.file` events are downloaded through the bridge's Matrix client. The bytes are uploaded with XEP-0363 HTTP File Upload and the resulting public URL is sent in an XEP-0066 OOB element. The upload component is discovered with service discovery unless `upload_service` pins it. Captions are sent as the message body; the filename travels in the OOB metadata.

If the XMPP server has no upload component, the Matrix send fails visibly. It is never silently converted into a message without the attachment.

## XMPP to Matrix

Incoming OOB URLs are fetched server-side and re-uploaded to Matrix. The fetcher:

- validates the scheme, rejects URL credentials and rejects non-HTTP redirects,
- checks every resolved destination address and refuses private, loopback, link-local and carrier-grade NAT addresses unless the fetch policy explicitly permits them,
- resolves names again in the dialer to prevent DNS rebinding,
- limits the body by both `Content-Length` and a streaming read bound.

The body is then uploaded with `intent.UploadMedia`, and an encrypted Matrix room receives the encrypted file info the Matrix client returned.

## Limits

- One OOB attachment per XMPP message, which matches the XEP.
- XEP-0447 Stateless File Sharing and encrypted OMEMO attachments are not parsed. An encrypted XMPP message never exposes its fallback body or attachment metadata.
- Server-side fetching means the bridge is a trusted endpoint and can see file contents. See [security](../../security.md).
