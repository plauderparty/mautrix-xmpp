# Formatting — safe protocol-neutral message markup

## Purpose

Represents a safe, protocol-neutral subset of formatted message content and
renders it as plain text, Matrix HTML and XMPP XHTML-IM without forwarding
untrusted markup.

## Owns

- `formatting.go`: the allowlisted document model, HTML parsing and bounded
  rendering.
- Security tests for URL schemes, nesting, limits and plain-text fallback.

## Does not own

- Deciding whether a remote contact or room is allowed formatted content;
  engine and connector apply capability and trust policy.
- Parsing whole XMPP stanzas or Matrix events; the XMPP codec is in
  `src/xmpp/wire` and Matrix conversion is in `src/connector`.
- Turning plain text into Markdown or guessing formatting from punctuation.

## Interactions

Messaging events carry the neutral document alongside a plain-text fallback.
The XMPP builder renders the XHTML-IM subset and parser reads inbound XHTML;
the connector renders Matrix-safe HTML. If conversion or capability checks
fail, callers send the plain-text fallback instead of raw markup.

## Invariants

- Parse untrusted HTML into the allowlisted AST. Never forward input markup.
- Unknown inline elements keep their text; scripts, styles, media, forms and
  embedded content are dropped.
- Only http, https and mailto links are allowed. Never resolve links or fetch
  remote resources.
- Every message has a complete plain-text fallback. Plain text is never
  interpreted as implicit Markdown.
- Bound source size, depth, node count, links and output size. A failed
  conversion degrades to plain text.
- Test dangerous URLs, malformed nesting, literal markup and round trips through
  the XMPP wire layer.
