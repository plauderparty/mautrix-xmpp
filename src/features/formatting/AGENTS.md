# Formatting feature — invariants for contributors and AI agents

Scope: protocol-neutral formatted message representation and safe rendering to Matrix HTML and XMPP XHTML-IM.

- Parse untrusted HTML into the allowlisted AST. Never forward input markup.
- Unknown inline elements keep their text; scripts, styles, media, forms and embedded content are dropped.
- Only http, https and mailto links are allowed. Never resolve links or fetch remote resources.
- Every message has a complete plain-text fallback. Plain text is never interpreted as implicit Markdown.
- Bound source size, depth, node count, links and output size. A failed conversion degrades to plain text.
- Test dangerous URLs, malformed nesting, literal markup and round trips through the XMPP wire layer.
