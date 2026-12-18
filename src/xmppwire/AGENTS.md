# XMPP wire — instructions for contributors and AI agents

Scope: namespace-aware XML elements, XEP message parsing/building, MAM and carbon unwrapping. No sockets or storage.

Invariants:

- Parse with `encoding/xml` tokens and expanded namespaces; never use string matching on raw XML.
- Bound depth and size (`MaxDepth`, `MaxElementSize`). Unknown XML is retained as an element for safe inspection, never re-emitted from untrusted input.
- Treat both empty and `jabber:client` namespaces as stanza content namespace.
- A carbon or MAM copy must retain the inner sender and IDs. Do not take sender identity from the outer envelope.
- A MUC real JID is decoded only when `AllowRealJID` is true. Hidden JIDs must not enter the event.
- An encrypted payload always suppresses the fallback body. Supported OMEMO/SCE content is parsed strictly for the engine; unsupported encryption produces an explicit unsupported marker.
- Body text is never used as a dedup key or as an identity.
- Every new XEP parser needs a direct, carbon and archive-copy test where applicable.
