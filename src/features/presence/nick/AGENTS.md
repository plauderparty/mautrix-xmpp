# XEP-0172 nickname codec

Pure XMPP nickname element decoder. Reads the first `<nick>` child from a presence/message in the PEP user-nick namespace, returns bounded normalized text via contacts/display helper; no I/O or trust decisions. Ignore malformed/missing elements and let engine apply contact hint policy. Tests cover valid/empty/duplicate/long/control input.
