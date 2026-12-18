# Advanced features — instructions for contributors and AI agents

Scope: explicit capability reporting and fallback behavior for optional XEPs and features that do not map cleanly between protocols. Matrix-facing capability flags live in `src/connector/client.go`; unsupported payloads are recognized in `src/xmppwire` and converted to placeholders in `src/connector/sink.go`.

Invariants:

- Never report a feature as native unless this bridge has an implementation and the current room/server negotiated it.
- A fallback must state what the user will see. Do not claim an edit, deletion or poll is preserved when it becomes a normal message or a placeholder.
- OMEMO does not provide end-to-end encryption through the bridge. Do not describe it as such.
- Adding a native feature requires a per-room capability test, a matrix conversion test and an update to this directory's README.
- Unknown features are unsupported, never native.
