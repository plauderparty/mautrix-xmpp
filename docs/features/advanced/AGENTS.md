# Advanced features — instructions for contributors and AI agents

Scope: explicit capability reporting and fallback behavior for optional XEPs and features that do not map cleanly between protocols. Matrix-facing capability flags live in `src/connector/client.go`; unsupported payloads are recognized in `src/xmpp/wire` and converted to placeholders in `src/connector/sink.go`.

Invariants:

- Never report a feature as native unless this bridge has an implementation and the current room/server negotiated it.
- A fallback must state what the user will see. Do not claim an edit, deletion or poll is preserved when it becomes a normal message or a placeholder.
- OMEMO does not provide end-to-end encryption through the bridge. Do not describe it as such.
- Adding a native feature requires a per-room capability test, a matrix conversion test and an update to this directory's README.
- Unknown features are unsupported, never native.

- Formatting uses the protocol-neutral AST in `src/features/formatting`; never pass input HTML or XML through. Receiving clients re-sanitize generated markup.
- Capability evidence is scoped per entity and expires. Unknown is never supported, and an advertisement never grants permission or changes privacy policy.
- Private-message portals are scoped to a room occupancy and must not use a disclosed real JID. Sending follows the live roster and fails when the occupant is gone.
- Invitation passwords are encrypted before entering the inbound spool and cleared after acceptance or decline. An invitation never joins a room before explicit acceptance.
- A resumable stream identifier and unacknowledged outbound stanza queue are credentials/content: encrypt at rest, never log them, and delete them on logout or server refusal. Resumption must not replay presence or room joins, and may retransmit only unacknowledged stanzas using their exact persisted bytes and original sequence numbers after reconciling the server handled count.
