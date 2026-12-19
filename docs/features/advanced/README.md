# Advanced features

The bridge distinguishes **native**, **fallback** and **unsupported** support. Capability flags are computed by the connector; per-server negotiation may narrow them.

| Feature | Status | Behavior |
| --- | --- | --- |
| replies, reactions, edits, retractions, receipts, markers | native | XEP-0428/0444/0308/0424/0184/0333; outgoing handlers and incoming conversion exist |
| MAM, carbons | native where negotiated | archive catch-up and sent-message mirroring |
| MUC | native | group rooms, invitations, explicit creation, occupant-scoped private messages and room avatars where negotiated |
| formatting | native subset | bold, italic, underline, strikethrough, inline code, code blocks, quotes and safe links, with a complete plain fallback |
| XEP-0198 resumption | supported where offered | acknowledgements always; resumption resumes the same resource and skips presence/room replay |
| capability discovery | per entity | disco#info evidence is cached with an expiry and invalidated on room changes or reconnect |
| HTTP upload | native where advertised | XEP-0363 upload, XEP-0066 OOB attachment |
| OMEMO 2 / legacy 0.3 | native for direct chats | default-enabled, fail-closed, trusted-device model; see [OMEMO](../omemo/README.md) |
| MIX | unsupported | experimental server-dependent model; use MUC |
| calls, polls, disappearing messages | unsupported | no interoperable cross-protocol semantics |
Reaction sets use XEP-0444. The bridge sends the complete set for the Matrix user, not a single additive emoji, so another XMPP client will not lose existing reactions.

OMEMO terminates at the bridge: the bridge decrypts content to translate it. That is link encryption to a trusted endpoint, not end-to-end encryption between Matrix and XMPP users. See [security](../../security.md) and [OMEMO](../omemo/README.md).

Adding a native feature requires:

1. inbound conversion and an outgoing Matrix handler,
2. a room capability entry that is honest about server support,
3. tests for both directions and the fallback/placeholder path,
4. an update to this table and the feature's `AGENTS.md`.

## Formatting limits

Formatting is translated through a small allowlist rather than by forwarding HTML. Unknown elements keep their readable text; scripts, styles, media, tables and remote resources are dropped. A rich XMPP representation is accompanied by the complete plain body. Literal Markdown-like text in a plain body is never reinterpreted as formatting. Generated markup is treated as untrusted again on the receiving side and must pass the same limits.

## Resumption limits

XEP-0198 resumption is used only when the server advertises it and a stored, unexpired stream identifier exists for the same account. The identifier, handled count and unacknowledged outbound stanza queue are encrypted at rest and removed on logout or server refusal. On resumption the bridge retransmits exactly the stanzas the server did not acknowledge, with their original sequence numbers and bytes, before new sends. The server's handled count prevents replay of stanzas it already accepted; an individual Matrix send whose acknowledgement was still outstanding when the connection dropped remains marked uncertain while protocol-level retransmission proceeds. Control state and Matrix delivery use their existing deduplication rules.

Resumption preserves the server-side resource and presence. Although the stream is restored, an application-level send is not exactly-once: an acknowledged stanza may still be lost after the server's stream acknowledgement.
