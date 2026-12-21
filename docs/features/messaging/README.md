# Messaging

Messages, replies, edits, retractions, reactions, receipts, read markers, typing and attachments are normalized into `src/features/messaging`.

## Identity and deduplication

One XMPP message can arrive directly, as a carbon and from MAM. All copies carry overlapping stable identifiers and resolve to one event. Messages without protocol identifiers are not guessed to be duplicates: identical bodies are legitimate separate messages.

`PrimaryIDKey` selects the stable remote ID used by Matrix replies. Its priority is archive ID, stanza ID, origin ID, explicit remote ID. A raw stanza ID is stored separately in message metadata and in the reference table, because XEP replies, edits, reactions and retractions address the raw ID, not the bridge's hashed ID.

## Supported mappings

| XMPP | Matrix | Notes |
| --- | --- | --- |
| body + OOB | text + media | text is plain; no HTML injection |
| XEP-0428/0308 replace | edit | previous author and target are checked |
| XEP-0424 retract | redaction | target must be a bridged message |
| XEP-0444 reactions | reaction sync | a sender's full set replaces their previous set |
| XEP-0184 received | delivery/read state | only for direct messages requesting a receipt |
| XEP-0333 displayed | read receipt | sent only when the target message is known |
| XEP-0085 chat states | typing | `composing` starts; `paused`/`active`/`inactive`/`gone` stop; accepted with or without a body; ephemeral, never durable |
| XEP-0461 reply | Matrix reply | target resolved through the reference table |

RFC 6121 message-type handling normalizes an omitted or unrecognized `type` to `normal`, and `chat`, `normal`, `headline` and `error` messages with user content are decoded instead of silently dropped. `groupchat` remains valid only for joined rooms.

Incoming unencrypted live content in an OMEMO-required direct chat is delivered with a leading 🔓 marker. Unsupported content creates a visible placeholder. Supported OMEMO 2 (including SCE content) and legacy OMEMO 0.3 direct messages are decrypted by the engine before conversion; decryption failures and unsupported encrypted content create a placeholder. Archived MAM and carbon copies encrypted only for other devices are skipped instead of creating placeholders, while live direct copies remain visible placeholders. A recipient never sees the fallback body of encrypted XMPP content as if it were plaintext.

## Tests

`go test -race ./src/features/messaging ./src/xmpp/wire ./src/connector` covers validation, cross-path dedup keys, sender/chat scoping, body non-dedup, ID precedence, XEP parsing/building and conversion helpers.
