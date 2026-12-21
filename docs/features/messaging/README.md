# Messaging

Messages, replies, edits, retractions, reactions, receipts, markers, typing and attachments normalize into `src/features/messaging`.

**Identity and dedup:** one message can arrive live, as a carbon and from MAM with overlapping stable identifiers. All identifiers are checked against the two-phase dedup store; identical content without protocol IDs is never deduplicated. `PrimaryIDKey` priority is archive ID, XEP-0359 stanza ID, origin ID, explicit remote ID; raw stanza IDs are stored in message metadata/refs because XEP replies/edits/retractions address raw IDs.

**Mappings:** body + OOB maps to text/media; XEP-0308/0428 edits, XEP-0424 retractions, XEP-0444 full-set reactions, XEP-0184 receipts, XEP-0333 read markers, XEP-0085 typing, XEP-0461 replies. Incoming unencrypted live content in an encrypted direct chat gets a 🔓 marker. Encrypted messages never expose fallback bodies; unsupported content becomes a visible placeholder. MAM/carbon copies encrypted only for other devices are skipped.

RFC 6121 omitted/unrecognized message types default to `normal` locally; groupchat is accepted only in joined rooms. See [protocols](../../protocols.md) for spec details.
