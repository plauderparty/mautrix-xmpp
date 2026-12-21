# Messaging

Messages, replies, edits, retractions, reactions, receipts, markers, typing and attachments normalize into `src/features/messaging`.

**Identity and dedup:** one message can arrive live, as a carbon and from MAM with overlapping stable identifiers. All identifiers are checked against the two-phase dedup store; identical content without protocol IDs is never deduplicated. `PrimaryIDKey` priority is archive ID, XEP-0359 stanza ID, origin ID, explicit remote ID. Message metadata and reference rows keep raw stanza IDs, origin IDs and trusted stanza IDs so replies, edits, retractions and receipts can resolve the identifier each XEP cites.

**Mappings:** body + OOB maps to text/media; XEP-0308/0428 edits, XEP-0424 retractions, XEP-0444 full-set reactions, XEP-0184 receipts, XEP-0333 read markers, XEP-0085 typing, XEP-0461 replies. Replies cite the target author (`to`) and use `origin-id` or raw stanza ID in direct chats and the room-assigned `stanza-id` in MUCs. XEP-0428 fallback quote regions are removed only after the target message resolves (with a conservative `> ` fallback for clients that omit the marker); unresolved targets keep the quote as ordinary text. Outbound replies never emit an empty whole-body fallback. Incoming unencrypted live content in an encrypted direct chat gets a 🔓 marker. Encrypted messages never expose fallback bodies; unsupported content becomes a visible placeholder. MAM/carbon copies encrypted only for other devices are skipped.

RFC 6121 omitted/unrecognized message types default to `normal` locally; groupchat is accepted only in joined rooms. See [protocols](../../protocols.md) for spec details.
