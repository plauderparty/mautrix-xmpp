# Advanced features

The bridge distinguishes **native**, **fallback** and **unsupported** support. Capability flags are computed by the connector; per-server negotiation may narrow them.

| Feature | Status | Behavior |
| --- | --- | --- |
| replies, reactions, edits, retractions, receipts, markers | native | XEP-0428/0444/0308/0424/0184/0333; outgoing handlers and incoming conversion exist |
| MAM, carbons | native where negotiated | archive catch-up and sent-message mirroring |
| MUC | native | group rooms with occupant identities |
| HTTP upload | native where advertised | XEP-0363 upload, XEP-0066 OOB attachment |
| OMEMO | unsupported | encrypted messages show a placeholder; fallback text is never bridged |
| MIX | unsupported | use MUC |
| calls, polls, disappearing messages | unsupported | no cross-protocol translation |

Reaction sets use XEP-0444. The bridge sends the complete set for the Matrix user, not a single additive emoji, so another XMPP client will not lose existing reactions.

OMEMO, even when added later, terminates at the bridge: the bridge must decrypt content to translate it. That is link encryption to a trusted endpoint, not end-to-end encryption between Matrix and XMPP users. See [security](../../security.md).

Adding a native feature requires:

1. inbound conversion and an outgoing Matrix handler,
2. a room capability entry that is honest about server support,
3. tests for both directions and the fallback/placeholder path,
4. an update to this table and the feature's `AGENTS.md`.
