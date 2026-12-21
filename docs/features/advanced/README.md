# Advanced features and fallbacks

Support is **native** only when protocol negotiation and both directions exist; otherwise it is a documented fallback or unsupported. Per-room/server capability evidence expires and is invalidated on reconnect/room change.

| Feature | Support | Limits |
| --- | --- | --- |
| replies, reactions, edits, retractions, receipts, markers, typing | native | XEP-0461/0444/0308/0424/0184/0333/0085; encrypted legacy chats support text/attachments plus clear body-less reaction metadata and outer reply metadata (unauthenticated, visible to the server), fail edits visibly and skip Matrix deletions silently; definitely failed Matrix reactions are redacted locally |
| MAM (XEP-0313), carbons (XEP-0280) | native where negotiated | fallback is normal live delivery |
| MUC (XEP-0045), room avatars (XEP-0486/0054) | native where negotiated | room avatars experimental; direct XEP-0249 invites unsupported |
| user avatars (XEP-0054/0153, XEP-0084 PEP, XEP-0115/0163) | native | Matrix profile authoritative; XMPP→Matrix own profile requires double puppeting; anonymous MUC occupants have no personal avatar; PEP URL fallback is SSRF-filtered |
| formatting | native subset | bounded safe subset with complete plain fallback; unknown markup keeps text |
| XEP-0198 SM/resumption | partial | acknowledgements used; resumption transport currently has non-compliant pre-auth flow (see protocols map) |
| HTTP upload (XEP-0363), OOB (XEP-0066), OMEMO media (XEP-0454) | native where advertised | exactly one OOB attachment |
| OMEMO 2 / legacy 0.3 | native direct chats | group OMEMO, opt-out, heartbeats and PEP subscription updates not implemented |
| MIX, calls, polls, ephemeral messages, XEP-0447/0448 | unsupported | no cross-protocol semantics; becomes placeholder or failure |

Logic for capability flags is in the connector; codecs/parsers are in `src/xmpp/wire` and feature subpackages. Adding native support requires both conversions, honest room-scoped capabilities, tests and updates here plus [protocols](../../protocols.md).
