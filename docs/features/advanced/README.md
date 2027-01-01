# Advanced features and fallbacks

Support is **native** only when protocol negotiation and both directions exist; otherwise it is a documented fallback or unsupported. Per-room/server capability evidence expires and is invalidated on reconnect/room change.

| Feature | Support | Limits |
| --- | --- | --- |
| replies, reactions, edits, retractions, receipts, markers, typing | native | XEP-0461/0444/0308/0424/0184/0333/0085; encrypted legacy chats support text/attachments, encrypted edit bodies with outer correction targets, outer reply metadata, and clear body-less reaction metadata (outer metadata is unauthenticated and visible to the server); Matrix deletions are skipped silently; definitely failed Matrix reactions are redacted locally |
| MAM (XEP-0313), carbons (XEP-0280) | native where negotiated | fallback is normal live delivery |
| MUC (XEP-0045), occupant IDs (XEP-0421), room avatars (XEP-0486/0054) | native where negotiated | stable occupant IDs preserve ghosts across nick changes; room avatars experimental; complete room configuration is not mapped |
| user avatars (XEP-0054/0153, XEP-0084 PEP, XEP-0115/0163) | native | Matrix profile authoritative; XMPP→Matrix own profile requires double puppeting; anonymous MUC occupants have no personal avatar; PEP URL fallback is SSRF-filtered |
| formatting (XEP-0071, XEP-0393) | native subset | strict XHTML-IM subset and XEP-0393 styling with complete plain fallback; outbound styling is emitted only after round-trip verification, otherwise `<unstyled/>` keeps literal text |
| XEP-0198 SM/resumption | supported | acknowledgements, post-SASL resumption, bounded replay and counter wrap (see protocols map) |
| HTTP upload (XEP-0363), OOB (XEP-0066), OMEMO media (XEP-0454) | native where advertised | exactly one OOB attachment |
| OMEMO 2 / legacy 0.3 | native direct chats | trust decisions, encrypted media and transactional ratchet state |

Logic for capability flags is in the connector; codecs/parsers are in `src/xmpp/wire` and feature subpackages. Adding native support requires both conversions, honest room-scoped capabilities, tests and updates here plus [protocols](../../protocols.md).
