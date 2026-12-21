# XMPP wire codecs

Bounded namespace-aware XML parser/builder plus shared stanza codecs. No I/O, policy, storage, Matrix or engine imports; feature models may be imported read-only. Shared codecs remain here only when called by message decoding and moving them would create a cycle; standalone XEP codecs live with their feature.

Invariants:
- Parse with token streams and expanded namespaces, never string matching raw XML. Enforce depth/node/attribute/byte limits; reject comments/PIs/directives (RFC 6120 §11.1). Prefer `jabber:client` content over no-namespace shadow elements. Keep parsed `Parts` synchronized when mutating with `Add`.
- Preserve sender/IDs through carbon/MAM wrappers; validate wrapper sender/query/archive per XEP-0280/0313; keep inner sender authoritative. Never accept fallback bodies from encrypted content. XEP-0359 IDs are trusted only from owning archive, bounded, single per archive, no children/text.
- Decode MUC presence/subjects/invites per XEP-0045: status 110 self, buffer-free parser; groupchat subject ignored when body/thread present; join history limits use maxstanzas without maxchars=0 accidentally. Real JID only when allowed.
- OMEMO: strict bounded OMEMO 2/legacy decoding, select `<keys jid=own><key rid=own>` without cross-account collision; reject malformed/unknown children; verify legacy bundle signatures; SCE validates rpad/from/to/time/content restrictions per XEP-0420/0384. Build symmetric stanzas from validated models; never emit untrusted parsed trees. Unknown extensions become explicit unsupported markers.
- Every codec has round-trip, malformed/tamper and direct/carbon/MAM conformance tests.
- Replies: parse XEP-0461 `reply` id and optional author `to`; parse bounded XEP-0428 fallback body ranges in code points without mutating the stored body, with a conservative leading `> ` fallback only when a reply exists and real content remains. Build `reply` with the supplied author (or direct peer fallback) and never emit an empty `<fallback/>` that marks the whole body as fallback.
