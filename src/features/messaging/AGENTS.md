# Messaging — normalized events, IDs and validation

## Purpose

Defines the protocol-neutral message event exchanged between XMPP parsing and
Matrix conversion. It validates event combinations, gives stable identifiers
their meaning and derives deduplication keys for direct, carbon and archived
copies of one message.

## Owns

- `model.go`: event kinds, content fields, validation, primary-ID selection and
  deduplication-key construction.
- Tests for identity precedence, malformed combinations and replay across live,
  carbon and MAM delivery.

## Does not own

- XML parsing or building; that is in `src/xmpp/wire`, which maps stanzas into
  this model without making delivery decisions.
- Portal routing, received-message dedup state or outbound queueing; those are
  in `engine` and `reliability`.
- Matrix event content, replies or edits rendering; `connector` owns those.

## Interactions

The wire layer decodes a direct, carbon or MAM stanza into one event with all
stable identifiers retained. The engine tests every identifier against the
dedup store before handing the event to the connector sink. Outbound events are
built here, encoded by the wire layer and queued with an origin ID by the
engine. Formatting, media and identity are pure dependencies used to validate
content and addresses.

## Invariants

- An event is deduplicated only by protocol identifiers, never by body content.
  Two identical messages are two events.
- Dedup keys include account, portal, event kind and sender where required. A
  bare stanza `id` alone is never a dedup key.
- `PrimaryIDKey` priority is archive ID, stanza ID, origin ID, explicit remote
  ID. Do not change it without a migration plan; Matrix reply targets depend on
  it.
- Unsupported content must be surfaced through `Unsupported`; never silently
  discard it in validation.
- Encrypted content carries no usable cleartext fallback. Legacy encryption
  must not be accepted where the feature set promises edits, reactions or
  attachments.
- Validation must stay independent of network I/O and Matrix types. Do not
  generate random IDs or mutate shared state during validation.
- Tests must cover the same event arriving directly, through a carbon and
  through MAM.
