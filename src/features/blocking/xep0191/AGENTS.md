# XEP-0191 codec — block list XML

Pure XML encoding and decoding for XEP-0191 block/unblock IQs, block-list
results and server-originated pushes.

## Owns

- IQ builders for listing, blocking and unblocking JIDs.
- Validation that a push is a single well-formed block or unblock action with
  at least one bounded, valid item, and decoding of block-list results.
- `xep0191_test.go` for builders, pushes, duplicates and malformed input.

## Does not own

- Block policy, matching, persistence or synchronization retries; those live in
  the parent `blocking` package and `src/engine/blocking.go`. Matrix state and
  notices belong to `src/connector`.
- Sending IQs or correlating responses; the engine owns request I/O.

## Interactions

The engine calls these builders and decoders for optional server-side
synchronization. Local filtering must still work when XEP-0191 is absent. The
codec uses only `xmpp/wire` element types and the shared address type, so an XML
limit or namespace change remains centralized in the wire layer.

## Invariants

- A malformed push with the blocking namespace is reported as handled with an
  error so the engine can answer with a protocol error; unrelated IQs must not
  be claimed.
- Reject nil/wrong-type input, invalid JIDs, multiple actions and block lists
  above `MaxBlocklistItems`. Deduplicate JIDs by their normalized value and
  skip zero JIDs when building requests.
- Never perform I/O, retain decoded state, or reinterpret a server entry as an
  unblock. Entry semantics belong to the parent feature.
