# Advanced-feature contributor rules

Capabilities are honest per room/server: native only when both inbound conversion and outgoing handler exist and negotiation allows it; unknown is unsupported. Fallback must state what the user sees; never claim content is preserved when it becomes text/placeholder. OMEMO terminates at the bridge, not end-to-end across protocols.

Formatting uses the neutral AST/safe renderers, never raw HTML injection. Candidate/attachment URLs use safe fetchers; private-message portals are occupancy-scoped and fail closed if the occupant is gone. Invitations require explicit acceptance and encrypted passwords until accepted/declined. Resumable-stream IDs/queues are encrypted/never logged/deleted on logout/refusal; no presence/room replay on resumption and only persisted unacknowledged bytes retransmit. Keep `docs/features/advanced/README.md` and `docs/protocols.md` updated with tests.
