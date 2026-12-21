# Blocking model

Durable per-account block entries and XEP-0191 desired state. Entry has normalized JID, `Blocked` desired state and `Dirty` pending sync; clean unblocked entries are deleted, blocked/unblocked dirty tombstones persist. Validate before storing/putting. Store API is account-scoped and idempotent. Enforcement, retries and notifications belong to engine/connector.

`xep0191` is a pure XML codec: build/get/set block requests with deduplicated normalized JIDs; decode blocklist results and server pushes, including absent `from` and empty `<unblock/>` global clear. Bound items (`MaxBlocklistItems`), reject malformed/duplicate blocks, never do policy. Tests cover round-trip and malformed input.
