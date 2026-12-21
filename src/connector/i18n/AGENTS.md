# Connector i18n contract

Pure copy and rendering: no network, Matrix, engine or store dependencies. All Matrix-facing text (login, help, commands, notices, decisions, UI errors) is in `catalog_en.go` and `catalog_de.go`; keys in `messages.go`.

Invariants:
- Command names/arguments never translate. Render at delivery time so preference changes apply; never put localized text in IDs, dedup keys, wire payloads or stored decision payloads.
- Locale matching is case-insensitive BCP-47 with primary-language fallback; unsupported overrides fall back to English. Placeholder syntax, plural shapes and key sets must match across catalogs (`Validate`).
- Keep copy short, avoid leaking JIDs/device IDs/fingerprints/trust data where docs require privacy, and keep English text usable as fallback for decision answers. Add tests for both languages and every changed key.
