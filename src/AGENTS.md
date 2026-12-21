# Source map and dependency rules

```text
src/
  cmd/mautrix-xmpp/   process entry point and composition
  connector/          Matrix/bridgev2 adapter (no protocol/storage logic)
    i18n/             pure catalogs, locale matching, rendering
  engine/             per-account lifecycle, queues, ordering, archives, OMEMO orchestration
  store/              SQL implementations of consumer-owned contracts
  xmpp/conn|client|wire  transport contract, Mellium session, bounded XML/stanza codecs
  features/           protocol-neutral models/policy; nested packages are pure XML codecs
  internal/archtest/  executable boundary rules
```

Direction: `cmd → connector → engine → features, xmpp/{conn,client,wire}`. `store` implements consumer contracts and may import feature models, never engine/connector/XMPP. Engine has no Matrix dependency; transport has no engine/connector/store/feature-policy dependency beyond shared identity types. Only connector/cmd import bridgev2. Feature roots depend on lower features/stdlib; nested codecs may import `xmpp/wire` one-way. No generic `utils`/`common` package for cycles.

Runtime state/locks/retries/callbacks/order stay in `engine`; Matrix semantics in `connector`; XML/size/namespace security in `xmpp/wire`; migrations in `store` (forward-only). Keep codec placement documented when a shared codec must stay in `xmpp/wire`. Every package directory has an `AGENTS.md` and architecture tests enforce boundaries and ownership docs. Update the owning guide with code changes.
