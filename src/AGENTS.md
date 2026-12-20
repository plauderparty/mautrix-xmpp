# Source map and dependency rules

The code is split by responsibility, not by external project. Read the
`AGENTS.md` inside a directory before changing it; operator documentation lives
under `docs/` and must not duplicate the local invariants.

```text
src/
  cmd/mautrix-xmpp/   process entry point and composition
  connector/          Matrix/bridgev2 adapter; no protocol or storage logic
    i18n/             pure catalogs, locale matching and template rendering
  engine/             per-account orchestration, ordering and lifecycle
  store/              SQL implementations of consumer-owned contracts
  xmpp/
    conn/             transport contract, errors and resumable session data
    client/           RFC 6120/6121 session, TLS/SASL and XEP-0198 transport
    wire/             XML core and shared stanza codecs
  features/           feature models and policy; media's strict fetch is isolated
    <feature>/        optional xep*/roster subpackages hold pure codecs
  internal/archtest/  executable package-boundary rules
```

## Direction

`cmd` → `connector` → `engine` → features and `xmpp/{conn,client,wire}`.
`store` implements contracts declared by consumers and may import feature models,
but never `engine`, `connector` or XMPP packages. The engine has no Matrix
dependency; the transport has no engine, connector, store or feature policy
dependency beyond the shared address type. Only `connector` and `cmd` may import
bridgev2.

Features depend only on lower-level features and standard libraries unless a
nested protocol package imports `xmpp/wire` to translate XML. A new independent
XEP codec belongs under its owning feature, not in `xmpp/wire`. Keep a codec in
`xmpp/wire` when message parsing calls it directly and moving it would create an
import cycle; document that reason in the owning feature guide. Never create a
generic `utils` or `common` package to break a cycle.

Runtime state, locks, retries, callbacks and transaction ordering stay in
`engine`. Matrix room/user/ghost semantics stay in `connector`. XML security
limits and namespace handling stay in `xmpp/wire`. Database migrations stay in
`store` and must remain backwards compatible.

## Local guides

- Core: `connector/AGENTS.md`, `engine/AGENTS.md`, `store/AGENTS.md`,
  `xmpp/conn/AGENTS.md`, `xmpp/client/AGENTS.md`, `xmpp/wire/AGENTS.md`.
- Features: one `AGENTS.md` per directory under `features/`.
- The architecture tests fail if a feature lacks a guide or a package imports
  across a forbidden layer. Move tests with code they exercise, and update the
  owning guide in the same change.
