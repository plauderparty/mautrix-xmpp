# Connector localization catalog

Scope: deterministic locale selection and Matrix-facing bridge copy.

Owns: language-tag parsing, English and German catalogs, placeholder rendering,
plural selection, per-key fallback, and catalog validation tests. It must stay
independent of `bridgev2`, storage and network code so framework upgrades do
not require patching translation plumbing.

Invariants:

- English is the source catalog and final guaranteed fallback. A supported
  explicit locale is used first, then missing keys fall back to English and
  finally any other available catalog in deterministic order.
- An unsupported explicit locale falls back to English even when the configured
  bridge default is another language. An empty preference uses the configured
  default.
- Values substituted into templates are never parsed as templates.
- Every key and placeholder shape must match in all languages. Plural entries
  name the integer parameter selecting `one` or `other`.
- Matrix replies contain localized prose only. Command names, arguments, JIDs,
  fingerprints, protocol identifiers and stored data stay untranslated.
- Add new keys here, translate them in every catalog, and keep the owning
  connector guide in sync. Do not add framework dependencies to this package.
