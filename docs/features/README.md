# Feature map

Each feature area has a short operator README and a local `AGENTS.md` contributor contract. For protocol-to-code traceability see [protocols.md](../protocols.md).

| Area | Document | Contributor guide |
| --- | --- | --- |
| accounts, login, double puppeting | [accounts](accounts/README.md) | [connector](../../src/connector/AGENTS.md) |
| identity and IDs | [identity](identity/README.md) | [identity](../../src/features/identity/AGENTS.md) |
| messaging and XEP conversion | [messaging](messaging/README.md) | [messaging](../../src/features/messaging/AGENTS.md) |
| presence, roster presence, chat states | [presence](presence/README.md) | [presence](../../src/features/presence/AGENTS.md) |
| contacts and subscriptions | [contacts](contacts/README.md) | [contacts](../../src/features/contacts/AGENTS.md) |
| profile nickname and status sync | [profile](profile/README.md) | [engine](../../src/engine/AGENTS.md), [connector](../../src/connector/AGENTS.md), [wire](../../src/xmpp/wire/AGENTS.md) |
| user avatars (vCard, XEP-0153, PEP XEP-0084) | [avatars](avatars/README.md) | [engine](../../src/engine/AGENTS.md), [connector](../../src/connector/AGENTS.md), [wire](../../src/xmpp/wire/AGENTS.md) |
| durable delivery, retries, retention | [reliability](reliability/README.md) | [reliability](../../src/features/reliability/AGENTS.md) |
| attachment safety and media | [media](media/README.md) | [media](../../src/features/media/AGENTS.md) |
| OMEMO 2 / legacy 0.3 | [omemo](omemo/README.md) | [omemo](../../src/features/omemo/AGENTS.md) |
| MUC rooms | [groups](groups/README.md) | [groups](../../src/features/groups/AGENTS.md) |
| blocking and message requests | [blocking](blocking/README.md) | [blocking](../../src/features/blocking/AGENTS.md) |
| XMPP runtime and transport | [runtime](runtime/README.md) | [engine](../../src/engine/AGENTS.md), [wire](../../src/xmpp/wire/AGENTS.md), [client](../../src/xmpp/client/AGENTS.md), [connection](../../src/xmpp/conn/AGENTS.md) |
| credentials at rest | [security](security/README.md) | [security](../../src/features/security/AGENTS.md) |
| optional protocols and fallbacks | [advanced](advanced/README.md) | [advanced](advanced/AGENTS.md) |
| persistence | [architecture](../architecture.md) | [store](../../src/store/AGENTS.md) |

## Adding a feature

1. Put protocol-neutral policy/models/tests in `src/features/<name>`; put movable XML codecs in a pure subpackage and document why shared parsers stay in `src/xmpp/wire`.
2. Add an `AGENTS.md` with ownership, non-goals, interactions, privacy rules and tests. Keep it short; executable boundaries live in `src/internal/archtest`.
3. Add or update this README and [protocols.md](../protocols.md) with mapping, limits and failure behavior.
4. Wire inbound and outbound paths through engine/connector. Advertise a Matrix capability only when both exist.
5. Add deterministic tests; use a real server check for new wire behavior.
