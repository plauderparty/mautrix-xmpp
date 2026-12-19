# Feature map

Every feature area has a short README for operators and an `AGENTS.md` colocated with its code. Read the agent instructions before changing invariants.

| Area | Behavior document | Agent instructions |
| --- | --- | --- |
| accounts, login, double puppeting | [accounts](accounts/README.md) | [connector](../../src/connector/AGENTS.md) |
| identity and IDs | [identity](identity/README.md) | [identity](../../src/features/identity/AGENTS.md) |
| messaging and XEP conversion | [messaging](messaging/README.md) | [messaging](../../src/features/messaging/AGENTS.md) |
| roster presence and chat states | [presence](presence/README.md) | [presence](../../src/features/presence/AGENTS.md) |
| contacts and subscriptions | [contacts](contacts/README.md) | [contacts](../../src/features/contacts/AGENTS.md) |
| delivery and retries | [reliability](reliability/README.md) | [reliability](../../src/features/reliability/AGENTS.md) |
| attachment safety | [media](media/README.md) | [media](../../src/features/media/AGENTS.md) |
| OMEMO encryption | [omemo](omemo/README.md) | [omemo](../../src/features/omemo/AGENTS.md) |
| MUC rooms | [groups](groups/README.md) | [groups](../../src/features/groups/AGENTS.md) |
| blocking and message requests | [blocking](blocking/README.md) | [blocking](../../src/features/blocking/AGENTS.md) |
| XMPP runtime and transport | [runtime](runtime/README.md) | [engine](../../src/engine/AGENTS.md), [wire](../../src/xmpp/wire/AGENTS.md), [client](../../src/xmpp/client/AGENTS.md), [connection](../../src/xmpp/conn/AGENTS.md) |
| credentials at rest | [security](security/README.md) | [security](../../src/features/security/AGENTS.md) |
| optional protocols and fallbacks | [advanced](advanced/README.md) | [advanced](advanced/AGENTS.md) |
| persistence | [architecture](../architecture.md) | [store](../../src/store/AGENTS.md) |

## Adding a feature

1. Put protocol-neutral rules and their tests in a `src/features/<name>` package.
2. Put an independently movable XML codec in a pure subpackage of that feature; keep shared message integration in `src/xmpp/wire` and explain why in the guide.
3. Add an `AGENTS.md` with ownership, non-goals, interactions, invariants, privacy rules and required tests. The source map and executable boundaries are in `src/AGENTS.md` and `src/internal/archtest`.
4. Add an operator document here with the Matrix↔XMPP mapping, limits and failure behavior; link to the local contract instead of repeating invariants.
5. Wire both directions through the engine and connector; advertise the Matrix capability only when both exist.
6. Add a deterministic unit test and, when it touches a real protocol, a live-server integration check before release.
