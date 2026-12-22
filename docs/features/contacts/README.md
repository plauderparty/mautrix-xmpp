# Contacts and subscriptions

Each account stores a per-bare-JID contact record separating local consent (`Accepted`, message requests) from confirmed server subscription state. Roster display names and XEP-0172/vCard advertised nicknames and profile status are persisted as bounded single-line hints, not identities. Profile status is shown in existing direct-room descriptions and nickname changes update room names.

- Existing roster contacts count as accepted; server roster removal clears consent unless an explicit local removal is still pending.
- Incoming subscription requests from unknown/removed contacts remain pending and are announced once in the management room. Accepting the message request, replying, or starting a chat records consent and queues subscribe/approve operations.
- Removing a direct contact withdraws consent and queues unsubscribe, unsubscribed and roster removal, retried across reconnects. Explicit re-acceptance queues fresh operations while removal completes.
- Subscription presence follows RFC 6121 direction; blocked JIDs still follow block-list rules.

Roster/consent transition logic and the RFC 6121 XML codec live in `src/features/contacts`; retries/network I/O are in `src/engine/contacts.go`; SQL is in `src/store`; Matrix message-request/space adaptation is in `src/connector`. Accepted contacts' avatars are synchronized from XEP-0153 vCards and XEP-0084 PEP to Matrix ghosts; blocked/unaccepted contacts are not fetched. See [avatars](../avatars/README.md) and [the contributor contract](../../../src/features/contacts/AGENTS.md).
