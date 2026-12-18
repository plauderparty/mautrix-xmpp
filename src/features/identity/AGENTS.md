# Identity feature — instructions for contributors and AI agents

Scope: parsing and normalizing XMPP addresses, deriving bridge IDs, and keeping namespaces separate.

Constraints:

- Never use a resourcepart as account ownership or as a direct-chat identity.
- Lowercase local and domain parts; preserve resourcepart case.
- User, occupant and portal IDs are separate namespaces. Do not "simplify" them into bare JIDs.
- Hidden MUC real JIDs must not be inferred or exposed by an ID helper.
- ID hashing is domain-separated with length prefixes. Do not replace it with delimiter concatenation.
- Run `go test ./src/features/identity/...` after changes. Add table tests for any new parser rule.
