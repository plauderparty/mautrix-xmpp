# Capability evidence

Stores time-bounded disco#info evidence per entity (features, source, observed/expiry). Unknown/expired evidence is never positive; advertisements are evidence for choosing behavior, never access control. `Table` is concurrency-safe; `Put`/`Get` copy bounded feature slices so callers cannot mutate shared state. Engine populates via discovery and invalidates on reconnect/room change. Tests cover expiry, missing entities, duplicate/copy isolation and invalidation.
