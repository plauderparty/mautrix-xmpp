# Decisions model

Durable user-choice requests keyed by stable ID with owner/account/kind/scope, opaque kind-specific JSON payload, optional direct peer/destination room, presentation state/event ID and creation time. Scope groups requests gating one action; ID derives from the concrete subject set. Store interface provides atomic put/replace/delete, ordered scope/room listing, presentation marking, room moves and account deletion; ordering guarantees one shown prompt per room. Protocol/presentation policy stays with owning subsystem/connector. Tests live with SQL store.
