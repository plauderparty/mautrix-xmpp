package store

import "github.com/mautrix-xmpp/mautrix-xmpp/src/engine"

// Production store code must not import engine, but the implementation still
// has to satisfy the engine's consumer-owned persistence contract.
var _ engine.Store = (*SQLStore)(nil)
