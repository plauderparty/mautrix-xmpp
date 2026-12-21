# XMPP transport contract (`xmpp/conn`)

Pure interfaces/types: no Mellium, Matrix, engine or feature policy beyond shared address types. `Connection` has exclusive reader `Next` and concurrent `Send`; `Send` returns only after write acceptance (with XEP-0198, after acknowledgement). `Dialer` establishes fresh authenticated sessions; reconnect/backoff belongs to engine.

`AckConnection.Acknowledge` defers inbound acknowledgement until persisted; `ResumableConnection.Resumed` prevents replaying presence/rooms. `ErrAmbiguousSend` means a write may have reached the server and must not be retried blindly. `PermanentError` stops reconnects (credentials/configuration). `ResumableSession`/`ResumableStanza` store encrypted-at-rest stream ID, counters and exact unacknowledged stanzas; never log or expose secrets. Keep response/error types bounded and tests in contract package only.
