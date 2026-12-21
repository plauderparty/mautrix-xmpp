-- v2 -> v3: Persist messages awaiting OMEMO approval for redaction and replay
CREATE TABLE mautrix_xmpp_blocked_sends (
    origin_id       TEXT PRIMARY KEY,
    login           TEXT NOT NULL,
    portal          TEXT NOT NULL,
    job_id          TEXT NOT NULL,
    matrix_event_id TEXT NOT NULL,
    room_id         TEXT NOT NULL,
    content         TEXT NOT NULL,
    redacted        INTEGER NOT NULL DEFAULT 0,
    created_at      BIGINT NOT NULL,
    updated_at      BIGINT NOT NULL
);
CREATE INDEX mautrix_xmpp_blocked_sends_portal ON mautrix_xmpp_blocked_sends (login, portal, created_at);
ALTER TABLE mautrix_xmpp_outbox ADD COLUMN requeued_at BIGINT NOT NULL DEFAULT 0;
