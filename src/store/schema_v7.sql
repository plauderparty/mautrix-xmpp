-- v6 -> v7: durable user decisions awaiting a yes/no answer
CREATE TABLE IF NOT EXISTS mautrix_xmpp_decision_request (
    id               TEXT PRIMARY KEY,
    owner_mxid       TEXT NOT NULL,
    account          TEXT NOT NULL,
    kind             TEXT NOT NULL,
    scope            TEXT NOT NULL,
    payload          TEXT NOT NULL,
    direct_peer      TEXT NOT NULL DEFAULT '',
    destination_room TEXT NOT NULL,
    presented        INTEGER NOT NULL DEFAULT 0,
    prompt_event_id  TEXT NOT NULL DEFAULT '',
    created_at       BIGINT NOT NULL
);
CREATE INDEX IF NOT EXISTS mautrix_xmpp_decision_request_owner ON mautrix_xmpp_decision_request (owner_mxid, created_at);
CREATE INDEX IF NOT EXISTS mautrix_xmpp_decision_request_scope ON mautrix_xmpp_decision_request (owner_mxid, scope, created_at);
CREATE INDEX IF NOT EXISTS mautrix_xmpp_decision_request_room ON mautrix_xmpp_decision_request (owner_mxid, destination_room, presented, created_at);
