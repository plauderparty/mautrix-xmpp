-- v5 -> v6: durable deferred inbound events awaiting protocol state
CREATE TABLE IF NOT EXISTS mautrix_xmpp_deferred_inbound (
    id         TEXT PRIMARY KEY,
    account    TEXT NOT NULL,
    chat       TEXT NOT NULL,
    payload    TEXT NOT NULL,
    created_at BIGINT NOT NULL
);
CREATE INDEX IF NOT EXISTS mautrix_xmpp_deferred_inbound_account ON mautrix_xmpp_deferred_inbound (account, created_at);
CREATE INDEX IF NOT EXISTS mautrix_xmpp_deferred_inbound_chat ON mautrix_xmpp_deferred_inbound (account, chat);
