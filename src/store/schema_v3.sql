-- v2 -> v3: Ensure OMEMO state tables exist on databases upgraded from v1
CREATE TABLE IF NOT EXISTS mautrix_xmpp_omemo_accounts (
    account     TEXT PRIMARY KEY,
    desired     TEXT NOT NULL,
    status      TEXT NOT NULL,
    reason      TEXT NOT NULL DEFAULT '',
    detail      TEXT NOT NULL DEFAULT '',
    generation  BIGINT NOT NULL DEFAULT 0,
    notice      TEXT NOT NULL DEFAULT '',
    device_id   BIGINT NOT NULL DEFAULT 0,
    protocols   TEXT NOT NULL DEFAULT '',
    sealed      TEXT NOT NULL DEFAULT '',
    revision    BIGINT NOT NULL DEFAULT 1,
    updated_at  BIGINT NOT NULL
);

CREATE TABLE IF NOT EXISTS mautrix_xmpp_omemo_prepared (
    job_id     TEXT PRIMARY KEY,
    account    TEXT NOT NULL,
    payload    TEXT NOT NULL,
    created_at BIGINT NOT NULL
);
CREATE INDEX IF NOT EXISTS mautrix_xmpp_omemo_prepared_account ON mautrix_xmpp_omemo_prepared (account);

CREATE TABLE IF NOT EXISTS mautrix_xmpp_omemo_chats (
    account    TEXT NOT NULL,
    chat       TEXT NOT NULL,
    mode       TEXT NOT NULL,
    updated_at BIGINT NOT NULL,
    PRIMARY KEY (account, chat)
);
CREATE INDEX IF NOT EXISTS mautrix_xmpp_omemo_chats_account ON mautrix_xmpp_omemo_chats (account);
