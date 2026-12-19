-- v3 -> v4: Persistent XMPP block list and XEP-0191 synchronization state
CREATE TABLE IF NOT EXISTS mautrix_xmpp_blocks (
    account    TEXT NOT NULL,
    jid        TEXT NOT NULL,
    blocked    SMALLINT NOT NULL,
    dirty      SMALLINT NOT NULL,
    updated_at BIGINT NOT NULL,
    PRIMARY KEY (account, jid)
);
CREATE INDEX IF NOT EXISTS mautrix_xmpp_blocks_account ON mautrix_xmpp_blocks (account);
