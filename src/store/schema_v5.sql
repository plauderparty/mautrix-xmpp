-- v4 -> v5: space lifecycle, contact subscriptions and durable logout cleanup
CREATE TABLE IF NOT EXISTS mautrix_xmpp_contacts (
    account           TEXT NOT NULL,
    jid               TEXT NOT NULL,
    accepted          SMALLINT NOT NULL,
    pending_in        SMALLINT NOT NULL,
    needs_accept      SMALLINT NOT NULL,
    needs_subscribe   SMALLINT NOT NULL,
    needs_revoke      SMALLINT NOT NULL,
    subscribed_to     SMALLINT NOT NULL,
    subscribed_from   SMALLINT NOT NULL,
    subscribe_pending SMALLINT NOT NULL,
    updated_at        BIGINT NOT NULL,
    PRIMARY KEY (account, jid)
);

CREATE TABLE IF NOT EXISTS mautrix_xmpp_spaces (
    login_id        TEXT PRIMARY KEY,
    space_room      TEXT NOT NULL,
    ever_joined     SMALLINT NOT NULL DEFAULT 0,
    invite_pending  SMALLINT NOT NULL DEFAULT 0,
    rejoin_pending  SMALLINT NOT NULL DEFAULT 0,
    generation      BIGINT NOT NULL DEFAULT 0,
    suppress_invite SMALLINT NOT NULL DEFAULT 0,
    attempts        BIGINT NOT NULL DEFAULT 0,
    next_attempt    BIGINT NOT NULL DEFAULT 0,
    last_error      TEXT NOT NULL DEFAULT '',
    updated_at      BIGINT NOT NULL
);
CREATE INDEX IF NOT EXISTS mautrix_xmpp_spaces_due ON mautrix_xmpp_spaces (next_attempt);

CREATE TABLE IF NOT EXISTS mautrix_xmpp_channels (
    login_id   TEXT NOT NULL,
    portal_id  TEXT NOT NULL,
    receiver   TEXT NOT NULL,
    mxid       TEXT NOT NULL,
    kind       TEXT NOT NULL,
    peer       TEXT NOT NULL,
    in_space   SMALLINT NOT NULL DEFAULT 0,
    updated_at BIGINT NOT NULL,
    PRIMARY KEY (login_id, portal_id)
);
CREATE INDEX IF NOT EXISTS mautrix_xmpp_channels_login ON mautrix_xmpp_channels (login_id, in_space);

CREATE TABLE IF NOT EXISTS mautrix_xmpp_cleanup_jobs (
    id           TEXT PRIMARY KEY,
    login_id     TEXT NOT NULL,
    account      TEXT NOT NULL,
    payload      TEXT NOT NULL,
    attempts     BIGINT NOT NULL DEFAULT 0,
    next_attempt BIGINT NOT NULL,
    lease_until  BIGINT NOT NULL DEFAULT 0,
    last_error   TEXT NOT NULL DEFAULT '',
    created_at   BIGINT NOT NULL,
    updated_at   BIGINT NOT NULL
);
CREATE INDEX IF NOT EXISTS mautrix_xmpp_cleanup_due ON mautrix_xmpp_cleanup_jobs (next_attempt, lease_until);
CREATE INDEX IF NOT EXISTS mautrix_xmpp_cleanup_login ON mautrix_xmpp_cleanup_jobs (login_id);
