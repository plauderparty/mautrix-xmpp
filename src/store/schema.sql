-- v0 -> v1: Initial XMPP connector schema
CREATE TABLE mautrix_xmpp_outbox (
    id           TEXT PRIMARY KEY,
    account      TEXT NOT NULL,
    kind         TEXT NOT NULL,
    dedup_key    TEXT NOT NULL,
    portal       TEXT NOT NULL DEFAULT '',
    payload      TEXT NOT NULL,
    state        TEXT NOT NULL,
    attempts     BIGINT NOT NULL DEFAULT 0,
    next_attempt BIGINT NOT NULL,
    lease_until  BIGINT NOT NULL DEFAULT 0,
    last_error   TEXT NOT NULL DEFAULT '',
    receipt      TEXT NOT NULL DEFAULT '',
    created_at   BIGINT NOT NULL,
    updated_at   BIGINT NOT NULL
);
CREATE INDEX mautrix_xmpp_outbox_due ON mautrix_xmpp_outbox (account, state, next_attempt);
CREATE INDEX mautrix_xmpp_outbox_portal ON mautrix_xmpp_outbox (account, portal, state, next_attempt);
CREATE INDEX mautrix_xmpp_outbox_terminal ON mautrix_xmpp_outbox (state, updated_at);
CREATE INDEX mautrix_xmpp_outbox_account ON mautrix_xmpp_outbox (account);

CREATE TABLE mautrix_xmpp_seen (
    dedup_key  TEXT PRIMARY KEY,
    state      SMALLINT NOT NULL,
    updated_at BIGINT NOT NULL,
    account    TEXT NOT NULL DEFAULT '',
    portal     TEXT NOT NULL DEFAULT ''
);
CREATE INDEX mautrix_xmpp_seen_scope ON mautrix_xmpp_seen (account, portal);
CREATE INDEX mautrix_xmpp_seen_updated ON mautrix_xmpp_seen (updated_at);

CREATE TABLE mautrix_xmpp_bridge_origins (
    account    TEXT NOT NULL,
    chat       TEXT NOT NULL,
    origin_id  TEXT NOT NULL,
    created_at BIGINT NOT NULL,
    PRIMARY KEY (account, chat, origin_id)
);
CREATE INDEX mautrix_xmpp_bridge_origins_created ON mautrix_xmpp_bridge_origins (created_at);

CREATE TABLE mautrix_xmpp_mucs (
    account TEXT NOT NULL,
    room    TEXT NOT NULL,
    nick    TEXT NOT NULL,
    PRIMARY KEY (account, room)
);

CREATE TABLE mautrix_xmpp_refs (
    login      TEXT NOT NULL,
    chat       TEXT NOT NULL,
    raw_id     TEXT NOT NULL,
    sender_key TEXT NOT NULL,
    bridge_id  TEXT NOT NULL,
    updated_at BIGINT NOT NULL,
    PRIMARY KEY (login, chat, raw_id, sender_key)
);

CREATE TABLE mautrix_xmpp_cursors (
    account TEXT NOT NULL,
    scope   TEXT NOT NULL,
    value   TEXT NOT NULL,
    PRIMARY KEY (account, scope)
);

CREATE TABLE mautrix_xmpp_inbox (
    id           TEXT PRIMARY KEY,
    account      TEXT NOT NULL,
    chat         TEXT NOT NULL,
    payload      TEXT NOT NULL,
    attempts     BIGINT NOT NULL DEFAULT 0,
    next_attempt BIGINT NOT NULL,
    last_error   TEXT NOT NULL DEFAULT '',
    created_at   BIGINT NOT NULL,
    updated_at   BIGINT NOT NULL
);
CREATE INDEX mautrix_xmpp_inbox_due ON mautrix_xmpp_inbox (account, next_attempt, created_at);
CREATE INDEX mautrix_xmpp_inbox_chat ON mautrix_xmpp_inbox (account, chat);

CREATE TABLE mautrix_xmpp_caps (
    account    TEXT NOT NULL,
    entity     TEXT NOT NULL,
    snapshot   TEXT NOT NULL,
    expires_at BIGINT NOT NULL,
    PRIMARY KEY (account, entity)
);
CREATE INDEX mautrix_xmpp_caps_expiry ON mautrix_xmpp_caps (expires_at);

CREATE TABLE mautrix_xmpp_invites (
    login      TEXT NOT NULL,
    room       TEXT NOT NULL,
    inviter    TEXT NOT NULL,
    password   TEXT NOT NULL DEFAULT '',
    remote_id  TEXT NOT NULL DEFAULT '',
    created_at BIGINT NOT NULL,
    updated_at BIGINT NOT NULL,
    PRIMARY KEY (login, room)
);
CREATE INDEX mautrix_xmpp_invites_updated ON mautrix_xmpp_invites (updated_at);

CREATE TABLE mautrix_xmpp_stream_sessions (
    login      TEXT PRIMARY KEY,
    sealed     TEXT NOT NULL,
    expires_at BIGINT NOT NULL,
    updated_at BIGINT NOT NULL
);
CREATE INDEX mautrix_xmpp_stream_sessions_expiry ON mautrix_xmpp_stream_sessions (expires_at);

CREATE TABLE mautrix_xmpp_omemo_accounts (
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

CREATE TABLE mautrix_xmpp_omemo_prepared (
    job_id     TEXT PRIMARY KEY,
    account    TEXT NOT NULL,
    payload    TEXT NOT NULL,
    created_at BIGINT NOT NULL
);
CREATE INDEX mautrix_xmpp_omemo_prepared_account ON mautrix_xmpp_omemo_prepared (account);

CREATE TABLE mautrix_xmpp_omemo_chats (
    account    TEXT NOT NULL,
    chat       TEXT NOT NULL,
    mode       TEXT NOT NULL,
    updated_at BIGINT NOT NULL,
    PRIMARY KEY (account, chat)
);
CREATE INDEX mautrix_xmpp_omemo_chats_account ON mautrix_xmpp_omemo_chats (account);

CREATE TABLE mautrix_xmpp_blocks (
    account    TEXT NOT NULL,
    jid        TEXT NOT NULL,
    blocked    SMALLINT NOT NULL,
    dirty      SMALLINT NOT NULL,
    updated_at BIGINT NOT NULL,
    PRIMARY KEY (account, jid)
);
CREATE INDEX mautrix_xmpp_blocks_account ON mautrix_xmpp_blocks (account);

CREATE TABLE mautrix_xmpp_contacts (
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

CREATE TABLE mautrix_xmpp_spaces (
    login_id        TEXT PRIMARY KEY,
    space_room      TEXT NOT NULL,
    ever_joined     SMALLINT NOT NULL DEFAULT 0,
    invite_pending  SMALLINT NOT NULL DEFAULT 0,
    rejoin_pending  SMALLINT NOT NULL DEFAULT 0,
    generation      BIGINT NOT NULL DEFAULT 0,
    invite_rejected SMALLINT NOT NULL DEFAULT 0,
    attempts        BIGINT NOT NULL DEFAULT 0,
    next_attempt    BIGINT NOT NULL DEFAULT 0,
    last_error      TEXT NOT NULL DEFAULT '',
    updated_at      BIGINT NOT NULL
);
CREATE INDEX mautrix_xmpp_spaces_due ON mautrix_xmpp_spaces (next_attempt);

CREATE TABLE mautrix_xmpp_channels (
    login_id   TEXT NOT NULL,
    portal_id  TEXT NOT NULL,
    in_space   SMALLINT NOT NULL DEFAULT 0,
    updated_at BIGINT NOT NULL,
    PRIMARY KEY (login_id, portal_id)
);
CREATE INDEX mautrix_xmpp_channels_login ON mautrix_xmpp_channels (login_id, in_space);

CREATE TABLE mautrix_xmpp_cleanup_jobs (
    id           TEXT PRIMARY KEY,
    login_id     TEXT NOT NULL,
    payload      TEXT NOT NULL,
    attempts     BIGINT NOT NULL DEFAULT 0,
    next_attempt BIGINT NOT NULL,
    lease_until  BIGINT NOT NULL DEFAULT 0,
    last_error   TEXT NOT NULL DEFAULT '',
    created_at   BIGINT NOT NULL,
    updated_at   BIGINT NOT NULL
);
CREATE INDEX mautrix_xmpp_cleanup_due ON mautrix_xmpp_cleanup_jobs (next_attempt, lease_until);
CREATE INDEX mautrix_xmpp_cleanup_login ON mautrix_xmpp_cleanup_jobs (login_id);

CREATE TABLE mautrix_xmpp_deferred_inbound (
    id         TEXT PRIMARY KEY,
    account    TEXT NOT NULL,
    chat       TEXT NOT NULL,
    payload    TEXT NOT NULL,
    created_at BIGINT NOT NULL
);
CREATE INDEX mautrix_xmpp_deferred_inbound_account ON mautrix_xmpp_deferred_inbound (account, created_at);
CREATE INDEX mautrix_xmpp_deferred_inbound_chat ON mautrix_xmpp_deferred_inbound (account, chat);

CREATE TABLE mautrix_xmpp_decision_request (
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
CREATE INDEX mautrix_xmpp_decision_request_owner ON mautrix_xmpp_decision_request (owner_mxid, created_at);
CREATE INDEX mautrix_xmpp_decision_request_scope ON mautrix_xmpp_decision_request (owner_mxid, scope, created_at);
CREATE INDEX mautrix_xmpp_decision_request_room ON mautrix_xmpp_decision_request (owner_mxid, destination_room, presented, created_at);

CREATE TABLE mautrix_xmpp_user_preference (
    mxid       TEXT NOT NULL,
    preference TEXT NOT NULL,
    value      TEXT NOT NULL,
    updated_at BIGINT NOT NULL,
    PRIMARY KEY (mxid, preference)
);
