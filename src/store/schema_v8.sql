-- v7 -> v8: per-Matrix-user connector preferences such as message language
CREATE TABLE IF NOT EXISTS mautrix_xmpp_user_preference (
    mxid       TEXT NOT NULL,
    preference TEXT NOT NULL,
    value      TEXT NOT NULL,
    updated_at BIGINT NOT NULL,
    PRIMARY KEY (mxid, preference)
);
