-- v4 -> v5: Distinguish direct XEP-0249 invitations for decline behavior
ALTER TABLE mautrix_xmpp_invites ADD COLUMN direct BOOLEAN NOT NULL DEFAULT FALSE;
