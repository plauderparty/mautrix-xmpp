-- v5 -> v6: Persist advertised contact profile status for direct-room descriptions
ALTER TABLE mautrix_xmpp_contacts ADD COLUMN advertised_status TEXT NOT NULL DEFAULT '';
