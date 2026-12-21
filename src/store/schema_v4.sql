-- v3 -> v4: Persist contact roster names and advertised XEP-0172 nicknames
ALTER TABLE mautrix_xmpp_contacts ADD COLUMN roster_name TEXT NOT NULL DEFAULT '';
ALTER TABLE mautrix_xmpp_contacts ADD COLUMN advertised_nick TEXT NOT NULL DEFAULT '';
