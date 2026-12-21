-- v1 -> v2: Add indexes used by portal cleanup and archive ordering
CREATE INDEX mautrix_xmpp_outbox_portal_order ON mautrix_xmpp_outbox (account, portal, state, created_at, id);
CREATE INDEX mautrix_xmpp_inbox_chat_order ON mautrix_xmpp_inbox (account, chat, created_at, id);
CREATE INDEX mautrix_xmpp_spaces_room ON mautrix_xmpp_spaces (space_room);
