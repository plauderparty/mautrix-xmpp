# Roster XML codec

Pure RFC 6121 roster/subscription codec; no I/O or consent policy. Build roster get/set/remove (bare JID, no inferred subscription) and the four subscription presences. Decode roster items only in `jabber:iq:roster`; require bare JID (never strip a resource or accept a hidden MUC occupant), validate subscription/ask enums, preserve item names. Decode subscription presence only for known types and parse authenticated sender. Bound malformed input and test every stanza form plus invalid/non-bare JIDs.
