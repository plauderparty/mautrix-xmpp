# Presence — roster availability state

Scope: protocol-neutral aggregation of XMPP resource presence. It does not do
XML, I/O or Matrix conversion.

Invariants:

- One resource is one availability record. A bare JID is online only while at
  least one observed resource is available; priority selects the summary
  resource but never discards other resources.
- Unavailable presence removes only that resource. A bare-JID unavailable
  removes all resources for that bare JID.
- Presence maps are bounded so arbitrary senders cannot exhaust memory.
- XEP-0172 nickname decoding lives in the nested `nick` package. The main
  tracker stores the nickname on each resource and aggregates it separately
  from availability summaries so nickname changes do not become Matrix
  presence updates.
- Show, status and priority are display hints. Invalid values degrade to the
  neutral default and never reject an otherwise valid available/unavailable
  transition.
