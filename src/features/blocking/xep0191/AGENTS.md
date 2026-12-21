# XEP-0191 codec

Pure XEP-0191 XML adapter; policy, durable state and enforcement stay in parent `blocking` and engine. Requests (`BuildBlock`, `BuildUnblock`, `BuildBlocklistGet`) deduplicate normalized JIDs and reject zero entries; decoders validate namespace, JID syntax, item limits and duplicate block/unblock elements. `DecodeBlockingPush` accepts an empty `<unblock/>` as global unblock (XEP-0191 §3.5), and supports server pushes without `from` at the engine layer. No I/O or state; keep tests for every stanza shape and malformed input.
