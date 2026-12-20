# Pending user decisions

This package owns the durable model and storage contract for choices that block
an affected action until the user answers. It does not know decision kinds,
where a prompt may appear, how a reply is authorised, or how the operation is
applied.

- A request ID identifies the subject set, so repeated blocked attempts update
  one choice instead of creating parallel prompts.
- Scope is an opaque key that groups decisions affecting the same outbound
  action. Payload is opaque JSON owned by the registered decision handler.
- At most one request is presented in a room, but resolving one never
  auto-presents another queued request. A prompt may only be presented in
  response to an action in its affected scope. DirectPeer is the only peer whose
  ghost may share a private direct room with a prompt; an empty value means the
  prompt is bot-chat-only.
- Answers are applied by the owning subsystem using the complete snapshot in
  Payload. Persisting an answer here must never imply that the operation
  succeeded.
