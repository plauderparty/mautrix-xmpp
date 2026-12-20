# Pending user decisions

This package owns the durable model and storage contract for choices that block
an affected action until the user answers. It does not know decision kinds,
where a prompt may appear, how a reply is authorised, or how the operation is
applied.

- A request ID identifies the subject, so repeated blocked attempts repeat one
  choice instead of creating parallel prompts.
- Scope is an opaque key that groups decisions affecting the same outbound
  action. Payload is opaque JSON owned by the registered decision handler.
- At most one request is presented in a room. DirectPeer is the only peer whose
  ghost may share a private direct room with a prompt; an empty value means the
  prompt is bot-chat-only.
- Answers are applied by the owning subsystem using the snapshot in Payload.
  Persisting an answer here must never imply that the operation succeeded.
