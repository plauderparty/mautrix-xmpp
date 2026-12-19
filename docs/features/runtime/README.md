# XMPP runtime

`src/engine` runs one XMPP account independently of Matrix. It reconnects, drains the durable outbox, delivers inbound events through a two-phase dedup claim, answers receipts and fetches MAM pages.

The runtime has no `bridgev2` dependency. A fake connection can simulate disconnects, duplicate copies, failed Matrix handoffs, reflected MUC messages and archive pages deterministically.

`src/xmpp/wire` owns the XML core and shared stanza codecs; standalone XEP codecs live with their feature, such as `src/features/blocking/xep0191` and `src/features/contacts/roster`. Forwarded carbon/MAM messages are unwrapped before identity is decided. Encrypted XMPP payloads never expose their fallback body as a plaintext message.

The runtime filters direct and MUC-private traffic from blocked JIDs before decryption or inbox persistence. Matrix block changes are persisted and applied locally immediately; a serialized background worker reconciles the per-account block list with XEP-0191 on every connection and after local changes, handles server pushes, and retries pending changes after reconnecting. Servers without XEP-0191 continue to use local enforcement.

`src/xmpp/client` is the Mellium transport. It requires TLS before SASL, supports SCRAM and PLAIN-under-TLS, sends initial presence and enables carbons.

## Tests

```sh
go test -race ./src/engine ./src/xmpp/wire ./src/xmpp/client
```
