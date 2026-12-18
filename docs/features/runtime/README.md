# XMPP runtime

`src/engine` runs one XMPP account independently of Matrix. It reconnects, drains the durable outbox, delivers inbound events through a two-phase dedup claim, answers receipts and fetches MAM pages.

The runtime has no `bridgev2` dependency. A fake connection can simulate disconnects, duplicate copies, failed Matrix handoffs, reflected MUC messages and archive pages deterministically.

`src/xmppwire` owns all XML parsing and building. Forwarded carbon/MAM messages are unwrapped before identity is decided. Encrypted XMPP payloads never expose their fallback body as a plaintext message.

`src/xmppclient` is the Mellium transport. It requires TLS before SASL, supports SCRAM and PLAIN-under-TLS, sends initial presence and enables carbons.

## Tests

```sh
go test -race ./src/engine ./src/xmppwire ./src/xmppclient
```
