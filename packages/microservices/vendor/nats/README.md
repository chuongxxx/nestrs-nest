# NATS transport internals

Derived from the Apache-2.0 licensed [async-nats 0.53.0](https://github.com/nats-io/nats.rs/tree/808c149028166135f2cdcf50151fbebacc61cac8/async-nats/src)
by The NATS Authors. See LICENSE-APACHE. This private module is compiled only
with the nats feature. The public address, subject, status and header types
still come from the registry crate.

The registry driver's watch channel only retains the latest INFO. This copy
reports each advertised list before replacing the snapshot. An absent list
leaves discovery intact and an explicit empty list removes discovered peers.
The initial handshake and reconnect establish baselines. Partial INFO frames
preserve the payload limit. No observer socket or polling task is required.

The source is restricted to the TCP/TLS and NUID configuration used here.
Module paths, private header encoding and tests are adapted for embedding.
When updating async-nats, review the connector, codec and TLS changes together.
Remove this directory when upstream provides per-INFO notification and run
the NATS integration tests against that version before switching back.
