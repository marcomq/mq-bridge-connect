# Gaps

Open findings, to fix later.

## 1. Delivery contract (2026-11-20)

Run with mq-bridge's `tests/integration/contract.rs` (`test_plugin_contract`, uncommitted
in mq-bridge), brew `mq-bridge-connect` 0.1.1, against the compose files in mq-bridge's
`tests/integration/docker-compose/`. Template (redis):

```sh
MQB_TEST_BACKEND=connect_redis \
MQB_TEST_PLUGIN=/opt/homebrew/lib/mq-bridge/libmq_bridge_connect.dylib \
MQB_TEST_CONTRACT='{"name":"connect_redis","compose":"redis","stable_id":false,"hop_keeps_id":false,
 "input":{"custom":{"name":"connect","config":{"connector":"redis_streams","url":"redis://localhost:6379",
   "streams":["contract"],"consumer_group":"contract","start_from_oldest":true}}},
 "output":{"custom":{"name":"connect","config":{"connector":"redis_streams","url":"redis://localhost:6379","stream":"contract"}}}}' \
cargo test --test integration_test --features test-utils,plugin -- --ignored --nocapture \
  integration::contract::test_plugin_contract
```

| Broker | Source | Sink | Result |
|---|---|---|---|
| NATS JetStream | `nats_jetstream` | native `nats` (full plugin; connect creates no stream) | all 8 steps pass with `ordered:false` and id checks off |
| RabbitMQ | `amqp_0_9` | `amqp_0_9` | steps 1–6 pass, 7 order fails |
| Redis | `redis_streams` | `redis_streams` | steps 1–6 pass, 7 order fails |

Kafka not tested: `kafka`/`kafka_franz` are excluded from the allowlist (licensing), as intended.

### 1a. `message_id` is not stable across redelivery (all three brokers) — fixed, not yet re-run
A nacked message comes back with a new id. Native mq-bridge NATS/AMQP/Redis keep it
(from the broker's message id / stream entry id / header). Behind connect, `deduplication`
cannot recognise a redelivery. Derive the id from the broker's own id, or carry the
publisher's id through a header/metadata key.

Fix: the publisher writes `mq_bridge.message_id` (as native NATS does) and the consumer
restores it (`wire::stamp_id` / `restore_id`). `nats_jetstream` needs
`metadata: { include_prefixes: ["mq_bridge."] }` on the output. `tests/contract.rs`
checks it; confirm with a broker run.

### 1b. Messages arrive out of order (all three brokers)
Sent one at a time (each `send` awaited), read back e.g. `0,1,2,3,5,8,7,6,4,9`.
With NATS the sink was native mq-bridge, so the reordering is on the **source** side
(probably the Go bridge handing messages over concurrently / `max_in_flight`). AMQP and
Redis may add sink-side reordering too. Native endpoints keep order on all three.

### 1c. Slow redelivery on `nats_jetstream`
A nack seems to wait out JetStream's `ack_wait` (30 s default) instead of sending a NAK:
step 2 (crash) took 30 s, step 3 (mixed acks) ~30 s, step 8 (sink refuses) ~30 s; step 1
was 0.4 s. Check whether a nack maps to `msg.Nak()`. Crash recovery after `ack_wait` is fine.

### 1d. Passed
nack redelivers, dead consumer's messages come back, mixed acks, metadata survives the hop,
backpressure (half the backlog held unacked), route stops within 10 s, refusing sink keeps
the message in the source (NATS run).
