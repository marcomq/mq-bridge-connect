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

### 1a. `message_id` is not stable across redelivery (all three brokers) — fixed; `tests/contract.rs` passed on all three (2026-12-03, see 2)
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
Still open on 2026-12-03: `sink_refuses` takes 30.3 s, the other checks are fast. Upstream
`convertMessage` does call `m.Nak()` on a failed ack, so the delay is probably elsewhere
(the refused publish waiting out its own timeout?).

### 1d. Passed
nack redelivers, dead consumer's messages come back, mixed acks, metadata survives the hop,
backpressure (half the backlog held unacked), route stops within 10 s, refusing sink keeps
the message in the source (NATS run).

## 2. Test run for 0.3.0 (2026-12-03)

Benthos v4.85.0, Redpanda Connect v4.120.0, Go 1.27.4, mq-bridge 1.7.0, macOS arm64.
Brokers from mq-bridge's compose files, started one at a time.

Passed: `check-rcl.py`, `THIRD_PARTY_NOTICES` current, `go mod verify` / `tidy -diff`,
`phase0-smoke.sh`, conformance on beanstalkd, NATS JetStream, Redis list + streams,
RabbitMQ and MQTT, contract (acknowledgement checks) on NATS JetStream, RabbitMQ and Redis streams.

Also passed: `cargo fmt --check`, `clippy -D warnings`, `tests/middleware.rs`, endpoint round
trips (`tests/endpoints/run.py`): all 69 broker-free cases and 27 of 28 broker cases.

Not run locally: `go vet ./...`, `go test -race ./...`.

### 2d. Endpoint case `questdb` fails since the bump — regression in `go-questdb-client` v4.3.1
Reproducible (3 of 3): `output exited 1`, `stream_publish_responses: Get
"http://localhost:<port>/settings": EOF`. The last green CI run on main (1e4c8d2, old deps, Ubuntu)
passed it. Confirmed on 2026-12-03 (same mqb 1.6.0, same QuestDB 8.0.0 image):
- release v0.2.2 plugin (connect v4.115.1, client v4.1.0): PASS;
- current tree, only the client forced back via `replace … => …/v4 v4.1.0`: PASS (connect v4.120.0
  compiles against it; `go get …@v4.1.0` would instead downgrade connect to v4.116.1);
- current tree with client v4.3.1: FAIL.

Not the cause: v4.3.1's private keep-alive transport for `connect_timeout`. Connect passes its own
transport (`qdb.WithHttpTransport`) and never sets `connect_timeout`, so that path is skipped.
`detectProtocolVersion` (the `/settings` GET) is unchanged; candidates are the reworked
`newStandaloneLineSender` / pool path (`sanitizeHttpConf`) in v4.3.0. No upstream issue found yet.

### 2a. `nats_jetstream` without `durable` replays acked messages after a reconnect — test fixed, docs open
With no `durable`, every connect creates a fresh ephemeral consumer with `deliver: all`,
so a reconnect re-delivers the whole stream, acked messages included (contract
`mixed_acks` failed). `tests/contract.rs` now sets `input.durable`. Open: say in the
user docs that a `nats_jetstream` source needs `durable` for at-least-once without replays.

### 2b. The pinned beanstalkd image is amd64 only
`schickling/beanstalkd@sha256:19a9…` runs under emulation on arm64 (platform warning).
Harmless in CI (ubuntu x86_64), only slower locally.

### 2c. Component audit at connect v4.120.0
New upstream since v4.107.2: `aerospike` and `saphana`. `aerospike` is RCL-free (same
closure check as `check-rcl.py`, per component) and not yet in `components.allow`:
candidate, needs a build, `THIRD_PARTY_NOTICES` review and a round-trip case. `saphana` reaches
`internal/license` (RCL).

`kafka`, `redpanda`, `ockam`, `openai` and `cohere` are Apache-2.0 throughout except one file
they reach: `internal/serviceaccount/oauth2.go` (RCL), via `internal/schemaregistry` and
`impl/kafka/sasl.go`. Its only `InitGlobal` caller is `internal/cli/flags_redpanda.go`, which we
never link, so in our build `GetHTTPClient` / `GetTokenSource` always return "not set up" and the
callers fall through. Still, linking it ships a copy of an RCL "Enterprise Edition" file,
whose distribution grant is tied to fees (RCL §2(ii)(a), §4) — a grey area, so it stays out.

Replacing the file with our own stub was examined and **rejected (2026-12-03)**:
- `go build -overlay` cannot replace files beneath GOMODCACHE (go refuses).
- What works: a generated, pruned copy of the upstream module (every RCL/BSL `.go` file removed,
  own stub for `serviceaccount`) behind a `replace` in go.mod. Verified with `go list`: no
  errors, no RCL/BSL file, all 369 linked upstream files Apache-2.0. Rejected because every Go
  command (build, vet, test, gopls) would need a generation step first.
- With it, `kafka`, `ockam`, `openai` and `cohere` would be clean; their new modules are
  franz-go (BSD-3), sarama (MIT), go-resiliency (MIT), go-spew (ISC), go-openai (Apache-2.0),
  cohere-go (MIT). `redpanda` would stay out anyway: `internal/impl/redpanda` imports
  `redpanda-otel-exporter` and `buf.build/gen/go/redpandadata/otel`, both Redpanda BSL 1.1.
- `check-rcl.py` only reads Redpanda Connect files and the RCL marker; BSL in a third-party
  module (as above) is caught only by the notices generator's licence classification.

The only undecidable taint is `internal/impl/protobuf/common` (4 files, blocks `confluent`,
`pure/extended`'s `protobuf`): headers say BSL "included in the file licenses/BSL.md", but the
module ships no such file (only Apache-2.0 and RCL), so the change date and terms cannot be
read. Re-check each upstream release, or ask Redpanda.
