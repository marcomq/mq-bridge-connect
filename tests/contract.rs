//! mq-bridge's delivery contract (`mq_bridge::test_utils::contract`), limited to
//! its acknowledgement checks: what a nack, a crash, a held batch and a refusing
//! sink do to the source message. Everything else it checks is covered by
//! `conformance.rs` and `tests/endpoints`.
//!
//! Every check gets its own queue through `$ID`, so they run side by side.
//!
//! `message_id` crosses the broker as the `mq_bridge.message_id` metadata key,
//! so the checks also hold it stable across the hop and every redelivery.
//! Each connector is declared `unordered` (see `GAPS.md`, 1b): the Go side
//! parks source batches from several output goroutines, so mq-bridge may
//! receive them out of order.
//!
//! Set the environment variable named in each test to run it, as for
//! `conformance.rs`.

use std::sync::{Arc, OnceLock};

use mq_bridge::extensions::register_endpoint_factory;
use mq_bridge::test_utils::contract::{Check, Contract};
use serde_json::{json, Value};

mod common;
use common::{address, create_stream, declare_queue, factory};

const ACKNOWLEDGEMENT_CHECKS: [Check; 7] = [
    Check::Nack,
    Check::Crash,
    Check::MixedAcks,
    Check::Backpressure,
    Check::SinkRefuses,
    Check::ParallelWithRejects,
    Check::RejectsThroughReconnect,
];

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn nats_jetstream_keeps_the_acknowledgement_contract() {
    let Some(address) = address("MQ_BRIDGE_CONNECT_NATS") else {
        return;
    };
    let config = json!({
        "connector": "nats_jetstream",
        "urls": [format!("nats://{address}")],
        "subject": "mqb.contract.$ID",
        // Without a durable name each reconnect gets a fresh ephemeral consumer
        // that replays the stream, acked messages included.
        "input": { "durable": "mqb_contract_$ID" },
        // The output sends no metadata until its include filter names some.
        "output": { "metadata": { "include_prefixes": ["mq_bridge."] } },
    });
    let contract = acknowledgements("connect_nats_jetstream", config).setup(move |id| {
        let address = address.clone();
        async move {
            create_stream(
                &address,
                &format!("mqb_contract_{id}"),
                &format!("mqb.contract.{id}"),
            )
            .await;
        }
    });
    run(contract).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn amqp_0_9_keeps_the_acknowledgement_contract() {
    let Some(address) = address("MQ_BRIDGE_CONNECT_AMQP") else {
        return;
    };
    let config = json!({
        "connector": "amqp_0_9",
        "urls": [format!("amqp://guest:guest@{address}/")],
        "input": {
            "queue": "mqb-contract-$ID",
            "queue_declare": { "enabled": true, "durable": true },
        },
        "output": { "exchange": "", "key": "mqb-contract-$ID" },
    });
    let contract = acknowledgements("connect_amqp_0_9", config).setup(move |id| {
        let address = address.clone();
        async move { declare_queue(&address, &format!("mqb-contract-{id}")).await }
    });
    run(contract).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn redis_streams_keeps_the_acknowledgement_contract() {
    let Some(address) = address("MQ_BRIDGE_CONNECT_REDIS") else {
        return;
    };
    let config = json!({
        "connector": "redis_streams",
        "url": format!("redis://{address}"),
        "body_key": "body",
        "input": {
            "streams": ["mqb-contract-$ID"],
            "consumer_group": "mqb-contract",
            "create_streams": true,
            "start_from_oldest": true,
        },
        "output": { "stream": "mqb-contract-$ID" },
    });
    run(acknowledgements("connect_redis_streams", config)).await;
}

/// The contract for one `connect` config, both ends through this plugin, with
/// every check that is not about acknowledgement skipped.
fn acknowledgements(name: &str, config: Value) -> Contract {
    register();
    let endpoint = json!({ "custom": { "name": "connect", "config": config } });
    let mut contract = Contract::new(name, endpoint.clone(), endpoint).unordered();
    for check in Check::ALL {
        if !ACKNOWLEDGEMENT_CHECKS.contains(&check) {
            contract = contract.skip(check, "not an acknowledgement check");
        }
    }
    contract
}

/// The contract resolves `custom` endpoints through mq-bridge's registry.
fn register() {
    static REGISTERED: OnceLock<()> = OnceLock::new();
    REGISTERED.get_or_init(|| {
        register_endpoint_factory("connect", Arc::new(factory()))
            .expect("could not register the connect endpoint");
    });
}

async fn run(contract: Contract) {
    let report = contract.run().await;
    println!("{report}");
    report.assert_passed();
}
