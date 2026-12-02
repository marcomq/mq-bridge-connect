//! Shared setup for the integration tests.

#![allow(dead_code)]

use std::path::PathBuf;
use std::sync::OnceLock;
use std::time::Duration;

use mq_bridge::traits::CustomEndpointFactory;
use mq_bridge_connect::ConnectFactory;
use serde_json::{json, Value};

static LIBRARY: OnceLock<()> = OnceLock::new();

pub fn go_library() -> PathBuf {
    let profile = if cfg!(debug_assertions) {
        "debug"
    } else {
        "release"
    };
    let name = if cfg!(target_os = "windows") {
        "mq_bridge_connect_go.dll"
    } else if cfg!(target_os = "macos") {
        "libmq_bridge_connect_go.dylib"
    } else {
        "libmq_bridge_connect_go.so"
    };
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(profile)
        .join(name)
}

/// The test binary lives in `target/<profile>/deps`, so sibling resolution would
/// look one directory too deep.
pub fn factory() -> ConnectFactory {
    let library = go_library();
    assert!(
        library.exists(),
        "{} is missing; build it with `sh scripts/phase0-smoke.sh` first",
        library.display()
    );
    // `set_var` is not thread-safe, and the tests in one binary run in parallel.
    LIBRARY.get_or_init(|| std::env::set_var("MQ_BRIDGE_CONNECT_GO_LIBRARY", &library));
    ConnectFactory
}

/// `None` means the broker is absent and the test should report a skip.
pub fn address(variable: &str) -> Option<String> {
    match std::env::var(variable) {
        Ok(address) => Some(address),
        Err(_) => {
            // A silent skip would let a green run stand in for a gate that never ran.
            assert!(
                std::env::var_os("CI").is_none(),
                "{variable} must be set in CI: this suite is the acceptance gate, and a \
                 skip would make a missing broker look like a pass"
            );
            eprintln!("skipped: set {variable}=host:port to run this connector");
            None
        }
    }
}

/// Creates the JetStream stream the shared config cannot ask for: `stream` and
/// `create_stream` are input-only fields, so they go through the `yaml` form,
/// which is direction-specific. Benthos connects lazily, so this has to read
/// before the stream exists.
pub async fn create_stream(address: &str, stream: &str, subject: &str) {
    let yaml = format!(
        "input:\n  nats_jetstream:\n    urls: [ \"nats://{address}\" ]\n    \
         stream: {stream}\n    subject: {subject}\n    create_stream: true\n"
    );
    bootstrap(stream, &json!({ "yaml": yaml })).await;
}

/// Declares the queue before anything publishes to it. Benthos connects lazily,
/// and the default exchange drops a message with no matching queue without
/// erroring, so a first consumer has to have run to completion.
pub async fn declare_queue(address: &str, queue: &str) {
    let config = json!({
        "connector": "amqp_0_9",
        "urls": [format!("amqp://guest:guest@{address}/")],
        "queue": queue,
        "queue_declare": { "enabled": true, "durable": true },
    });
    bootstrap(queue, &config).await;
}

/// Opens a consumer, lets it connect, and closes it again.
async fn bootstrap(what: &str, config: &Value) {
    let mut consumer = factory()
        .create_consumer("conformance-bootstrap", config)
        .await
        .unwrap_or_else(|error| panic!("could not open {what}: {error:#}"));
    consumer.set_exit_on_empty(true);
    let _ = tokio::time::timeout(Duration::from_secs(10), consumer.receive_batch(1)).await;
    consumer
        .close()
        .await
        .unwrap_or_else(|error| panic!("could not close the bootstrap consumer: {error:#}"));
}
