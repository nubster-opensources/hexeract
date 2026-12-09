//! Docker-backed integration test for the reply inbox consumer
//! (request-reply v0.7.0, lot A2.1).
//!
//! This is the first broker contact for the request-reply path: an
//! aller-simple from the inbox to the [`RequestRegistry`], without a
//! responder on the other end. The test publishes the reply envelope by
//! hand, straight to the inbox, and asserts the waiting
//! [`hexeract_bus::PendingReply`] resolves with it.
//!
//! Run with `cargo test -p hexeract-bus-rabbitmq --test request_reply --
//! --ignored` on a host with Docker available.

#![cfg(test)]

use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use std::time::SystemTime;

use async_trait::async_trait;
use ed25519_dalek::SigningKey;
use hexeract_bus::Audience;
use hexeract_bus::BusEnvelope;
use hexeract_bus::BusError;
use hexeract_bus::DEADLINE_HEADER;
use hexeract_bus::Deadline;
use hexeract_bus::EnvelopeSigner;
use hexeract_bus::Exchange;
use hexeract_bus::ExchangeKind;
use hexeract_bus::Issuer;
use hexeract_bus::KeyId;
use hexeract_bus::Message;
use hexeract_bus::PROTOCOL_VERSION;
use hexeract_bus::PROTOCOL_VERSION_HEADER;
use hexeract_bus::REPLY_ERROR_MESSAGE_TYPE;
use hexeract_bus::REPLY_STATUS_ERROR;
use hexeract_bus::REPLY_STATUS_HEADER;
use hexeract_bus::REPLY_STATUS_OK;
use hexeract_bus::REQUEST_ID_HEADER;
use hexeract_bus::RemoteErrorPayload;
use hexeract_bus::RemoteErrorType;
use hexeract_bus::ReplyExpectation;
use hexeract_bus::ReplyInboxState;
use hexeract_bus::Request;
use hexeract_bus::RequestClient;
use hexeract_bus::RequestClientSupervisor;
use hexeract_bus::RequestContext;
use hexeract_bus::RequestError;
use hexeract_bus::RequestHandler;
use hexeract_bus::RequestOptions;
use hexeract_bus::RequestRegistry;
use hexeract_bus::ResponderCounters;
use hexeract_bus::SigningContext;
use hexeract_bus::SigningKeyHandle;
use hexeract_bus::SigningKeySource;
use hexeract_bus::StaticKeySource;
use hexeract_bus::Transport;
use hexeract_bus_rabbitmq::AmqpMetadataLimits;
use hexeract_bus_rabbitmq::OutboundEnvelopeSecurity;
use hexeract_bus_rabbitmq::RabbitMqConnection;
use hexeract_bus_rabbitmq::RabbitMqConnectionConfig;
use hexeract_bus_rabbitmq::RabbitMqRequestClientConfig;
use hexeract_bus_rabbitmq::RabbitMqTransport;
use hexeract_bus_rabbitmq::RabbitMqTransportConfig;
use hexeract_bus_rabbitmq::RabbitMqWorkerBuilder;
use hexeract_bus_rabbitmq::connect_request_client;
use hexeract_bus_rabbitmq::connect_request_client_with_config;
use hexeract_bus_rabbitmq::declare_reply_inbox_for_test;
use hexeract_bus_rabbitmq::run_reply_inbox_for_test;
use lapin::BasicProperties;
use lapin::Channel;
use lapin::Confirmation;
use lapin::options::BasicGetOptions;
use lapin::options::BasicPublishOptions;
use lapin::options::ConfirmSelectOptions;
use lapin::options::QueueBindOptions;
use lapin::options::QueueDeclareOptions;
use lapin::types::AMQPValue;
use lapin::types::FieldTable;
use lapin::types::ShortString;
use serde::Deserialize;
use serde::Serialize;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

mod harness; // reuse the crate's testcontainers helper

#[derive(Debug, Serialize, Deserialize)]
struct Ping {
    seq: u64,
}
impl Message for Ping {
    const MESSAGE_TYPE: &'static str = "tests.ping";
}
impl Request for Ping {
    type Reply = Pong;
}

#[derive(Debug, Serialize, Deserialize)]
struct Pong {
    seq: u64,
}
impl Message for Pong {
    const MESSAGE_TYPE: &'static str = "tests.pong";
}

/// Default connection settings with a short base delay, so a broker that is
/// still starting is retried quickly.
fn fast_retry_config() -> RabbitMqConnectionConfig {
    RabbitMqConnectionConfig::default().with_retry_base_delay(Duration::from_millis(200))
}

#[tokio::test]
#[ignore = "requires Docker"]
async fn reply_published_to_inbox_is_resolved() {
    let broker = harness::start_rabbitmq().await;
    let connection = RabbitMqConnection::connect_with_config(broker.uri(), &fast_retry_config())
        .await
        .unwrap();
    let consumer_channel = connection.create_channel().await.unwrap();
    let inbox = declare_reply_inbox_for_test(&consumer_channel)
        .await
        .unwrap();

    let registry = Arc::new(RequestRegistry::default());
    let cancel = CancellationToken::new();
    let handle = {
        let registry = Arc::clone(&registry);
        let inbox = inbox.clone();
        let cancel = cancel.clone();
        tokio::spawn(async move {
            let _ = run_reply_inbox_for_test(consumer_channel, inbox, registry, cancel).await;
        })
    };

    let request_id = hexeract_core::RequestId::new();
    let mut pending = registry
        .register(request_id, ReplyExpectation::new(Pong::MESSAGE_TYPE))
        .expect("registration succeeds");

    // publish a reply envelope straight to the inbox via a fresh channel
    let publish_channel = connection.create_channel().await.unwrap();
    let mut reply = BusEnvelope::new(Uuid::now_v7(), &Pong { seq: 42 }).unwrap();
    reply
        .headers
        .insert(REPLY_STATUS_HEADER.to_owned(), REPLY_STATUS_OK.to_owned());
    reply
        .headers
        .insert(REQUEST_ID_HEADER.to_owned(), request_id.to_string());
    reply.headers.insert(
        PROTOCOL_VERSION_HEADER.to_owned(),
        PROTOCOL_VERSION.to_string(),
    );
    harness::publish_to_default_exchange(&publish_channel, &inbox, &reply).await;

    let (received, _authentication) = tokio::time::timeout(Duration::from_secs(5), pending.wait())
        .await
        .expect("no timeout")
        .expect("resolved");
    let pong: Pong = received.decode().unwrap();
    assert_eq!(pong.seq, 42);

    cancel.cancel();
    let _ = handle.await;
}

#[tokio::test]
#[ignore = "requires Docker"]
async fn connection_drop_fails_in_flight_fast() {
    let broker = harness::start_rabbitmq().await;
    let cancel = CancellationToken::new();

    // Bind a queue for the request routing key so the request is routable and
    // genuinely pends awaiting a reply. Without it the publish fails fast as
    // Unroutable (NO_ROUTE) and never reaches the connection-drop path.
    declare_ping_queue(broker.uri(), "tests.ping").await;

    let client = hexeract_bus_rabbitmq::connect_request_client(
        broker.uri(),
        Duration::from_secs(30),
        cancel.clone(),
    )
    .await
    .unwrap();

    // no responder consumes it; kill the broker while a request is in flight
    let request = client.request(Ping { seq: 1 });
    tokio::pin!(request);
    tokio::select! {
        _ = &mut request => panic!("should still be pending before the drop"),
        () = tokio::time::sleep(Duration::from_millis(200)) => {}
    }
    broker.stop().await; // testcontainers stop
    let outcome = tokio::time::timeout(Duration::from_secs(10), &mut request)
        .await
        .expect("must resolve well under the 30s timeout");
    assert!(matches!(
        outcome,
        Err(hexeract_bus::RequestError::Transport(_))
    ));
    cancel.cancel();
}

/// Critere 7 de #445: a connection loss drains every in-flight slot before a
/// fresh inbox is declared (see `RequestRegistry::drain`'s own doc for why a
/// transport supervisor calls exactly that on reconnect), and a reply that
/// then arrives for one of those drained identities must be counted `late`,
/// never `orphaned`: an operator reading `orphaned` after a reconnect would
/// otherwise chase an identity that was never seen, when in fact the caller
/// that owned it simply gave up first.
#[tokio::test]
#[ignore = "requires Docker"]
async fn a_reply_arriving_after_a_reconnect_drain_is_counted_late() {
    let broker = harness::start_rabbitmq().await;
    let connection = RabbitMqConnection::connect_with_config(broker.uri(), &fast_retry_config())
        .await
        .unwrap();
    let consumer_channel = connection.create_channel().await.unwrap();
    let inbox = declare_reply_inbox_for_test(&consumer_channel)
        .await
        .unwrap();

    let registry = Arc::new(RequestRegistry::default());
    let cancel = CancellationToken::new();
    let handle = {
        let registry = Arc::clone(&registry);
        let inbox = inbox.clone();
        let cancel = cancel.clone();
        tokio::spawn(async move {
            let _ = run_reply_inbox_for_test(consumer_channel, inbox, registry, cancel).await;
        })
    };

    let request_id = hexeract_core::RequestId::new();
    let pending = registry
        .register(request_id, ReplyExpectation::new(Pong::MESSAGE_TYPE))
        .expect("registration succeeds");

    // Simulate what a transport supervisor does on connection loss, before
    // this test's own fresh inbox stands in for the reconnected one.
    registry.drain();
    drop(pending);

    let publish_channel = connection.create_channel().await.unwrap();
    let mut reply = BusEnvelope::new(Uuid::now_v7(), &Pong { seq: 42 }).unwrap();
    reply
        .headers
        .insert(REPLY_STATUS_HEADER.to_owned(), REPLY_STATUS_OK.to_owned());
    reply
        .headers
        .insert(REQUEST_ID_HEADER.to_owned(), request_id.to_string());
    reply.headers.insert(
        PROTOCOL_VERSION_HEADER.to_owned(),
        PROTOCOL_VERSION.to_string(),
    );
    harness::publish_to_default_exchange(&publish_channel, &inbox, &reply).await;

    harness::await_condition("the late reply to be counted", || {
        registry.counters().late >= 1
    })
    .await;

    assert_eq!(
        registry.counters().orphaned,
        0,
        "a drained identity's late reply must never be counted orphaned"
    );

    cancel.cancel();
    let _ = handle.await;
}

#[tokio::test]
#[ignore = "requires Docker"]
async fn request_client_config_rejects_a_second_concurrent_request_at_its_bound() {
    let broker = harness::start_rabbitmq().await;
    let cancel = CancellationToken::new();
    declare_ping_queue(broker.uri(), "tests.ping").await;

    let config = RabbitMqRequestClientConfig::default().with_max_in_flight(1);
    let client = connect_request_client_with_config(
        broker.uri(),
        Duration::from_secs(30),
        cancel.clone(),
        config,
    )
    .await
    .expect("the request client must connect");

    let first_request = client.request(Ping { seq: 1 });
    tokio::pin!(first_request);
    tokio::select! {
        _ = &mut first_request => panic!("the first request must still be awaiting a reply"),
        () = tokio::time::sleep(Duration::from_millis(200)) => {}
    }

    assert!(
        matches!(
            client.request(Ping { seq: 2 }).await,
            Err(RequestError::AtCapacity)
        ),
        "the configured bound must reject immediately instead of queuing the second request"
    );

    cancel.cancel();
    assert!(
        first_request.await.is_err(),
        "cancelling the client must release the first pending request"
    );
}

/// Responder that echoes the request's `seq` back in the reply.
struct Echo;
impl RequestHandler<Ping> for Echo {
    type Error = BusError;
    async fn handle(&self, request: Ping, _ctx: &RequestContext<'_>) -> Result<Pong, BusError> {
        Ok(Pong { seq: request.seq })
    }
}

/// Responder that always fails, used to prove a handler failure reaches the
/// caller as [`RequestError::Remote`], the variant that carries the
/// responder's own refusal, and not as [`RequestError::Timeout`], the variant
/// a caller that was never answered at all would observe.
struct Failing;
impl RequestHandler<Ping> for Failing {
    type Error = BusError;
    async fn handle(&self, _request: Ping, _ctx: &RequestContext<'_>) -> Result<Pong, BusError> {
        Err(BusError::Internal("deliberate handler failure".to_owned()))
    }
}

/// Declare a durable, non-exclusive queue for a test's responder to
/// consume from. RabbitMQ 4 rejects transient non-exclusive queues, and
/// `RabbitMqWorker::run` never declares its own consume queue (only the
/// retry and dead-letter queues), so the queue must exist before the
/// worker starts consuming from it.
async fn declare_ping_queue(uri: &str, name: &str) {
    let connection = RabbitMqConnection::connect(uri)
        .await
        .expect("setup connection must open");
    let channel = connection
        .create_channel()
        .await
        .expect("setup channel must open");
    channel
        .queue_declare(
            name.into(),
            QueueDeclareOptions {
                durable: true,
                exclusive: false,
                auto_delete: false,
                ..QueueDeclareOptions::default()
            },
            FieldTable::default(),
        )
        .await
        .expect("queue declare must succeed");
}

#[tokio::test]
#[ignore = "requires Docker"]
async fn end_to_end_request_reply_round_trip() {
    let broker = harness::start_rabbitmq().await;
    let cancel = CancellationToken::new();

    declare_ping_queue(broker.uri(), "tests.ping").await;

    // responder worker
    let responder_transport = Arc::new(RabbitMqTransport::new(broker.uri()).await.unwrap());
    let worker = RabbitMqWorkerBuilder::new(
        RabbitMqConnection::connect_with_config(broker.uri(), &fast_retry_config())
            .await
            .unwrap(),
    )
    .queue("tests.ping")
    .register_request_handler::<Ping, _>(Echo, Arc::clone(&responder_transport))
    .build()
    .unwrap();
    let worker_cancel = cancel.clone();
    let worker_handle = tokio::spawn(async move { worker.run(worker_cancel).await });

    // client
    let client = connect_request_client(broker.uri(), Duration::from_secs(10), cancel.clone())
        .await
        .unwrap();

    let pong = client.request(Ping { seq: 21 }).await.unwrap();
    assert_eq!(pong.seq, 21);

    cancel.cancel();
    let _ = worker_handle.await;
}

/// The one test that a broker can fail where no unit test could: it
/// inspects a request exactly as it sits on the queue, straight off the
/// AMQP wire, rather than trusting the client's own view of what it built.
/// A header dropped or mangled anywhere between [`hexeract_bus::RequestClient`]
/// and the broker would be invisible to every unit test in this workspace
/// and would only ever show up here.
#[tokio::test]
#[ignore = "requires Docker"]
async fn a_round_trip_carries_the_protocol_headers_over_the_wire() {
    let broker = harness::start_rabbitmq().await;
    let cancel = CancellationToken::new();

    declare_ping_queue(broker.uri(), "tests.ping").await;

    let client = connect_request_client(broker.uri(), Duration::from_secs(10), cancel.clone())
        .await
        .unwrap();

    // No responder consumes tests.ping: the request just sits on the queue,
    // available for a direct basic_get, timing out client-side instead of
    // waiting for a reply that will never come.
    let _ = client
        .request_with(
            Ping { seq: 1 },
            RequestOptions::new().with_timeout(Duration::from_millis(500)),
        )
        .await;

    let inspect_connection = RabbitMqConnection::connect(broker.uri()).await.unwrap();
    let inspect_channel = inspect_connection.create_channel().await.unwrap();
    let mut attempts = 0;
    let request = loop {
        if let Some(delivery) = inspect_channel
            .basic_get("tests.ping".into(), BasicGetOptions::default())
            .await
            .unwrap()
        {
            break delivery;
        }
        attempts += 1;
        assert!(
            attempts < 100,
            "no request reached the broker after 100 attempts"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    };

    let headers = request
        .properties
        .headers()
        .as_ref()
        .expect("a request must carry AMQP headers");
    assert!(
        headers.inner().contains_key(REQUEST_ID_HEADER),
        "the request must carry {REQUEST_ID_HEADER} on the wire, got {headers:?}"
    );
    match headers.inner().get(PROTOCOL_VERSION_HEADER) {
        Some(AMQPValue::LongString(value)) => {
            assert_eq!(
                value.as_bytes(),
                PROTOCOL_VERSION.to_string().as_bytes(),
                "the request must announce protocol version {PROTOCOL_VERSION} on the wire"
            );
        }
        other => panic!("expected {PROTOCOL_VERSION_HEADER} as a long string, got {other:?}"),
    }
    assert!(
        request.properties.reply_to().is_some(),
        "the request must carry a reply_to on the wire"
    );

    cancel.cancel();
}

/// Poll `queue` until the client's request lands there.
///
/// No responder consumes the queue in these tests, so the request sits on it
/// and can be inspected exactly as it came off the wire.
async fn wait_for_request_on(channel: &Channel, queue: &str) -> lapin::message::BasicGetMessage {
    let mut attempts = 0;
    loop {
        if let Some(delivery) = channel
            .basic_get(queue.into(), BasicGetOptions::default())
            .await
            .unwrap()
        {
            return delivery;
        }
        attempts += 1;
        assert!(attempts < 100, "no request reached the broker");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Read the request id a request carries on the wire.
fn read_request_id(request: &lapin::message::BasicGetMessage) -> String {
    let headers = request
        .properties
        .headers()
        .as_ref()
        .expect("the request must carry headers");
    match headers.inner().get(REQUEST_ID_HEADER) {
        Some(AMQPValue::LongString(value)) => {
            String::from_utf8(value.as_bytes().to_vec()).expect("the request id must be UTF-8")
        }
        other => panic!("expected a request id long string, got {other:?}"),
    }
}

/// A reply whose metadata exceeds the client's limits must be dropped by the
/// inbox before it can resolve the pending slot it names.
///
/// The forged reply carries the correct request id, so without the bound it
/// would resolve the call. Only a broker can prove the drop happens on the
/// real consumer path rather than in a decoder called directly.
#[tokio::test]
#[ignore = "requires Docker"]
async fn oversized_reply_metadata_does_not_consume_slot() {
    let broker = harness::start_rabbitmq().await;
    let cancel = CancellationToken::new();

    // `Ping::DESTINATION` derives from its `MESSAGE_TYPE`, so the request
    // always routes to `tests.ping`: declaring any other queue would leave the
    // publish unroutable.
    declare_ping_queue(broker.uri(), "tests.ping").await;

    // 64 bytes leaves ample room for the protocol fields (a request id is a
    // 36-byte UUID) while rejecting the 65-byte header forged below.
    let config = RabbitMqRequestClientConfig::default().with_metadata_limits(AmqpMetadataLimits {
        max_value_bytes: 64,
        ..AmqpMetadataLimits::default()
    });
    let client = connect_request_client_with_config(
        broker.uri(),
        Duration::from_secs(10),
        cancel.clone(),
        config,
    )
    .await
    .unwrap();

    // No responder consumes the queue: the request waits while we forge both
    // replies ourselves. The timeout is generous on purpose, so a pass proves
    // the oversized reply was rejected rather than merely slow to arrive.
    let caller = tokio::spawn({
        let client = Arc::new(client);
        let call_client = Arc::clone(&client);
        async move {
            call_client
                .request_with(
                    Ping { seq: 1 },
                    RequestOptions::new().with_timeout(Duration::from_secs(20)),
                )
                .await
        }
    });

    let inspect_connection = RabbitMqConnection::connect(broker.uri()).await.unwrap();
    let inspect_channel = inspect_connection.create_channel().await.unwrap();
    let request = wait_for_request_on(&inspect_channel, "tests.ping").await;

    let reply_to = request
        .properties
        .reply_to()
        .as_ref()
        .expect("the request must carry a reply_to")
        .as_str()
        .to_owned();
    let request_id = read_request_id(&request);

    let protocol_headers = || {
        let mut headers = FieldTable::default();
        headers.insert(
            REQUEST_ID_HEADER.into(),
            AMQPValue::LongString(request_id.as_bytes().into()),
        );
        headers.insert(
            PROTOCOL_VERSION_HEADER.into(),
            AMQPValue::LongString(PROTOCOL_VERSION.to_string().as_bytes().into()),
        );
        headers.insert(
            REPLY_STATUS_HEADER.into(),
            AMQPValue::LongString(REPLY_STATUS_OK.as_bytes().into()),
        );
        headers
    };

    let publish_reply = async |headers: FieldTable, seq: u64| {
        inspect_channel
            .basic_publish(
                ShortString::from(""),
                ShortString::from(reply_to.as_str()),
                BasicPublishOptions::default(),
                serde_json::to_vec(&Pong { seq }).unwrap().as_slice(),
                BasicProperties::default()
                    .with_type(Pong::MESSAGE_TYPE.into())
                    .with_headers(headers),
            )
            .await
            .unwrap()
            .await
            .unwrap();
    };

    // First reply: correct request id, but one header a single byte over the
    // configured value limit. Without the bound this would resolve the call
    // with seq 99.
    let mut oversized = protocol_headers();
    oversized.insert(
        "tenant".into(),
        AMQPValue::LongString(vec![b'x'; 65].into()),
    );
    publish_reply(oversized, 99).await;

    // Second reply: bounded, and the one the caller must actually observe.
    // AMQP preserves publish order on one queue from one channel, so this
    // arrives after the oversized one.
    publish_reply(protocol_headers(), 1).await;

    let outcome = caller.await.unwrap();
    let pong = outcome.expect("the bounded reply must resolve the call");
    assert_eq!(
        pong.seq, 1,
        "the oversized reply must be dropped before it resolves the slot; \
         observing seq 99 would mean it consumed the pending slot"
    );

    cancel.cancel();
}

#[tokio::test]
#[ignore = "requires Docker"]
async fn a_handler_failure_reaches_the_caller_as_a_remote_error_not_a_timeout() {
    let broker = harness::start_rabbitmq().await;
    let cancel = CancellationToken::new();

    declare_ping_queue(broker.uri(), "tests.ping").await;

    let responder_transport = Arc::new(RabbitMqTransport::new(broker.uri()).await.unwrap());
    let worker = RabbitMqWorkerBuilder::new(
        RabbitMqConnection::connect_with_config(broker.uri(), &fast_retry_config())
            .await
            .unwrap(),
    )
    .queue("tests.ping")
    .register_request_handler::<Ping, _>(Failing, Arc::clone(&responder_transport))
    .build()
    .unwrap();
    let worker_cancel = cancel.clone();
    let worker_handle = tokio::spawn(async move { worker.run(worker_cancel).await });

    // Generous timeout: nothing here asserts a latency bound, so this only
    // bounds the test's worst case. A call that spent it would surface as
    // `RequestError::Timeout`, which the match below refuses.
    let client = connect_request_client(broker.uri(), Duration::from_secs(30), cancel.clone())
        .await
        .unwrap();

    let err = client
        .request(Ping { seq: 1 })
        .await
        .expect_err("a failing handler must surface as an error");

    match err {
        RequestError::Remote { error_type, .. } => {
            assert_eq!(error_type, RemoteErrorType::Internal);
        }
        other => panic!("expected RequestError::Remote, got {other:?}"),
    }
    let rendered = format!("{err:?}");
    assert!(
        !rendered.contains("deliberate handler failure"),
        "the responder's internal failure message leaked to the caller, across a real \
         broker, not just the in-process error path: {rendered}"
    );

    cancel.cancel();
    let _ = worker_handle.await;
}

#[tokio::test]
#[ignore = "requires Docker"]
async fn request_without_reply_to_is_non_fatal() {
    let broker = harness::start_rabbitmq().await;
    let cancel = CancellationToken::new();

    declare_ping_queue(broker.uri(), "tests.ping").await;

    let responder_transport = Arc::new(RabbitMqTransport::new(broker.uri()).await.unwrap());
    let worker = RabbitMqWorkerBuilder::new(
        RabbitMqConnection::connect_with_config(broker.uri(), &fast_retry_config())
            .await
            .unwrap(),
    )
    .queue("tests.ping")
    .register_request_handler::<Ping, _>(Echo, Arc::clone(&responder_transport))
    .build()
    .unwrap();
    let worker_cancel = cancel.clone();
    let worker_handle = tokio::spawn(async move { worker.run(worker_cancel).await });

    // Publish a request with no reply_to, straight to the queue: this
    // bypasses the request client, which always stamps a reply_to inbox.
    let publish_connection = RabbitMqConnection::connect(broker.uri()).await.unwrap();
    let publish_channel = publish_connection.create_channel().await.unwrap();
    let envelope = BusEnvelope::new(Uuid::now_v7(), &Ping { seq: 99 }).unwrap();
    harness::publish_to_default_exchange(&publish_channel, "tests.ping", &envelope).await;

    // the delivery must be fully settled (acked), never left unsettled or
    // redelivered, proving the missing reply_to did not crash the worker.
    // Scrutinize with a bounded number of attempts instead of a fixed
    // sleep, so a slow agent gets more wall time rather than a flaky
    // false failure.
    let probe_channel = publish_connection.create_channel().await.unwrap();
    let mut attempts = 0;
    loop {
        let probe = probe_channel
            .basic_get("tests.ping".into(), BasicGetOptions::default())
            .await
            .unwrap();
        if probe.is_none() {
            break;
        }
        attempts += 1;
        assert!(
            attempts < 100,
            "a request without reply_to was still queued after 100 attempts, proving \
             it was never settled by the worker"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // the worker must still be alive and answer a normal request afterward
    let client = connect_request_client(broker.uri(), Duration::from_secs(10), cancel.clone())
        .await
        .unwrap();
    let pong = client.request(Ping { seq: 7 }).await.unwrap();
    assert_eq!(pong.seq, 7);

    cancel.cancel();
    let _ = worker_handle.await;
}

/// Responder that echoes the request's `seq` back after a deliberate
/// delay.
///
/// A wide margin between the forged reply already sitting in the inbox and
/// this responder's own reply, redundant with the harder guarantee the
/// test below establishes by only starting this responder once the forged
/// publish has already confirmed.
struct SlowEcho {
    delay: Duration,
}
impl RequestHandler<Ping> for SlowEcho {
    type Error = BusError;
    async fn handle(&self, request: Ping, _ctx: &RequestContext<'_>) -> Result<Pong, BusError> {
        tokio::time::sleep(self.delay).await;
        Ok(Pong { seq: request.seq })
    }
}

/// [`Transport`] wrapper recording the request id header of the last
/// envelope it publishes.
///
/// [`RequestRegistry::in_flight_ids`] is test-only and crate-private to
/// `hexeract-bus`; this suite lives in a separate crate and has no other
/// way to learn the identity of the call in flight, so it reads the
/// header exactly as [`RequestClient`] stamps it, on the way out to the
/// broker.
struct RecordingTransport {
    inner: RabbitMqTransport,
    last_request_id: Mutex<Option<String>>,
}
impl RecordingTransport {
    fn new(inner: RabbitMqTransport) -> Self {
        Self {
            inner,
            last_request_id: Mutex::new(None),
        }
    }

    fn last_request_id(&self) -> Option<String> {
        self.last_request_id.lock().unwrap().clone()
    }
}
#[async_trait]
impl Transport for RecordingTransport {
    async fn publish_envelope(
        &self,
        routing_key: &str,
        envelope: &BusEnvelope,
    ) -> Result<Uuid, BusError> {
        // Read through `header`, not the public map: the request id is
        // framework protocol metadata and no longer lives in the application
        // headers.
        if let Some(request_id) = envelope.header(REQUEST_ID_HEADER) {
            *self.last_request_id.lock().unwrap() = Some(request_id.to_owned());
        }
        self.inner.publish_envelope(routing_key, envelope).await
    }
}

/// Wait for `transport` to record a request id, and return the first one it
/// recorded.
async fn wait_for_recorded_request_id(transport: &RecordingTransport) -> String {
    let mut recorded = None;
    harness::await_condition("the transport to record a request id", || {
        recorded = transport.last_request_id();
        recorded.is_some()
    })
    .await;
    recorded.expect("the wait returned only once an id was recorded")
}

/// Publish a forged reply straight into `inbox`, on `channel`, through the
/// default exchange with `inbox` as the routing key: exactly as the
/// attacker of the threat model would, from a connection distinct from
/// the legitimate caller's. Every AMQP property the registry inspects is
/// set by hand, not through [`BusEnvelope`] or [`Transport`]: the `type`
/// (message type), the `correlation_id`, and the `x-hexeract-*` headers.
///
/// Enables publisher confirms on `channel` and awaits the broker's ack, so
/// the caller knows the forged reply is durably queued, and therefore
/// strictly ahead of any reply a responder started afterward, before it
/// proceeds.
async fn publish_forged_reply(channel: &Channel, inbox: &str, request_id: &str) {
    channel
        .confirm_select(ConfirmSelectOptions::default())
        .await
        .expect("confirm select must succeed");

    let mut headers = FieldTable::default();
    headers.insert(
        ShortString::from(PROTOCOL_VERSION_HEADER),
        AMQPValue::LongString(PROTOCOL_VERSION.to_string().into()),
    );
    headers.insert(
        ShortString::from(REPLY_STATUS_HEADER),
        AMQPValue::LongString(REPLY_STATUS_OK.into()),
    );
    headers.insert(
        ShortString::from(REQUEST_ID_HEADER),
        AMQPValue::LongString(request_id.into()),
    );
    let properties = BasicProperties::default()
        .with_type("attacker.reply".into())
        .with_correlation_id(Uuid::now_v7().to_string().into())
        .with_headers(headers);

    let confirmation = channel
        .basic_publish(
            ShortString::from(""),
            ShortString::from(inbox),
            BasicPublishOptions::default(),
            &[],
            properties,
        )
        .await
        .expect("forged publish must be accepted")
        .await
        .expect("forged publish confirmation must resolve");
    assert!(
        matches!(confirmation, Confirmation::Ack(None)),
        "the forged reply must be durably queued before the test proceeds, got {confirmation:?}"
    );
}

/// The property #445 fixed, proven on the wire rather than in memory.
///
/// A unit test on [`RequestRegistry`] alone cannot rule out a bug in how a
/// RabbitMQ delivery is reconstructed into a [`BusEnvelope`]: headers,
/// `message_type` and payload travel over distinct AMQP channels, and
/// `delivery_to_envelope` is real code that could drop or mangle one of
/// them. This test publishes a forged reply straight into the client's
/// own inbox, from a connection distinct from the client's, exactly as
/// the attacker of the threat model would, and only starts the
/// legitimate (deliberately slow) responder once that forged publish has
/// confirmed: the forged reply is therefore durably queued before the
/// legitimate one can possibly exist, not merely likely to arrive first.
#[tokio::test]
#[ignore = "requires Docker"]
async fn a_forged_reply_published_into_the_inbox_does_not_end_the_call() {
    let broker = harness::start_rabbitmq().await;
    let cancel = CancellationToken::new();

    declare_ping_queue(broker.uri(), "tests.ping").await;

    let registry = Arc::new(RequestRegistry::default());
    let inbox_connection =
        RabbitMqConnection::connect_with_config(broker.uri(), &fast_retry_config())
            .await
            .unwrap();
    let inbox_channel = inbox_connection.create_channel().await.unwrap();
    let inbox = declare_reply_inbox_for_test(&inbox_channel).await.unwrap();
    let reply_inbox = Arc::new(Mutex::new(ReplyInboxState::Ready(inbox.clone())));
    let inbox_cancel = cancel.clone();
    let inbox_registry = Arc::clone(&registry);
    let inbox_name = inbox.clone();
    let inbox_handle = tokio::spawn(async move {
        let _ =
            run_reply_inbox_for_test(inbox_channel, inbox_name, inbox_registry, inbox_cancel).await;
    });

    let publisher_transport = Arc::new(RecordingTransport::new(
        RabbitMqTransport::new(broker.uri()).await.unwrap(),
    ));
    let client = RequestClient::new(
        Arc::clone(&publisher_transport),
        Arc::clone(&registry),
        reply_inbox,
        Duration::from_secs(10),
        RequestClientSupervisor::detached(cancel.clone()),
    );

    let call = tokio::spawn(async move { client.request(Ping { seq: 1 }).await });

    let request_id = wait_for_recorded_request_id(&publisher_transport).await;

    let forger_connection = RabbitMqConnection::connect(broker.uri()).await.unwrap();
    let forger_channel = forger_connection.create_channel().await.unwrap();
    publish_forged_reply(&forger_channel, &inbox, &request_id).await;

    let responder_transport = Arc::new(RabbitMqTransport::new(broker.uri()).await.unwrap());
    let worker = RabbitMqWorkerBuilder::new(
        RabbitMqConnection::connect_with_config(broker.uri(), &fast_retry_config())
            .await
            .unwrap(),
    )
    .queue("tests.ping")
    .register_request_handler::<Ping, _>(
        SlowEcho {
            delay: Duration::from_millis(400),
        },
        Arc::clone(&responder_transport),
    )
    .build()
    .unwrap();
    let worker_cancel = cancel.clone();
    let worker_handle = tokio::spawn(async move { worker.run(worker_cancel).await });

    let reply = call
        .await
        .expect("task panicked")
        .expect("the legitimate reply must win");
    assert_eq!(reply.seq, 1);
    assert_eq!(registry.counters().invalid, 1);

    cancel.cancel();
    let _ = worker_handle.await;
    let _ = inbox_handle.await;
}

/// Publish a forged *error* reply into `inbox`, as [`publish_forged_reply`]
/// does for a nominal one, with a correct `x-hexeract-request-id` header
/// and a caller-chosen `payload`.
///
/// The message type, status and protocol version are the genuine ones for
/// an error reply, so the only thing wrong with the delivery is what the
/// payload says, or whether it can be read at all.
async fn publish_forged_error_reply(
    channel: &Channel,
    inbox: &str,
    request_id: &str,
    payload: &[u8],
) {
    channel
        .confirm_select(ConfirmSelectOptions::default())
        .await
        .expect("confirm select must succeed");

    let mut headers = FieldTable::default();
    headers.insert(
        ShortString::from(PROTOCOL_VERSION_HEADER),
        AMQPValue::LongString(PROTOCOL_VERSION.to_string().into()),
    );
    headers.insert(
        ShortString::from(REPLY_STATUS_HEADER),
        AMQPValue::LongString(REPLY_STATUS_ERROR.into()),
    );
    headers.insert(
        ShortString::from(REQUEST_ID_HEADER),
        AMQPValue::LongString(request_id.into()),
    );
    let properties = BasicProperties::default()
        .with_type(REPLY_ERROR_MESSAGE_TYPE.into())
        .with_correlation_id(Uuid::now_v7().to_string().into())
        .with_headers(headers);

    let confirmation = channel
        .basic_publish(
            ShortString::from(""),
            ShortString::from(inbox),
            BasicPublishOptions::default(),
            payload,
            properties,
        )
        .await
        .expect("forged error publish must be accepted")
        .await
        .expect("forged error publish confirmation must resolve");
    assert!(
        matches!(confirmation, Confirmation::Ack(None)),
        "the forged error reply must be durably queued before the test proceeds, got {confirmation:?}"
    );
}

/// The identity-divergence counterpart of
/// `a_forged_reply_published_into_the_inbox_does_not_end_the_call`, proven
/// on the wire.
///
/// Three forged error replies carry the caller's real identity in the
/// header and a wrong payload: another identity, the nil identity a peer
/// produces by omission, and bytes that do not decode. Each must be refused
/// at the acceptance gate, leaving the slot pending, so the legitimate and
/// deliberately slow responder started afterward still wins the call.
#[tokio::test]
#[ignore = "requires Docker"]
async fn a_forged_error_reply_with_a_divergent_payload_identity_does_not_end_the_call() {
    let broker = harness::start_rabbitmq().await;
    let cancel = CancellationToken::new();

    declare_ping_queue(broker.uri(), "tests.ping").await;

    let registry = Arc::new(RequestRegistry::default());
    let inbox_connection =
        RabbitMqConnection::connect_with_config(broker.uri(), &fast_retry_config())
            .await
            .unwrap();
    let inbox_channel = inbox_connection.create_channel().await.unwrap();
    let inbox = declare_reply_inbox_for_test(&inbox_channel).await.unwrap();
    let reply_inbox = Arc::new(Mutex::new(ReplyInboxState::Ready(inbox.clone())));
    let inbox_cancel = cancel.clone();
    let inbox_registry = Arc::clone(&registry);
    let inbox_name = inbox.clone();
    let inbox_handle = tokio::spawn(async move {
        let _ =
            run_reply_inbox_for_test(inbox_channel, inbox_name, inbox_registry, inbox_cancel).await;
    });

    let publisher_transport = Arc::new(RecordingTransport::new(
        RabbitMqTransport::new(broker.uri()).await.unwrap(),
    ));
    let client = RequestClient::new(
        Arc::clone(&publisher_transport),
        Arc::clone(&registry),
        reply_inbox,
        Duration::from_secs(10),
        RequestClientSupervisor::detached(cancel.clone()),
    );

    let call = tokio::spawn(async move { client.request(Ping { seq: 1 }).await });

    let request_id = wait_for_recorded_request_id(&publisher_transport).await;

    let forger_connection = RabbitMqConnection::connect(broker.uri()).await.unwrap();
    let forger_channel = forger_connection.create_channel().await.unwrap();
    let forged_payloads: Vec<Vec<u8>> = vec![
        serde_json::to_vec(&RemoteErrorPayload {
            error_type: RemoteErrorType::Internal,
            request_id: Uuid::now_v7(),
        })
        .unwrap(),
        serde_json::to_vec(&RemoteErrorPayload {
            error_type: RemoteErrorType::Internal,
            request_id: Uuid::nil(),
        })
        .unwrap(),
        b"not json at all".to_vec(),
    ];
    for payload in &forged_payloads {
        publish_forged_error_reply(&forger_channel, &inbox, &request_id, payload).await;
    }

    let responder_transport = Arc::new(RabbitMqTransport::new(broker.uri()).await.unwrap());
    let worker = RabbitMqWorkerBuilder::new(
        RabbitMqConnection::connect_with_config(broker.uri(), &fast_retry_config())
            .await
            .unwrap(),
    )
    .queue("tests.ping")
    .register_request_handler::<Ping, _>(
        SlowEcho {
            delay: Duration::from_millis(400),
        },
        Arc::clone(&responder_transport),
    )
    .build()
    .unwrap();
    let worker_cancel = cancel.clone();
    let worker_handle = tokio::spawn(async move { worker.run(worker_cancel).await });

    let reply = call
        .await
        .expect("task panicked")
        .expect("the legitimate reply must win over the forged error replies");
    assert_eq!(reply.seq, 1);
    assert_eq!(registry.counters().invalid, 3);

    cancel.cancel();
    let _ = worker_handle.await;
    let _ = inbox_handle.await;
}

/// The textual acceptance criterion of #446, proven on the wire: a
/// responder whose application transport targets a fanout exchange still
/// publishes its reply through the AMQP default exchange rather than
/// through its own application exchange.
///
/// A spy queue bound to that fanout would catch any message published
/// through it, routing key or not (fanout ignores the routing key). Under
/// the B3a fix the reply never reaches the fanout, so the spy stays
/// empty. A positive-control probe published straight to the fanout at
/// the end proves the spy binding is live, so that emptiness is a real
/// negative and not a mis-bound queue.
#[tokio::test]
#[ignore = "requires Docker"]
async fn a_responder_on_an_application_exchange_still_replies_through_the_default_exchange() {
    let broker = harness::start_rabbitmq().await;
    let cancel = CancellationToken::new();

    declare_ping_queue(broker.uri(), "tests.ping").await;

    // The responder's application transport targets a fanout exchange,
    // declared here as a side effect of `with_exchange`.
    let app_exchange = Exchange::new("tests.reply_spy", ExchangeKind::Fanout)
        .unwrap()
        .durable(false)
        .auto_delete(false);
    let responder_transport = Arc::new(
        RabbitMqTransport::new_with_config(
            broker.uri(),
            &RabbitMqTransportConfig::default().with_exchange(app_exchange),
        )
        .await
        .unwrap(),
    );

    // Spy queue bound to the application exchange. A fanout broadcasts to
    // every bound queue regardless of routing key, so anything published
    // through the application exchange, including a leaked reply, would
    // land here.
    let setup_connection = RabbitMqConnection::connect(broker.uri()).await.unwrap();
    let setup_channel = setup_connection.create_channel().await.unwrap();
    setup_channel
        .queue_declare(
            "tests.reply_spy.q".into(),
            QueueDeclareOptions {
                durable: true,
                exclusive: false,
                auto_delete: false,
                ..QueueDeclareOptions::default()
            },
            FieldTable::default(),
        )
        .await
        .expect("spy queue declare must succeed");
    setup_channel
        .queue_bind(
            "tests.reply_spy.q".into(),
            "tests.reply_spy".into(),
            "".into(),
            QueueBindOptions::default(),
            FieldTable::default(),
        )
        .await
        .expect("spy queue bind must succeed");

    let worker = RabbitMqWorkerBuilder::new(
        RabbitMqConnection::connect_with_config(broker.uri(), &fast_retry_config())
            .await
            .unwrap(),
    )
    .queue("tests.ping")
    .register_request_handler::<Ping, _>(Echo, Arc::clone(&responder_transport))
    .build()
    .unwrap();
    let worker_cancel = cancel.clone();
    let worker_handle = tokio::spawn(async move { worker.run(worker_cancel).await });

    let client = connect_request_client(broker.uri(), Duration::from_secs(10), cancel.clone())
        .await
        .unwrap();

    // The round trip succeeding is half the proof: the reply reached the
    // caller's server-named inbox, which only the default exchange routes
    // to.
    let pong = client.request(Ping { seq: 7 }).await.unwrap();
    assert_eq!(
        pong.seq, 7,
        "the reply must be delivered through the default exchange"
    );

    // NEGATIVE: no reply transited the application exchange. The round
    // trip above already resolved, so a reply that was going to leak onto
    // the fanout would already be sitting in the spy queue; a single
    // basic_get is the expected proof, not a race.
    let leaked = setup_channel
        .basic_get("tests.reply_spy.q".into(), BasicGetOptions::default())
        .await
        .expect("spy queue basic_get must succeed");
    assert!(
        leaked.is_none(),
        "a reply transited the application exchange instead of the default exchange"
    );

    // POSITIVE CONTROL: publish a probe straight to the fanout exchange
    // and confirm it reaches the spy queue, proving the spy binding is
    // live so that the emptiness above is a real negative rather than a
    // mis-bound queue.
    setup_channel
        .basic_publish(
            ShortString::from("tests.reply_spy"),
            ShortString::from(""),
            BasicPublishOptions::default(),
            b"probe",
            BasicProperties::default(),
        )
        .await
        .expect("probe publish must be accepted")
        .await
        .expect("probe publish confirmation must resolve");

    let mut attempts = 0;
    let probe = loop {
        if let Some(delivery) = setup_channel
            .basic_get("tests.reply_spy.q".into(), BasicGetOptions::default())
            .await
            .unwrap()
        {
            break delivery;
        }
        attempts += 1;
        assert!(
            attempts < 100,
            "the positive-control probe never reached the spy queue after 100 attempts, \
             proving the spy binding was never live"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    assert_eq!(probe.data.as_slice(), b"probe");

    cancel.cancel();
    let _ = worker_handle.await;
}

/// Publish a request straight to `queue` on the default exchange, stamping
/// the AMQP `reply_to` property from the envelope.
///
/// The crate's shared harness helper does not carry `reply_to`, and that is
/// the very property this test needs on the wire: `delivery_to_envelope`
/// rebuilds `BusEnvelope::reply_to` from the AMQP property, not from a
/// header, so a request forged without it would exercise the wrong guard.
async fn publish_request_to_queue(channel: &Channel, queue: &str, envelope: &BusEnvelope) {
    channel
        .confirm_select(ConfirmSelectOptions::default())
        .await
        .expect("confirm select must succeed");

    let mut headers = FieldTable::default();
    for (key, value) in &envelope.headers {
        headers.insert(
            ShortString::from(key.as_str()),
            AMQPValue::LongString(value.as_str().into()),
        );
    }
    let mut properties = BasicProperties::default()
        .with_message_id(envelope.message_id.to_string().into())
        .with_correlation_id(envelope.correlation_id.to_string().into())
        .with_type(envelope.message_type.as_str().into())
        .with_headers(headers);
    if let Some(reply_to) = envelope.reply_to.as_deref() {
        properties = properties.with_reply_to(reply_to.into());
    }

    let confirmation = channel
        .basic_publish(
            ShortString::from(""),
            ShortString::from(queue),
            BasicPublishOptions {
                mandatory: true,
                ..BasicPublishOptions::default()
            },
            &envelope.payload,
            properties,
        )
        .await
        .expect("request publish must be accepted")
        .await
        .expect("request publish confirmation must resolve");
    assert!(
        matches!(confirmation, Confirmation::Ack(None)),
        "the request must be routed to the queue before the test proceeds, got {confirmation:?}"
    );
}

/// The wiring #491 hangs on, proven end to end.
///
/// Every counting decision itself is unit-tested in `hexeract-bus`, but no
/// unit test in this workspace can see `register_request_handler_with_counters`
/// installing a default handle instead of the caller's: the responder would
/// still reject the request, still emit its warning, and the operator's own
/// snapshot would sit at zero forever while the drops kept happening. That
/// is exactly the failure the issue exists to make visible, so it is
/// asserted against a real broker.
///
/// The forged request names `tests.replies` as its `reply_to`: a legitimate
/// application queue, but not the server-named inbox
/// [`hexeract_bus_rabbitmq::RabbitMqReplyPublisher`] confines a reply to, so
/// the destination guard refuses it before `Echo` ever runs.
#[tokio::test]
#[ignore = "requires Docker"]
async fn a_registered_responder_counts_into_the_handle_the_caller_kept() {
    let broker = harness::start_rabbitmq().await;
    let cancel = CancellationToken::new();

    declare_ping_queue(broker.uri(), "tests.ping").await;

    let counters = ResponderCounters::default();
    let responder_transport = Arc::new(RabbitMqTransport::new(broker.uri()).await.unwrap());
    let worker = RabbitMqWorkerBuilder::new(
        RabbitMqConnection::connect_with_config(broker.uri(), &fast_retry_config())
            .await
            .unwrap(),
    )
    .queue("tests.ping")
    .register_request_handler_with_counters::<Ping, _>(
        Echo,
        Arc::clone(&responder_transport),
        counters.clone(),
    )
    .build()
    .unwrap();
    let worker_cancel = cancel.clone();
    let worker_handle = tokio::spawn(async move { worker.run(worker_cancel).await });

    let publisher_connection = RabbitMqConnection::connect(broker.uri()).await.unwrap();
    let publisher_channel = publisher_connection.create_channel().await.unwrap();
    let mut request =
        BusEnvelope::with_reply_to(Uuid::now_v7(), "tests.replies".to_owned(), &Ping { seq: 1 })
            .expect("ping must serialize");
    request.headers.insert(
        REQUEST_ID_HEADER.to_owned(),
        hexeract_core::RequestId::new().to_string(),
    );
    request.headers.insert(
        PROTOCOL_VERSION_HEADER.to_owned(),
        PROTOCOL_VERSION.to_string(),
    );
    request.headers.insert(
        DEADLINE_HEADER.to_owned(),
        Deadline::after(Duration::from_secs(60)).to_string(),
    );
    publish_request_to_queue(&publisher_channel, "tests.ping", &request).await;

    harness::await_condition(
        "the handle the caller kept to see the rejection the responder made",
        || counters.snapshot().invalid_reply_to > 0,
    )
    .await;
    let snapshot = counters.snapshot();
    assert_eq!(snapshot.invalid_reply_to, 1);
    assert_eq!(
        snapshot.invalid_request_id, 0,
        "the request carried a readable identity"
    );
    assert_eq!(
        snapshot.unsupported_protocol_version, 0,
        "the request announced the current protocol version"
    );

    cancel.cancel();
    let _ = worker_handle.await;
}

/// Build the six-header AMQP field a signed reply must carry.
const SECURITY_HEADER_NAMES: [&str; 6] = [
    "x-hexeract-signature",
    "x-hexeract-key-id",
    "x-hexeract-issuer",
    "x-hexeract-audience",
    "x-hexeract-algorithm",
    "x-hexeract-destination",
];

/// Declare a fresh exclusive, auto-delete, server-named queue and return its
/// generated name, the same shape [`hexeract_bus_rabbitmq::RabbitMqReplyPublisher`]
/// confines every reply to.
async fn declare_probe_inbox(channel: &Channel) -> String {
    channel
        .queue_declare(
            "".into(),
            QueueDeclareOptions {
                exclusive: true,
                auto_delete: true,
                durable: false,
                ..QueueDeclareOptions::default()
            },
            FieldTable::default(),
        )
        .await
        .expect("probe inbox declare must succeed")
        .name()
        .as_str()
        .to_owned()
}

/// Publish a bare `Ping` addressed to `queue`, replying to `inbox`, carrying
/// the request id, protocol version and deadline a responder requires before it will
/// dispatch to a handler at all.
fn ping_request(inbox: &str, seq: u64) -> BusEnvelope {
    let mut request = BusEnvelope::with_reply_to(Uuid::now_v7(), inbox.to_owned(), &Ping { seq })
        .expect("ping must serialize");
    request.headers.insert(
        REQUEST_ID_HEADER.to_owned(),
        hexeract_core::RequestId::new().to_string(),
    );
    request.headers.insert(
        PROTOCOL_VERSION_HEADER.to_owned(),
        PROTOCOL_VERSION.to_string(),
    );
    request.headers.insert(
        DEADLINE_HEADER.to_owned(),
        Deadline::after(Duration::from_secs(60)).to_string(),
    );
    request
}

/// Task #444 lot B task 4bis: a responder built over a transport carrying
/// outbound envelope security signs every reply it publishes, exactly as it
/// signs any other publish through that same transport, because
/// `RabbitMqReplyPublisher` shares the transport's security rather than
/// publishing unauthenticated.
///
/// The reply is intercepted straight off an ordinary exclusive queue,
/// bypassing `RequestClient` entirely, so this proves the headers exist on
/// the wire as the broker actually stored them, not merely in a client's own
/// decoded view of them.
#[tokio::test]
#[ignore = "requires Docker"]
async fn a_responder_signs_its_replies() {
    let broker = harness::start_rabbitmq().await;
    let cancel = CancellationToken::new();
    declare_ping_queue(broker.uri(), "tests.ping.signed").await;

    let signing_keys: Arc<dyn SigningKeySource> = Arc::new(
        StaticKeySource::builder()
            .with_signing_key(
                KeyId::new("2026-09").expect("valid key id"),
                SigningKeyHandle::from(SigningKey::from_bytes(&[11; 32])),
            )
            .build(),
    );
    let security = Arc::new(OutboundEnvelopeSecurity::new(
        Issuer::new("tests-responder").expect("valid issuer"),
        Audience::new("tests-caller").expect("valid audience"),
        signing_keys,
    ));
    let responder_transport = Arc::new(
        RabbitMqTransport::new_with_config(
            broker.uri(),
            &RabbitMqTransportConfig::default().with_outbound_envelope_security(security),
        )
        .await
        .unwrap(),
    );
    let worker = RabbitMqWorkerBuilder::new(
        RabbitMqConnection::connect_with_config(broker.uri(), &fast_retry_config())
            .await
            .unwrap(),
    )
    .queue("tests.ping.signed")
    .register_request_handler::<Ping, _>(Echo, Arc::clone(&responder_transport))
    .build()
    .unwrap();
    let worker_cancel = cancel.clone();
    let worker_handle = tokio::spawn(async move { worker.run(worker_cancel).await });

    let publisher_connection = RabbitMqConnection::connect(broker.uri()).await.unwrap();
    let publisher_channel = publisher_connection.create_channel().await.unwrap();
    let inbox = declare_probe_inbox(&publisher_channel).await;

    publish_request_to_queue(
        &publisher_channel,
        "tests.ping.signed",
        &ping_request(&inbox, 9),
    )
    .await;

    let reply = wait_for_request_on(&publisher_channel, &inbox).await;
    let headers = reply
        .properties
        .headers()
        .as_ref()
        .expect("a signed reply must carry headers");
    for name in SECURITY_HEADER_NAMES {
        assert!(
            headers.inner().contains_key(&ShortString::from(name)),
            "missing security header {name} on a signed responder's reply"
        );
    }

    cancel.cancel();
    let _ = worker_handle.await;
}

/// Symmetric to [`a_responder_signs_its_replies`]: a responder built over a
/// transport carrying no outbound envelope security publishes its reply
/// exactly as it always has, with none of the six security headers.
///
/// Without this test, an implementation that unconditionally signed every
/// reply, regardless of the responder's own configuration, would still pass
/// the positive case above: only checking the negative proves signing is
/// conditional on the responder actually carrying a security configuration.
#[tokio::test]
#[ignore = "requires Docker"]
async fn a_responder_without_security_publishes_no_security_header() {
    let broker = harness::start_rabbitmq().await;
    let cancel = CancellationToken::new();
    declare_ping_queue(broker.uri(), "tests.ping.unsigned").await;

    let responder_transport = Arc::new(RabbitMqTransport::new(broker.uri()).await.unwrap());
    let worker = RabbitMqWorkerBuilder::new(
        RabbitMqConnection::connect_with_config(broker.uri(), &fast_retry_config())
            .await
            .unwrap(),
    )
    .queue("tests.ping.unsigned")
    .register_request_handler::<Ping, _>(Echo, Arc::clone(&responder_transport))
    .build()
    .unwrap();
    let worker_cancel = cancel.clone();
    let worker_handle = tokio::spawn(async move { worker.run(worker_cancel).await });

    let publisher_connection = RabbitMqConnection::connect(broker.uri()).await.unwrap();
    let publisher_channel = publisher_connection.create_channel().await.unwrap();
    let inbox = declare_probe_inbox(&publisher_channel).await;

    publish_request_to_queue(
        &publisher_channel,
        "tests.ping.unsigned",
        &ping_request(&inbox, 10),
    )
    .await;

    let reply = wait_for_request_on(&publisher_channel, &inbox).await;
    let headers = reply
        .properties
        .headers()
        .as_ref()
        .expect("the reply must carry headers");
    for name in SECURITY_HEADER_NAMES {
        assert!(
            !headers.inner().contains_key(&ShortString::from(name)),
            "unexpected security header {name} on an unsigned responder's reply"
        );
    }

    cancel.cancel();
    let _ = worker_handle.await;
}

/// Echo handler that records whether its body ever ran, so a test can prove
/// a guard stopped dispatch rather than merely suppressing the reply.
struct RecordingEcho {
    ran: harness::CallCounter,
}

impl RequestHandler<Ping> for RecordingEcho {
    type Error = BusError;

    async fn handle(&self, request: Ping, _ctx: &RequestContext<'_>) -> Result<Pong, BusError> {
        self.ran.record();
        Ok(Pong { seq: request.seq })
    }
}

/// Publish a forged ping request straight to `queue`, carrying a fresh
/// request id, the current protocol version, and an `x-hexeract-deadline`
/// header naming `deadline_millis` (decimal Unix milliseconds).
///
/// Every property but the deadline and the payload is identical between two
/// calls, which is exactly what turns a second call into a positive control:
/// the deadline is then the only variable that can explain a different
/// outcome for otherwise-twin requests on the same queue, through the same
/// channel, to the same worker.
async fn publish_ping_with_deadline(
    channel: &Channel,
    queue: &str,
    envelope: &BusEnvelope,
    deadline_millis: i64,
) {
    let mut headers = FieldTable::default();
    headers.insert(
        ShortString::from(REQUEST_ID_HEADER),
        AMQPValue::LongString(Uuid::now_v7().to_string().into()),
    );
    headers.insert(
        ShortString::from(PROTOCOL_VERSION_HEADER),
        AMQPValue::LongString(PROTOCOL_VERSION.to_string().into()),
    );
    headers.insert(
        ShortString::from(DEADLINE_HEADER),
        AMQPValue::LongString(deadline_millis.to_string().into()),
    );

    channel
        .basic_publish(
            "".into(),
            queue.into(),
            BasicPublishOptions::default(),
            &envelope.payload,
            BasicProperties::default()
                .with_headers(headers)
                .with_message_id(envelope.message_id.to_string().into())
                .with_correlation_id(envelope.correlation_id.to_string().into())
                .with_type(Ping::MESSAGE_TYPE.into())
                .with_reply_to("amq.gen-probe".into()),
        )
        .await
        .expect("publish must succeed");
}

/// Asserting only that the handler never ran cannot tell "the deadline guard
/// refused this" from "this never got that far for some unrelated reason":
/// a regression that classified every deadline as expired, live ones
/// included, would keep such an assertion green while breaking every real
/// caller. This test instead pins WHICH guard acted, through
/// `ResponderCountersSnapshot::expired_deadline`, and pairs the expired
/// request with a positive control: a second request, forged the same way
/// through the same channel onto the same queue for the same worker, whose
/// only difference is a deadline comfortably ahead instead of behind. Only
/// if the control reaches the handler while the first request does not is
/// the deadline provably the cause.
#[tokio::test]
#[ignore = "requires Docker"]
async fn a_request_whose_deadline_expired_in_the_queue_never_reaches_the_handler() {
    let broker = harness::start_rabbitmq().await;
    let cancel = CancellationToken::new();
    let queue = "tests.ping.expired";

    declare_ping_queue(broker.uri(), queue).await;

    let ran = harness::CallCounter::new();
    let counters = ResponderCounters::default();
    let responder_transport = Arc::new(RabbitMqTransport::new(broker.uri()).await.unwrap());
    let worker = RabbitMqWorkerBuilder::new(
        RabbitMqConnection::connect_with_config(broker.uri(), &fast_retry_config())
            .await
            .unwrap(),
    )
    .queue(queue)
    .register_request_handler_with_counters::<Ping, _>(
        RecordingEcho { ran: ran.clone() },
        Arc::clone(&responder_transport),
        counters.clone(),
    )
    .build()
    .unwrap();
    let worker_cancel = cancel.clone();
    let worker_handle = tokio::spawn(async move { worker.run(worker_cancel).await });

    let connection = RabbitMqConnection::connect(broker.uri())
        .await
        .expect("publisher connection must open");
    let channel = connection
        .create_channel()
        .await
        .expect("publisher channel must open");

    let now_millis = i64::try_from(
        SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .expect("clock is after the epoch")
            .as_millis(),
    )
    .expect("representable");

    // The request under test: its deadline elapsed sixty seconds ago.
    let expired_envelope =
        BusEnvelope::new(Uuid::now_v7(), &Ping { seq: 5 }).expect("request encodes");
    publish_ping_with_deadline(&channel, queue, &expired_envelope, now_millis - 60_000).await;

    harness::await_condition("the deadline guard to refuse the expired request", || {
        counters.snapshot().expired_deadline > 0
    })
    .await;
    assert_eq!(
        counters.snapshot().expired_deadline,
        1,
        "exactly the expired request must be counted as refused for an elapsed deadline"
    );
    assert_eq!(
        ran.count(),
        0,
        "a request whose deadline expired in the queue must never reach the handler"
    );

    // Positive control: the same forging, the same queue, the same worker,
    // published on the same channel, but a deadline thirty seconds ahead
    // rather than sixty seconds behind. `ran` is still at zero here, so the
    // control's own call is the first one it can record.
    let live_envelope =
        BusEnvelope::new(Uuid::now_v7(), &Ping { seq: 6 }).expect("request encodes");
    publish_ping_with_deadline(&channel, queue, &live_envelope, now_millis + 30_000).await;

    ran.await_count(1).await;
    assert_eq!(
        counters.snapshot().expired_deadline,
        1,
        "the live control must not itself be counted as an expired deadline"
    );

    cancel.cancel();
    let _ = worker_handle.await;
}

// -------------------------------------------------- unroutable reply, default retry policy

/// Responder that echoes the request's `seq` back, counting every actual
/// execution of its body.
///
/// The count is the whole point of the test below: it distinguishes "the
/// worker retried the delivery" from "the worker retried without ever
/// touching the business handler again", which a green test alone cannot
/// tell apart.
struct CountingEcho {
    calls: Arc<AtomicUsize>,
}
impl RequestHandler<Ping> for CountingEcho {
    type Error = BusError;
    async fn handle(&self, request: Ping, _ctx: &RequestContext<'_>) -> Result<Pong, BusError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(Pong { seq: request.seq })
    }
}

/// Poll `dead_letter_queue` with a bounded number of attempts, so a slow
/// agent gets more wall time rather than a flaky false failure, instead of
/// a fixed sleep.
///
/// The worker declares `dead_letter_queue` itself, lazily, the first time it
/// needs it, so this must never pre-declare it: a fresh channel is opened
/// for every attempt because a `basic_get` against a queue that does not
/// exist yet closes the channel it was issued on, and treating that as
/// "not parked yet" rather than an error is exactly what survives the race
/// with the worker's own declaration.
async fn wait_for_dead_letter(uri: &str, dead_letter_queue: &str) -> bool {
    let connection = RabbitMqConnection::connect(uri)
        .await
        .expect("probe connection must open");
    for _ in 0..100 {
        let channel = connection
            .create_channel()
            .await
            .expect("probe channel must open");
        if let Ok(Some(_)) = channel
            .basic_get(dead_letter_queue.into(), BasicGetOptions::default())
            .await
        {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    false
}

/// Publish a forged ping request straight to `queue`, carrying a fresh
/// request id, the current protocol version, and a `reply_to` naming an
/// `amq.gen-` inbox that was never declared, so the responder's mandatory
/// reply publication is bound to fail with `BusError::Unroutable`.
///
/// Every other property is what a well-formed request carries: the forged
/// `reply_to` is the only defect, and the failure it causes is produced by
/// the broker itself, not injected.
async fn publish_ping_with_unroutable_reply(channel: &Channel, queue: &str, reply_to: &str) {
    let mut headers = FieldTable::default();
    headers.insert(
        ShortString::from(REQUEST_ID_HEADER),
        AMQPValue::LongString(Uuid::now_v7().to_string().into()),
    );
    headers.insert(
        ShortString::from(PROTOCOL_VERSION_HEADER),
        AMQPValue::LongString(PROTOCOL_VERSION.to_string().into()),
    );
    headers.insert(
        ShortString::from(DEADLINE_HEADER),
        AMQPValue::LongString(Deadline::after(Duration::from_secs(60)).to_string().into()),
    );

    let envelope = BusEnvelope::new(Uuid::now_v7(), &Ping { seq: 1 }).expect("request encodes");

    channel
        .basic_publish(
            "".into(),
            queue.into(),
            BasicPublishOptions::default(),
            &envelope.payload,
            BasicProperties::default()
                .with_headers(headers)
                .with_message_id(envelope.message_id.to_string().into())
                .with_correlation_id(envelope.correlation_id.to_string().into())
                .with_type(Ping::MESSAGE_TYPE.into())
                .with_reply_to(reply_to.into()),
        )
        .await
        .expect("publish must succeed");
}

/// Pins how many times the business handler runs when the reply publication
/// can never succeed.
///
/// The failure is real, not injected: a `reply_to` of the form
/// `amq.gen-<uuid>` names no queue at all, so the responder's `mandatory`
/// reply publication comes back `BusError::Unroutable`. `RepliedHandler`
/// translates that into `BusError::ReplyUndeliverable`, which the worker
/// classifies as a permanent delivery failure: the request is never
/// redelivered, it is dead-lettered straight from its first, only attempt.
/// A server-named reply inbox never comes back once gone, so no amount of
/// redelivery could ever make this reply publishable, and the handler must
/// run exactly once for it. The request is never silently acknowledged
/// away, and it still ends up parked rather than lost.
#[tokio::test]
#[ignore = "requires Docker"]
async fn an_unroutable_reply_is_dead_lettered_without_retry() {
    let broker = harness::start_rabbitmq().await;
    let cancel = CancellationToken::new();
    let queue = "tests.ping.unroutable-reply.default";
    let dead_letter_queue = "tests.ping.unroutable-reply.default.parked";

    // Only the consumed queue is pre-declared. `dead_letter_queue` must be
    // left for the worker to declare on its own, durable, the first time it
    // is needed: pre-declaring it here with different arguments would make
    // the worker's own declaration fail with PRECONDITION_FAILED and the
    // whole worker task exit before it ever consumes anything, which looks
    // exactly like the request vanishing, for an entirely unrelated reason.
    declare_ping_queue(broker.uri(), queue).await;

    let calls = Arc::new(AtomicUsize::new(0));
    let responder_transport = Arc::new(RabbitMqTransport::new(broker.uri()).await.unwrap());
    let worker = RabbitMqWorkerBuilder::new(
        RabbitMqConnection::connect_with_config(broker.uri(), &fast_retry_config())
            .await
            .unwrap(),
    )
    .queue(queue)
    .retry_delay(Duration::from_millis(50))
    .dead_letter_routing_key(dead_letter_queue)
    .register_request_handler::<Ping, _>(
        CountingEcho {
            calls: Arc::clone(&calls),
        },
        Arc::clone(&responder_transport),
    )
    .build()
    .unwrap();
    let worker_cancel = cancel.clone();
    let worker_handle = tokio::spawn(async move { worker.run(worker_cancel).await });

    let publish_connection = RabbitMqConnection::connect(broker.uri()).await.unwrap();
    let publish_channel = publish_connection.create_channel().await.unwrap();
    let fake_reply_to = format!("amq.gen-{}", Uuid::now_v7());
    publish_ping_with_unroutable_reply(&publish_channel, queue, &fake_reply_to).await;

    let parked = wait_for_dead_letter(broker.uri(), dead_letter_queue).await;
    assert!(
        parked,
        "a request whose reply can never be published must eventually be dead-lettered, \
         never vanish silently"
    );

    // The handler counts its execution before the reply publication fails,
    // and the worker dead-letters immediately after that single failure, so
    // by the time the request is parked exactly one execution was counted.
    assert_eq!(
        calls.load(Ordering::SeqCst),
        1,
        "an undeliverable reply is a permanent delivery failure: the handler runs exactly once"
    );

    let remaining = publish_channel
        .basic_get(queue.into(), BasicGetOptions::default())
        .await
        .unwrap();
    assert!(
        remaining.is_none(),
        "the consumed queue must be empty once the request has been dead-lettered"
    );

    cancel.cancel();
    let _ = worker_handle.await;
}

/// A healthy call, a forced reconnect while a
/// call is in flight, then a fresh successful call once the client has
/// recovered. At rest, `in_flight` must read `0` and `started` must equal
/// the sum of the eight outcome totals, both read through
/// [`RequestClient::counters`].
#[tokio::test]
#[ignore = "requires Docker"]
async fn counters_rest_correctly_after_a_forced_reconnect_and_a_fresh_successful_call() {
    let broker = harness::start_rabbitmq().await;
    let cancel = CancellationToken::new();

    declare_ping_queue(broker.uri(), "tests.ping").await;

    let responder_transport = Arc::new(RabbitMqTransport::new(broker.uri()).await.unwrap());
    let worker = RabbitMqWorkerBuilder::new(
        RabbitMqConnection::connect_with_config(broker.uri(), &fast_retry_config())
            .await
            .unwrap(),
    )
    .queue("tests.ping")
    .register_request_handler::<Ping, _>(Echo, Arc::clone(&responder_transport))
    .build()
    .unwrap();
    let worker_cancel = cancel.clone();
    let worker_handle = tokio::spawn(async move { worker.run(worker_cancel).await });

    let client = connect_request_client(broker.uri(), Duration::from_secs(10), cancel.clone())
        .await
        .unwrap();

    // A call while the broker is healthy.
    let pong = client
        .request(Ping { seq: 1 })
        .await
        .expect("the first call must succeed while the broker is healthy");
    assert_eq!(pong.seq, 1);

    // Force a reconnect: freeze the broker's process while a second call is
    // in flight, so that call cannot complete, then resume it.
    let mut in_flight_call = Box::pin(client.request(Ping { seq: 2 }));
    broker.pause().await;
    let outcome = tokio::select! {
        result = &mut in_flight_call => Some(result),
        () = tokio::time::sleep(Duration::from_secs(15)) => None,
    };
    broker.unpause().await;
    if outcome.is_none() {
        let _ = in_flight_call.await;
    }

    // A fresh call must eventually succeed once the client has reconnected,
    // without rebuilding it.
    let mut recovered = false;
    for _ in 0..20 {
        if client.request(Ping { seq: 3 }).await.is_ok() {
            recovered = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    assert!(
        recovered,
        "a fresh call must succeed once the client has reconnected"
    );

    let counters = client.counters();
    assert_eq!(
        counters.in_flight, 0,
        "every call must have released its slot at rest"
    );
    let sum = counters.succeeded
        + counters.timed_out
        + counters.remote_failed
        + counters.transport_failed
        + counters.refused
        + counters.publication_unknown
        + counters.invalid_reply
        + counters.cancelled;
    assert_eq!(
        counters.started, sum,
        "at rest, started must equal the sum of the eight outcome totals (started={}, sum={})",
        counters.started, sum
    );
    assert!(
        counters.started >= 3,
        "at least the three calls issued in this test must be counted, got {}",
        counters.started
    );

    cancel.cancel();
    let _ = worker_handle.await;
}

/// Publish a `Ping` to `queue` that is authentically signed but carries no
/// `x-hexeract-deadline` header, replying to `inbox`.
///
/// Raw AMQP, signed with the same signer a publishing transport uses: the
/// transport's own `publish_envelope` refuses protocol headers set from
/// outside the crate, and the client never publishes without a deadline, so
/// neither can produce this request.
async fn publish_signed_ping_without_deadline(
    channel: &Channel,
    queue: &str,
    inbox: &str,
    seq: u64,
) {
    let mut envelope = BusEnvelope::with_reply_to(Uuid::now_v7(), inbox.to_owned(), &Ping { seq })
        .expect("ping must serialize");
    let request_id = Uuid::now_v7();
    envelope
        .headers
        .insert(REQUEST_ID_HEADER.to_owned(), request_id.to_string());
    envelope.headers.insert(
        PROTOCOL_VERSION_HEADER.to_owned(),
        PROTOCOL_VERSION.to_string(),
    );

    let signing_keys: Arc<dyn SigningKeySource> = Arc::new(
        StaticKeySource::builder()
            .with_signing_key(
                KeyId::new("2026-12").expect("valid key id"),
                SigningKeyHandle::from(SigningKey::from_bytes(&[12; 32])),
            )
            .build(),
    );
    let audience = Audience::new("tests-responder").expect("valid audience");
    let security_headers = EnvelopeSigner::new(
        Issuer::new("tests-caller").expect("valid issuer"),
        signing_keys,
    )
    .sign(
        &envelope,
        &SigningContext {
            destination: queue,
            audience: &audience,
        },
    )
    .expect("signing must succeed");

    let mut fields = FieldTable::default();
    fields.insert(
        ShortString::from(REQUEST_ID_HEADER),
        AMQPValue::LongString(request_id.to_string().into()),
    );
    fields.insert(
        ShortString::from(PROTOCOL_VERSION_HEADER),
        AMQPValue::LongString(PROTOCOL_VERSION.to_string().into()),
    );
    for (name, value) in &security_headers {
        fields.insert(ShortString::from(name), AMQPValue::LongString(value.into()));
    }
    let published_at_secs = envelope
        .published_at
        .duration_since(SystemTime::UNIX_EPOCH)
        .expect("after epoch")
        .as_secs();

    harness::publish_with_properties(
        channel,
        queue,
        BasicProperties::default()
            .with_type(Ping::MESSAGE_TYPE.into())
            .with_message_id(envelope.message_id.to_string().into())
            .with_correlation_id(envelope.correlation_id.to_string().into())
            .with_timestamp(published_at_secs)
            .with_reply_to(inbox.into())
            .with_headers(fields),
        &envelope.payload,
    )
    .await;
}

/// A request that is authentically signed but carries no deadline header is
/// refused by a real responder: it gets a `Malformed` error reply, the
/// handler never runs, and the `invalid_deadline` counter advances.
///
/// The request goes through a signing transport's raw `publish_envelope`, not
/// through `RequestClient`, since the client itself never publishes without a
/// deadline.
#[tokio::test]
#[ignore = "requires Docker"]
async fn a_signed_request_without_a_deadline_gets_a_malformed_reply_from_a_real_responder() {
    let broker = harness::start_rabbitmq().await;
    let cancel = CancellationToken::new();
    let queue = "tests.ping.no_deadline";
    declare_ping_queue(broker.uri(), queue).await;

    let ran = harness::CallCounter::new();
    let counters = ResponderCounters::default();
    let responder_transport = Arc::new(RabbitMqTransport::new(broker.uri()).await.unwrap());
    let worker = RabbitMqWorkerBuilder::new(
        RabbitMqConnection::connect_with_config(broker.uri(), &fast_retry_config())
            .await
            .unwrap(),
    )
    .queue(queue)
    .register_request_handler_with_counters::<Ping, _>(
        RecordingEcho { ran: ran.clone() },
        Arc::clone(&responder_transport),
        counters.clone(),
    )
    .build()
    .unwrap();
    let worker_cancel = cancel.clone();
    let worker_handle = tokio::spawn(async move { worker.run(worker_cancel).await });

    let probe_connection = RabbitMqConnection::connect(broker.uri()).await.unwrap();
    let probe_channel = probe_connection.create_channel().await.unwrap();
    let inbox = declare_probe_inbox(&probe_channel).await;

    publish_signed_ping_without_deadline(&probe_channel, queue, &inbox, 21).await;

    let reply = wait_for_request_on(&probe_channel, &inbox).await;
    let payload: RemoteErrorPayload =
        serde_json::from_slice(&reply.data).expect("an error reply must carry a remote error");
    assert_eq!(payload.error_type, RemoteErrorType::Malformed);
    assert_eq!(counters.snapshot().invalid_deadline, 1);
    assert_eq!(
        ran.count(),
        0,
        "a request without a deadline must never reach the handler"
    );

    cancel.cancel();
    let _ = worker_handle.await;
}
