//! The failure matrix of the request and reply surface, proven on a real
//! RabbitMQ broker (issue #442, guarantee 13).
//!
//! Three failure cases were proven only below the wire, with the AMQP layer
//! stubbed out or bypassed:
//!
//! - a reply signed by a key the caller does not know, or for another
//!   audience, must never resolve the call;
//! - a plaintext `amqp://` URI to a host outside loopback must be refused
//!   before any connection reaches the broker;
//! - a request whose AMQP `user-id` disagrees with the verified issuer must be
//!   rejected, and the broker must itself refuse a forged `user-id` from a user
//!   that lacks the `impersonator` tag.
//!
//! What only a real broker can reveal is a wiring gap between the tested layer
//! and the real AMQP path: a property the broker drops, a verification hooked
//! to another path, a field the broker rewrites.
//!
//! Run with `cargo test -p hexeract-bus-rabbitmq --test failure_matrix --
//! --ignored` on a host with Docker available. The remote-address case needs
//! the container's bridge address to be routable from the host, which holds on
//! a Linux Docker daemon.

#![cfg(test)]

use std::sync::Arc;
use std::time::Duration;
use std::time::UNIX_EPOCH;

use ed25519_dalek::SigningKey;
use hexeract_bus::Audience;
use hexeract_bus::BusEnvelope;
use hexeract_bus::BusError;
use hexeract_bus::DEADLINE_HEADER;
use hexeract_bus::Deadline;
use hexeract_bus::EnvelopeSecurityConfig;
use hexeract_bus::EnvelopeSigner;
use hexeract_bus::Issuer;
use hexeract_bus::KeyId;
use hexeract_bus::Message;
use hexeract_bus::PROTOCOL_VERSION;
use hexeract_bus::PROTOCOL_VERSION_HEADER;
use hexeract_bus::REQUEST_ID_HEADER;
use hexeract_bus::Request;
use hexeract_bus::RequestContext;
use hexeract_bus::RequestError;
use hexeract_bus::RequestHandler;
use hexeract_bus::SecurityHeaders;
use hexeract_bus::SigningContext;
use hexeract_bus::SigningKeyHandle;
use hexeract_bus::SigningKeySource;
use hexeract_bus::StaticKeySource;
use hexeract_bus::VerificationKey;
use hexeract_bus::VerificationKeySource;
use hexeract_bus_rabbitmq::InboundEnvelopeSecurity;
use hexeract_bus_rabbitmq::OutboundEnvelopeSecurity;
use hexeract_bus_rabbitmq::RabbitMqConnection;
use hexeract_bus_rabbitmq::RabbitMqConnectionConfig;
use hexeract_bus_rabbitmq::RabbitMqRequestClientConfig;
use hexeract_bus_rabbitmq::RabbitMqTransport;
use hexeract_bus_rabbitmq::RabbitMqTransportConfig;
use hexeract_bus_rabbitmq::RabbitMqWorkerBuilder;
use hexeract_bus_rabbitmq::connect_request_client;
use hexeract_bus_rabbitmq::connect_request_client_with_config;
use lapin::BasicProperties;
use lapin::Connection;
use lapin::ConnectionProperties;
use lapin::options::BasicGetOptions;
use lapin::options::BasicPublishOptions;
use lapin::options::ConfirmSelectOptions;
use lapin::options::QueueDeclareOptions;
use lapin::types::AMQPValue;
use lapin::types::FieldTable;
use lapin::types::ShortString;
use serde::Deserialize;
use serde::Serialize;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

mod harness;

#[derive(Debug, Serialize, Deserialize)]
struct Ping {
    seq: u64,
}

impl Message for Ping {
    const MESSAGE_TYPE: &'static str = "failure-matrix.ping";
}

impl Request for Ping {
    type Reply = Pong;
}

#[derive(Debug, Serialize, Deserialize)]
struct Pong {
    seq: u64,
}

impl Message for Pong {
    const MESSAGE_TYPE: &'static str = "failure-matrix.pong";
}

/// Responder that echoes the request's `seq` and counts each execution of its
/// body, so a test can tell a handler that never ran from one that did.
struct CountingEcho {
    executions: harness::CallCounter,
}

impl RequestHandler<Ping> for CountingEcho {
    type Error = BusError;

    async fn handle(&self, request: Ping, _ctx: &RequestContext<'_>) -> Result<Pong, BusError> {
        self.executions.record();
        Ok(Pong { seq: request.seq })
    }
}

/// Declare a durable queue on `uri`, so a consumer or a publisher finds it.
async fn declare_queue(uri: &str, name: &str) {
    let connection = Connection::connect(uri, ConnectionProperties::default())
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
                ..QueueDeclareOptions::default()
            },
            FieldTable::default(),
        )
        .await
        .expect("queue declare must succeed");
}

// -------------------------------------------------- case 1: forged replies

const CALLER_AUDIENCE: &str = "failure-matrix-caller";
const RESPONDER_ISSUER: &str = "failure-matrix-responder";
const KNOWN_KEY_ID: &str = "2026-09";
const KNOWN_KEY_SEED: u8 = 21;

/// How long a caller waits for a reply that is never going to resolve it.
///
/// The verdict does not depend on this value: a correct client times out
/// whatever it is, and a faulty one resolves long before. It only has to be
/// longer than a healthy round trip, so the refused reply is counted before the
/// call ends.
const FORGED_REPLY_CALL_TIMEOUT: Duration = Duration::from_secs(8);

/// Run a responder that signs its replies with `reply_key_seed` under
/// `reply_key_id`, for `reply_audience`, against a caller that only trusts
/// [`KNOWN_KEY_ID`] with [`KNOWN_KEY_SEED`] for [`CALLER_AUDIENCE`], and
/// assert the call times out with its refused reply counted and its slot freed.
async fn assert_a_forged_reply_never_resolves_the_call(
    reply_key_id: &str,
    reply_key_seed: u8,
    reply_audience: &str,
) {
    let broker = harness::start_rabbitmq().await;
    let cancel = CancellationToken::new();
    declare_queue(broker.uri(), Ping::MESSAGE_TYPE).await;

    let responder_issuer = Issuer::new(RESPONDER_ISSUER).expect("valid issuer");
    let responder_signing_keys: Arc<dyn SigningKeySource> = Arc::new(
        StaticKeySource::builder()
            .with_signing_key(
                KeyId::new(reply_key_id).expect("valid key id"),
                SigningKeyHandle::from(SigningKey::from_bytes(&[reply_key_seed; 32])),
            )
            .build(),
    );
    let outbound = Arc::new(OutboundEnvelopeSecurity::new(
        responder_issuer.clone(),
        Audience::new(reply_audience).expect("valid audience"),
        responder_signing_keys,
    ));
    let responder_transport = Arc::new(
        RabbitMqTransport::new_with_config(
            broker.uri(),
            &RabbitMqTransportConfig::default().with_outbound_envelope_security(outbound),
        )
        .await
        .expect("responder transport must connect"),
    );
    let executions = harness::CallCounter::new();
    let worker =
        RabbitMqWorkerBuilder::new(RabbitMqConnection::connect(broker.uri()).await.unwrap())
            .queue(Ping::MESSAGE_TYPE)
            .register_request_handler::<Ping, _>(
                CountingEcho {
                    executions: executions.clone(),
                },
                Arc::clone(&responder_transport),
            )
            .build()
            .unwrap();
    let worker_cancel = cancel.clone();
    let worker_handle = tokio::spawn(async move { worker.run(worker_cancel).await });

    let caller_keys: Arc<dyn VerificationKeySource> = Arc::new(
        StaticKeySource::builder()
            .with_verification_key(
                responder_issuer,
                KeyId::new(KNOWN_KEY_ID).expect("valid key id"),
                VerificationKey::try_from(
                    SigningKey::from_bytes(&[KNOWN_KEY_SEED; 32]).verifying_key(),
                )
                .expect("test key is a valid verification key"),
            )
            .build(),
    );
    let caller_security = Arc::new(InboundEnvelopeSecurity::new(
        caller_keys,
        EnvelopeSecurityConfig::new(Audience::new(CALLER_AUDIENCE).expect("valid audience")),
    ));
    let client = connect_request_client_with_config(
        broker.uri(),
        FORGED_REPLY_CALL_TIMEOUT,
        cancel.clone(),
        RabbitMqRequestClientConfig::default().with_envelope_security(caller_security),
    )
    .await
    .expect("the request client must connect");

    let outcome = client.request(Ping { seq: 1 }).await;

    // The responder ran, so the reply the caller refused was really published:
    // a timeout with a handler that never ran would prove nothing.
    executions.await_count(1).await;
    match outcome {
        Err(RequestError::Timeout {
            rejected_deliveries,
            ..
        }) => assert!(
            rejected_deliveries >= 1,
            "the call must record the reply it refused, saw {rejected_deliveries}"
        ),
        other => panic!("a forged reply must end the call in a timeout, got {other:?}"),
    }
    let counters = client.counters();
    assert_eq!(
        counters.replies.unauthenticated, 1,
        "the forged reply must be counted as refused by the transport"
    );
    assert_eq!(counters.succeeded, 0, "no call may have succeeded");
    assert_eq!(
        counters.timed_out, 1,
        "the call must be counted as timed out"
    );
    assert_eq!(
        counters.in_flight, 0,
        "the correlation registry must be back to zero once the call has ended"
    );

    cancel.cancel();
    let _ = worker_handle.await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires Docker"]
async fn a_reply_signed_by_an_unknown_key_never_resolves_the_call() {
    assert_a_forged_reply_never_resolves_the_call("2026-10", 22, CALLER_AUDIENCE).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires Docker"]
async fn a_reply_signed_for_another_audience_never_resolves_the_call() {
    assert_a_forged_reply_never_resolves_the_call(
        KNOWN_KEY_ID,
        KNOWN_KEY_SEED,
        "failure-matrix-another-caller",
    )
    .await;
}

// -------------------------------------------------- case 2: remote plaintext

/// The connections the broker currently holds, one per line, read from the
/// broker itself rather than from anything the client reports.
async fn broker_connections(broker: &harness::RunningBroker) -> String {
    broker
        .rabbitmqctl(&["list_connections", "--silent", "user", "peer_host"])
        .await
        .trim()
        .to_owned()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires Docker"]
async fn a_plaintext_uri_to_a_remote_host_is_refused_before_any_connection_reaches_the_broker() {
    let broker = harness::start_rabbitmq().await;
    let remote_address = broker.bridge_ip_address().await;
    assert!(
        !remote_address.is_loopback(),
        "the scenario needs a broker address outside loopback, got {remote_address}"
    );
    let uri = format!("amqp://guest:guest@{remote_address}:5672/%2f");
    assert_eq!(
        broker_connections(&broker).await,
        "",
        "the broker must start with no connection"
    );

    let error = RabbitMqConnection::connect(&uri)
        .await
        .expect_err("plaintext to a remote host must be refused without an opt-in");
    assert_eq!(
        error.is_retryable_connection(),
        Some(false),
        "a cleartext refusal is a configuration fault, so it must be permanent: {error}"
    );
    let client_error =
        connect_request_client(&uri, Duration::from_secs(5), CancellationToken::new())
            .await
            .err()
            .expect("the request client must refuse the same URI");
    assert_eq!(client_error.is_retryable_connection(), Some(false));

    assert_eq!(
        broker_connections(&broker).await,
        "",
        "no connection may have reached the broker: the refusal must come before the socket"
    );

    let opted_in = RabbitMqConnectionConfig::default().allow_insecure_plaintext_transport();
    let connection = RabbitMqConnection::connect_with_config(&uri, &opted_in)
        .await
        .expect("the same address must be reachable once plaintext is explicitly allowed");
    let channel = connection
        .create_channel()
        .await
        .expect("the opted-in connection must be usable");
    drop(channel);
    assert_ne!(
        broker_connections(&broker).await,
        "",
        "the broker must see the opted-in connection, which proves the address was reachable"
    );
}

// -------------------------------------------------- case 3: user-id

const IMPERSONATOR_USER: &str = "impersonator-user";
const IMPERSONATOR_PASSWORD: &str = "impersonator-password";
const PLAIN_USER: &str = "plain-user";
const PLAIN_PASSWORD: &str = "plain-password";
const VERIFIED_ISSUER: &str = "billing-service";
const REQUEST_AUDIENCE: &str = "ledger-service";
const REQUEST_KEY_ID: &str = "2026-09";
const REQUEST_KEY_SEED: u8 = 7;

/// Create a broker user with full permissions on the default virtual host,
/// and `tags` when given.
async fn add_broker_user(
    broker: &harness::RunningBroker,
    name: &str,
    password: &str,
    tags: Option<&str>,
) {
    broker.rabbitmqctl(&["add_user", name, password]).await;
    if let Some(tags) = tags {
        broker.rabbitmqctl(&["set_user_tags", name, tags]).await;
    }
    broker
        .rabbitmqctl(&["set_permissions", "-p", "/", name, ".*", ".*", ".*"])
        .await;
}

async fn connect_as(broker: &harness::RunningBroker, user: &str, password: &str) -> Connection {
    let uri = format!(
        "amqp://{user}:{password}@{}:{}/%2f",
        broker.host(),
        broker.port()
    );
    Connection::connect(&uri, ConnectionProperties::default())
        .await
        .expect("the broker user must be able to connect")
}

/// Properties of a request to `queue`, signed as [`VERIFIED_ISSUER`] for
/// `queue`, carrying `user_id` as the AMQP `user-id` when given.
///
/// The signature is genuine: only the `user-id` can disagree with the verified
/// issuer, so a rejection can only come from that comparison.
fn signed_request_properties(
    queue: &str,
    reply_to: &str,
    user_id: Option<&str>,
) -> (BasicProperties, Vec<u8>, Uuid) {
    let mut envelope =
        BusEnvelope::with_reply_to(Uuid::now_v7(), reply_to.to_owned(), &Ping { seq: 1 })
            .expect("request encodes");
    let request_id = Uuid::now_v7();
    envelope
        .headers
        .insert(REQUEST_ID_HEADER.to_owned(), request_id.to_string());
    envelope.headers.insert(
        PROTOCOL_VERSION_HEADER.to_owned(),
        PROTOCOL_VERSION.to_string(),
    );
    let deadline = Deadline::after(Duration::from_secs(60)).to_string();
    envelope
        .headers
        .insert(DEADLINE_HEADER.to_owned(), deadline.clone());

    let keys: Arc<dyn SigningKeySource> = Arc::new(
        StaticKeySource::builder()
            .with_signing_key(
                KeyId::new(REQUEST_KEY_ID).expect("valid key id"),
                SigningKeyHandle::from(SigningKey::from_bytes(&[REQUEST_KEY_SEED; 32])),
            )
            .build(),
    );
    let audience = Audience::new(REQUEST_AUDIENCE).expect("valid audience");
    let security_headers: SecurityHeaders =
        EnvelopeSigner::new(Issuer::new(VERIFIED_ISSUER).expect("valid issuer"), keys)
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
    fields.insert(
        ShortString::from(DEADLINE_HEADER),
        AMQPValue::LongString(deadline.into()),
    );
    for (name, value) in &security_headers {
        fields.insert(ShortString::from(name), AMQPValue::LongString(value.into()));
    }
    let published_at_secs = envelope
        .published_at
        .duration_since(UNIX_EPOCH)
        .expect("after epoch")
        .as_secs();
    let mut properties = BasicProperties::default()
        .with_type(Ping::MESSAGE_TYPE.into())
        .with_message_id(envelope.message_id.to_string().into())
        .with_correlation_id(envelope.correlation_id.to_string().into())
        .with_timestamp(published_at_secs)
        .with_reply_to(reply_to.into())
        .with_headers(fields);
    if let Some(user_id) = user_id {
        properties = properties.with_user_id(user_id.into());
    }
    (properties, envelope.payload.clone(), envelope.message_id)
}

/// Poll `dead_letter_queue` until a message is parked there, and return its
/// `message-id`.
///
/// A fresh channel per attempt: the worker declares its dead-letter queue as it
/// starts, so a probe that arrives first is refused and the refusal closes the
/// channel that asked. The polling grain is not what decides the verdict; the
/// bound is [`harness::PROGRESS_TIMEOUT`].
async fn parked_message_id(uri: &str, dead_letter_queue: &str) -> String {
    let probe = Connection::connect(uri, ConnectionProperties::default())
        .await
        .expect("probe connection must open");
    let wait = async {
        loop {
            let channel = probe
                .create_channel()
                .await
                .expect("probe channel must open");
            if let Ok(Some(parked)) = channel
                .basic_get(dead_letter_queue.into(), BasicGetOptions::default())
                .await
            {
                return parked
                    .delivery
                    .properties
                    .message_id()
                    .as_ref()
                    .map(ShortString::to_string)
                    .unwrap_or_default();
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    };
    tokio::time::timeout(harness::PROGRESS_TIMEOUT, wait)
        .await
        .expect("a rejected request must be parked on the dead-letter queue")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires Docker"]
async fn a_request_whose_user_id_disagrees_with_its_issuer_is_rejected_on_a_real_broker() {
    let broker = harness::start_rabbitmq().await;
    let queue = "failure-matrix.user-id.requests";
    let dead_letter_queue = "failure-matrix.user-id.parked";
    declare_queue(broker.uri(), queue).await;
    // A reply destination must be a server-named inbox, so the replies of the
    // control request are routable. The connection stays open for the test.
    let inbox_connection = Connection::connect(broker.uri(), ConnectionProperties::default())
        .await
        .expect("inbox connection must open");
    let inbox_channel = inbox_connection
        .create_channel()
        .await
        .expect("inbox channel must open");
    let reply_queue = inbox_channel
        .queue_declare(
            "".into(),
            QueueDeclareOptions {
                exclusive: true,
                ..QueueDeclareOptions::default()
            },
            FieldTable::default(),
        )
        .await
        .expect("server-named inbox must be declared")
        .name()
        .as_str()
        .to_owned();
    let reply_queue = reply_queue.as_str();
    add_broker_user(
        &broker,
        IMPERSONATOR_USER,
        IMPERSONATOR_PASSWORD,
        Some("impersonator"),
    )
    .await;

    let inbound = {
        let keys: Arc<dyn VerificationKeySource> = Arc::new(
            StaticKeySource::builder()
                .with_verification_key(
                    Issuer::new(VERIFIED_ISSUER).expect("valid issuer"),
                    KeyId::new(REQUEST_KEY_ID).expect("valid key id"),
                    VerificationKey::try_from(
                        SigningKey::from_bytes(&[REQUEST_KEY_SEED; 32]).verifying_key(),
                    )
                    .expect("test key is a valid verification key"),
                )
                .build(),
        );
        Arc::new(InboundEnvelopeSecurity::new(
            keys,
            EnvelopeSecurityConfig::new(Audience::new(REQUEST_AUDIENCE).expect("valid audience")),
        ))
    };
    let responder_transport = Arc::new(
        RabbitMqTransport::new(broker.uri())
            .await
            .expect("responder transport must connect"),
    );
    let executions = harness::CallCounter::new();
    let worker =
        RabbitMqWorkerBuilder::new(RabbitMqConnection::connect(broker.uri()).await.unwrap())
            .queue(queue)
            .dead_letter_routing_key(dead_letter_queue)
            .envelope_security(inbound)
            .max_attempts(1)
            .register_request_handler::<Ping, _>(
                CountingEcho {
                    executions: executions.clone(),
                },
                Arc::clone(&responder_transport),
            )
            .build()
            .unwrap();
    let cancel = CancellationToken::new();
    let worker_cancel = cancel.clone();
    let worker_handle = tokio::spawn(async move { worker.run(worker_cancel).await });

    let impersonator = connect_as(&broker, IMPERSONATOR_USER, IMPERSONATOR_PASSWORD).await;
    let channel = impersonator
        .create_channel()
        .await
        .expect("impersonator channel must open");

    // The forgery: a genuine signature by the verified issuer, published by a
    // broker user the `impersonator` tag lets claim another user-id.
    let (forged_properties, forged_payload, forged_message_id) =
        signed_request_properties(queue, reply_queue, Some("someone-else"));
    harness::publish_with_properties(&channel, queue, forged_properties, &forged_payload).await;

    let parked = parked_message_id(broker.uri(), dead_letter_queue).await;
    assert_eq!(
        parked,
        forged_message_id.to_string(),
        "the rejected request must be the forged one"
    );

    // Positive control, published after the forgery on the same queue: the
    // worker has by now passed the forgery, so a handler that never ran for it
    // is a verdict, not a worker that has not looked yet. The control carries
    // the user-id of the verified issuer, which the tagged user may also set.
    let (control_properties, control_payload, _) =
        signed_request_properties(queue, reply_queue, Some(VERIFIED_ISSUER));
    harness::publish_with_properties(&channel, queue, control_properties, &control_payload).await;
    executions.await_count(1).await;
    assert_eq!(
        executions.count(),
        1,
        "only the request whose user-id matches its issuer may reach the handler"
    );

    cancel.cancel();
    let _ = worker_handle.await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires Docker"]
async fn a_user_id_forged_without_the_impersonator_tag_is_refused_by_the_broker() {
    let broker = harness::start_rabbitmq().await;
    let queue = "failure-matrix.user-id.untagged";
    declare_queue(broker.uri(), queue).await;
    add_broker_user(&broker, PLAIN_USER, PLAIN_PASSWORD, None).await;

    let connection = connect_as(&broker, PLAIN_USER, PLAIN_PASSWORD).await;

    // Control first: the same user publishing under its own name succeeds, so
    // the refusal below is about the forged user-id and nothing else.
    let honest_channel = connection
        .create_channel()
        .await
        .expect("channel must open");
    honest_channel
        .confirm_select(ConfirmSelectOptions::default())
        .await
        .expect("confirm mode must start");
    let (honest_properties, honest_payload, _) =
        signed_request_properties(queue, queue, Some(PLAIN_USER));
    let honest_confirmation = honest_channel
        .basic_publish(
            ShortString::from(""),
            ShortString::from(queue),
            BasicPublishOptions::default(),
            &honest_payload,
            honest_properties,
        )
        .await
        .expect("the honest publish must be accepted by the channel");
    tokio::time::timeout(harness::PROGRESS_TIMEOUT, honest_confirmation)
        .await
        .expect("the honest publish must be confirmed")
        .expect("a publish under the user's own name must be accepted");

    let forging_channel = connection
        .create_channel()
        .await
        .expect("channel must open");
    forging_channel
        .confirm_select(ConfirmSelectOptions::default())
        .await
        .expect("confirm mode must start");
    let (forged_properties, forged_payload, _) =
        signed_request_properties(queue, queue, Some(VERIFIED_ISSUER));
    let forged_outcome = forging_channel
        .basic_publish(
            ShortString::from(""),
            ShortString::from(queue),
            BasicPublishOptions::default(),
            &forged_payload,
            forged_properties,
        )
        .await;
    let refused = match forged_outcome {
        Err(_) => true,
        Ok(confirmation) => tokio::time::timeout(harness::PROGRESS_TIMEOUT, confirmation)
            .await
            .expect("the broker must settle the forged publish")
            .is_err(),
    };
    assert!(
        refused,
        "the broker must refuse a user-id that is not the publisher's own"
    );
    harness::await_condition("the broker to close the forging channel", || {
        !forging_channel.status().connected()
    })
    .await;

    // Only the honest message reached the queue.
    let probe = Connection::connect(broker.uri(), ConnectionProperties::default())
        .await
        .expect("probe connection must open");
    let probe_channel = probe
        .create_channel()
        .await
        .expect("probe channel must open");
    let first = probe_channel
        .basic_get(queue.into(), BasicGetOptions::default())
        .await
        .expect("basic_get must succeed");
    assert!(first.is_some(), "the honest message must be queued");
    let second = probe_channel
        .basic_get(queue.into(), BasicGetOptions::default())
        .await
        .expect("basic_get must succeed");
    assert!(
        second.is_none(),
        "the forged message must never have been queued"
    );
}
