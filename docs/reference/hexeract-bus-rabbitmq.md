# `hexeract-bus-rabbitmq` API reference

RabbitMQ backend for the bus, powered by `lapin`. Implements the [`Transport`](hexeract-bus.md) trait and ships a consumer worker, a channel pool, a typed connection wrapper and topology helpers.

The full rustdoc lives at <https://docs.rs/hexeract-bus-rabbitmq>.

## Public surface

### Connection

| Item | Role |
| --- | --- |
| `RabbitMqConnection::connect(uri)` | Connect with the default configuration (which refuses a cleartext `amqp://` to a host outside loopback, see [Transport policy](#transport-policy)), retrying transient failures with bounded exponential backoff. Logs each failure at `warn`. Returns `BusError::Connection` once the attempts are spent. |
| `RabbitMqConnection::connect_with_config(uri, config)` | Connect with a `RabbitMqConnectionConfig`: TLS settings (private CA, client certificate) and retry settings, kept for every attempt. |
| `RabbitMqConnectionConfig::with_retry_attempts(n)` | Number of connection attempts (default `DEFAULT_RETRY_ATTEMPTS`). Zero counts as one; `1` makes a single attempt. |
| `RabbitMqConnectionConfig::with_retry_base_delay(delay)` | Delay before the second attempt, doubled on each retry (default `DEFAULT_RETRY_BASE_DELAY`). |
| `RabbitMqConnection::create_channel()` | Open a fresh AMQP channel. |
| `RabbitMqConnection::with_channel(|ch| async { ... })` | Open a short-lived channel, hand it to the closure, drop on return. Used by every topology helper. |
| `RabbitMqConnectionConfig::allow_insecure_plaintext_transport()` | Lift the cleartext refusals described under [Transport policy](#transport-policy). |
| `DEFAULT_RETRY_ATTEMPTS = 5`, `DEFAULT_RETRY_BASE_DELAY = 250 ms` | Defaults of `RabbitMqConnectionConfig`, hence of every connect path of the crate. |
| `redact_uri(uri)` | Render a connection URI safe to log: `scheme://***@host[:port][/vhost]`, dropping the user and password, or `<redacted AMQP URI>` when the host cannot be isolated. It is scheme-agnostic and never echoes a password. |

### Transport policy

Every connect path of the crate (`RabbitMqConnection::connect`, `connect_with_config`, `RabbitMqTransport::new` and `new_with_config`, `connect_request_client`, a worker's connection) applies the same policy before any socket opens. Two configurations are refused with a permanent (non-retryable) `BusError::Connection`:

- an `amqp://` URI to a host outside loopback, because the AMQP handshake carries the broker password in cleartext;
- TLS material (private CA, client identity) paired with an `amqp://` URI, which would be discarded and leave the session in cleartext.

`amqps://` is always accepted, and `amqp://` to loopback is accepted when no TLS material is configured. `RabbitMqConnectionConfig::allow_insecure_plaintext_transport()` lifts both refusals; use it for a test harness or a broker that has no TLS listener yet, never as a default. The CLI exposes the same opt-out as `--insecure-plaintext` (see [CLI](cli.md#hexeract-bus)).

### TLS with a private CA or mTLS

Use an `amqps://` URI to select TLS. The default connection configuration uses
the platform trust store. For a broker using an internal CA, build a
`RabbitMqConnectionConfig` with the re-exported TLS types; adding a client
identity enables mutual TLS when the broker requires it.

```rust,no_run
use hexeract_bus_rabbitmq::{
    OwnedIdentity, OwnedTLSConfig, RabbitMqConnectionConfig, RabbitMqTransport,
    RabbitMqTransportConfig,
};

# async fn connect() -> Result<(), Box<dyn std::error::Error>> {
let tls_config = OwnedTLSConfig {
    cert_chain: Some(std::fs::read_to_string("/run/secrets/rabbitmq-ca.pem")?),
    identity: Some(OwnedIdentity::PKCS12 {
        der: std::fs::read("/run/secrets/rabbitmq-client.p12")?,
        password: std::env::var("RABBITMQ_CLIENT_CERT_PASSWORD")?,
    }),
};
let connection_config = RabbitMqConnectionConfig::default().with_tls_config(tls_config);

let transport = RabbitMqTransport::new_with_config(
    "amqps://rabbitmq.internal:5671/%2f",
    &RabbitMqTransportConfig::default().with_connection_config(connection_config),
)
.await?;
# drop(transport);
# Ok(())
# }
```

Load certificate material through the application's secret-management system;
do not place private keys or PKCS#12 passwords in source control. The same
`connection_config` is accepted by `RabbitMqTransportConfig::with_connection_config`
and `RabbitMqRequestClientConfig::with_connection_config`, the latter applying
it to both the publisher and reply-inbox connections.

#### Prerequisite: one rustls crypto provider

TLS goes through `rustls`, which refuses to choose a cryptographic provider on
its own when its crate features name more than one. It does not return an
error in that case: it **panics inside lapin's io loop at the first
handshake**, and the failure reaches the caller as an ordinary retryable
connection error, so a supervisor will retry it forever.

The dependency graph of this crate alone resolves `aws-lc-rs` and nothing
else, so `amqps://` works with no action required. The ambiguity appears when
the final binary pulls a second provider, which is common: an HTTP client on
`ring`, a database driver on a different provider, or `testcontainers` in a
test binary. Whenever that happens, select one explicitly, once, before the
first connection:

```rust,ignore
rustls::crypto::aws_lc_rs::default_provider()
    .install_default()
    .expect("the crypto provider must be selected once, before any TLS use");
```

The choice belongs to the binary, never to a library, which is why this crate
installs nothing on your behalf. `cargo tree -i ring` and
`cargo tree -i aws-lc-rs` tell you whether your build is ambiguous.

A private CA is an **additional** trust anchor, not a replacement: it is
appended to the platform trust store, so a certificate issued by any publicly
trusted authority for the broker hostname stays acceptable. Supplying an
internal CA therefore widens what is accepted rather than pinning trust to your
own authority, and lapin exposes no way to restrict verification further.
Treat broker authentication as resting on mutual TLS and on the credentials in
the URI, not on the private CA alone.

TLS material only takes effect on an `amqps://` URI. Pairing it with a
plaintext `amqp://` URI is refused with a permanent connection error rather
than silently ignored, so a mis-templated scheme cannot downgrade a session to
cleartext while the deployment believes it runs mutual TLS. A test harness that
deliberately reuses one configuration across both transports opts out with
`RabbitMqConnectionConfig::allow_insecure_plaintext_transport`, which also lifts
the refusal of a plaintext `amqp://` to a host outside loopback (see
[Transport policy](#transport-policy)).

A rejected certificate (unknown authority, hostname outside the SAN, expired
certificate, refused client certificate) is classified as a permanent
connection failure, so a supervisor stops instead of rebuilding the connection
against a trust chain that can never succeed. The failure is named in the
error's source and in the `failure` field of the `warn` log line, which
distinguishes a certificate fault from an unreachable broker without ever
rendering the credential-bearing URI.

### Channel pool

| Item | Role |
| --- | --- |
| `ChannelPool::new(connection, max_size)` | Build a per-publisher bounded cache. Channels are opened with publisher confirms enabled. |
| `ChannelPool::without_confirms()` | Opt out of `confirm_select` on freshly opened channels. Call before the first `acquire()`: confirm mode is sticky per channel. |
| `ChannelPool::acquire()` | Return a `PooledChannel<'_>` RAII guard that releases the channel on drop. |
| `DEFAULT_POOL_MAX_SIZE = 8` | Default capacity. |

### Transport

| Item | Role |
| --- | --- |
| `RabbitMqTransport::new(uri)` | Connect with retry and target the AMQP default exchange. |
| `RabbitMqTransport::new_with_config(uri, &RabbitMqTransportConfig)` | Connect with every setting of the config: retry and TLS, exchange, publish mode, metadata limits, envelope signing. |
| `RabbitMqTransportConfig::with_connection_config(config)` | TLS and retry settings of the connection the transport opens. |
| `RabbitMqTransportConfig::with_exchange(exchange)` | Declare a typed `Exchange` at connection time and publish to it. |
| `RabbitMqTransportConfig::fire_and_forget()` | Publish without publisher confirm and without the `mandatory` flag: `Ok` no longer proves delivery. Messages stay persistent. |
| `RabbitMqTransportConfig::with_metadata_limits(limits)` | Bound the metadata every publish may carry. Validation runs before a channel is acquired, so a rejected envelope never reaches the broker. |
| `RabbitMqTransportConfig::with_outbound_envelope_security(security)` | Sign every envelope the transport publishes. |
| Implements `Transport` from `hexeract-bus` (three publish methods). | Mints `BusEnvelope`, encodes JSON, sends through `lapin::Channel::basic_publish` with `mandatory` set, awaits the publisher confirm. An unroutable routing key surfaces as `BusError::Unroutable` instead of silently dropping the message. |

AMQP `BasicProperties` set on every publish: `message_id`, `correlation_id`, `content_type = "application/json"`, `type = MESSAGE_TYPE`, `delivery_mode = 2` (persistent), `timestamp` (the envelope's `published_at` in epoch seconds), optional `reply_to`, free-form `headers` (each as `LongString`).

### Metadata limits

AMQP metadata is untrusted input the payload cap does not cover: a message well
under `max_payload_bytes` can still carry a large field table, and `lapin` has
already decoded it by the time Hexeract sees it. `AmqpMetadataLimits` bounds the
work that happens after that decode, in both directions.

| Limit | Default | Meaning |
| --- | ---: | --- |
| `max_headers` | 64 | Maximum top-level AMQP header entries |
| `max_key_bytes` | 128 | Maximum UTF-8 byte length of one field-table key |
| `max_value_bytes` | 8 KiB | Maximum measured size of one top-level value |
| `max_total_bytes` | 32 KiB | Maximum sum of all measured keys and values |

Every dimension is a byte length, never a count of Unicode scalars. Input
sitting exactly on a limit is accepted, a one-byte overflow is rejected, and
zero is a valid deny-all value. The constants are exported as
`DEFAULT_MAX_HEADERS`, `DEFAULT_MAX_HEADER_KEY_BYTES`,
`DEFAULT_MAX_HEADER_VALUE_BYTES` and `DEFAULT_MAX_METADATA_BYTES`.

The framework's own `x-hexeract-*` protocol headers count toward the same
budget as application headers, so an application that fills its header budget
fails its own publish rather than silently dropping protocol metadata. The
defaults leave ample room for trace context, tenancy metadata, the RPC wire
fields, the worker `x-hexeract-retry-attempt` header and RabbitMQ's normal `x-death` history.

Inbound accounting measures the whole decoded value, including nested arrays
and tables, walked iteratively so attacker-controlled nesting cannot consume
the call stack. Values that are not valid UTF-8 long strings are measured but
never copied into a `BusEnvelope`, which carries string metadata only; an
invalid UTF-8 long string is rejected rather than silently dropped.

Configure the same value at each owner:

```rust,ignore
let transport = RabbitMqTransport::new_with_config(
    uri,
    &RabbitMqTransportConfig::default().with_metadata_limits(AmqpMetadataLimits {
        max_headers: 16,
        ..AmqpMetadataLimits::default()
    }),
)
.await?;

let worker = RabbitMqWorkerBuilder::new(connection)
    .queue("orders.work")
    .metadata_limits(AmqpMetadataLimits {
        max_total_bytes: 8 * 1024,
        ..AmqpMetadataLimits::default()
    })
    .build()?;

let config = RabbitMqRequestClientConfig::default().with_metadata_limits(AmqpMetadataLimits {
    max_headers: 16,
    ..AmqpMetadataLimits::default()
});
```

The request-client setting reaches the publisher transport and every reply
inbox the supervisor runs, including those rebuilt after a reconnect: a reply
path left on weaker limits than the worker would be a complete bypass, and it
is the path that feeds an RPC correlation slot.

Disposition of a violation:

- **Normal worker**: no typed handler runs. The delivery follows the existing
  poison path, and when an application dead-letter target is configured the
  quarantine copy rebuilds its AMQP properties with an empty field table rather
  than republishing the metadata just refused. Bounded core fields
  (`message_id`, `correlation_id`, `type`, `content_type`, `reply_to`,
  `timestamp`, delivery mode, and the remaining scalars) are preserved so the
  parked message stays diagnosable.
- **Reply inbox**: the delivery is logged by reason and dropped under its
  existing `no_ack` contract, before `RequestRegistry::resolve`, so it cannot
  consume a correlation slot.

Errors and structured logs carry a reason and the observed and configured
sizes only. They never contain a header key or value.

These limits run *after* `lapin` has decoded a delivery, so they bound the
client's work rather than the network. Pair them with broker ingress limits;
see the [production checklist](../operations/production-checklist.md).

### Worker

| Item | Role |
| --- | --- |
| `RabbitMqWorkerBuilder::new(connection)` | Fluent entry point. Symmetric with `PgOutboxWorkerBuilder`. |
| `.queue(name)` | Mandatory. The queue to consume from. |
| `.register_handler::<M, _>(handler)` | Register a typed handler per `MESSAGE_TYPE`. Repeated registration replaces silently. |
| `.ack_mode(AckMode)` | `Manual` (default), `AckOnReceive`, or `Unacknowledged`. |
| `.max_attempts(n)` | Default 5. Must be 1 when `.envelope_security(..)` is set under `AckMode::Manual`, or `build()` fails: a retried signed delivery cannot pass verification until [#514](https://github.com/nubster-opensources/hexeract/issues/514). |
| `.prefetch(n)` | Default 16. |
| `.retry_delay(delay)` | Broker-side delay before a failed delivery is redelivered, enforced by the TTL of the `<queue>.retry` wait queue (default `DEFAULT_RETRY_DELAY`, 5 s, in `hexeract_bus_rabbitmq::worker`). Changing it for an existing wait queue makes the declaration fail with a broker precondition error: delete the `<queue>.retry` queue first. |
| `.max_payload_bytes(bytes)` | Largest payload the worker accepts (default `DEFAULT_MAX_PAYLOAD_BYTES`, 1 MiB, in `hexeract_bus_rabbitmq::worker`). An oversize delivery is rejected before it is copied or deserialized and follows the poison path. |
| `.dead_letter_routing_key(rk)` | Routes exhausted deliveries to that routing key on the default exchange. |
| `.metadata_limits(limits)` | Bounds the AMQP metadata of an inbound delivery. See [Metadata limits](#metadata-limits). |
| `.envelope_security(security)` | Verify every delivery before it is settled or dispatched, and expose the outcome to handlers as `HandlerContext::authentication`. See [Envelope signing and verification](#envelope-signing-and-verification) and [Envelope security](../concepts/envelope-security.md). |
| `.declare_queue()` | Opt in: the worker declares the queue it consumes (durable, not exclusive, not auto-delete) when it starts, before consuming. Without it the queue belongs to the operator and is never declared. Against an existing queue declared with other arguments, `run` fails with a `BusError` carrying the broker's `PRECONDITION_FAILED`. |
| `.build()?` | Returns `RabbitMqWorker`. Errors if `.queue(...)` was never set. |
| `RabbitMqWorker::run(cancel)` | Drives the consume loop until the `CancellationToken` fires. |

| Item | Role |
| --- | --- |
| `AckMode::Manual` | Default. At-least-once. Retries per `message_id` up to `max_attempts`, then DLR or drop. |
| `AckMode::AckOnReceive` | At-most-once. Explicit `basic_ack` on receive before the handler runs (`no_ack = false`). |
| `AckMode::Unacknowledged` | Fire-and-forget. Consumer-side `no_ack = true`, lossy on handler failure or crash. |
| `.shutdown_grace(duration)` | Grace period granted to in-flight handlers after cancellation (default `DEFAULT_SHUTDOWN_GRACE`, 30 s, re-exported at the crate root). Handlers still running when it expires are aborted and `run` returns `BusError::ShutdownDrainTimedOut`. |
| `.max_buffered(n)` | Bounds the in-memory delivery buffer under `AckMode::Unacknowledged`; `n` must be at least 1 and `build()` rejects zero (omit the call for an unbounded consumer, not recommended). Has no effect under `AckMode::Manual` or `AckMode::AckOnReceive`, which are already bounded by `basic.qos` prefetch. |

See the [worker concept](../concepts/worker.md), the [ack modes](../concepts/ack-modes.md) and the [retry policy](../concepts/retry-policy.md).

### Envelope signing and verification

Signing and verifying are two halves of one contract, configured independently
and on different objects. Each half is useless alone, and the asymmetry is the
thing to get right: a deployment that signs without verifying gains nothing at
all, because no participant refuses an unsigned or forged envelope, while a
deployment that verifies without signing refuses everything its peers send.
This is why the rollout order is signing first, everywhere, then verification:
see [Migration v0.6 to v0.7: envelope authenticity on the RabbitMQ transport](../operations/migration-v0.6-v0.7.md).

| Item | Role |
| --- | --- |
| `OutboundEnvelopeSecurity::new(issuer, audience, keys)` | The signing half. Stamps the security headers of every envelope it covers, under an `Issuer` and an `Audience`, with keys from a `SigningKeySource`. |
| `OutboundEnvelopeSecurity::bind_issuer_to_broker_user()` | Off by default. Also publishes the issuer as the AMQP `user-id` property, which the broker refuses unless it names the account the connection authenticated as. The deployment must therefore name that account exactly as `issuer`, and a mismatch turns every publish into a broker rejection rather than a signature failure. The signed header alone already authenticates the issuer end to end, so this is a broker-enforced binding an operator opts into, not a prerequisite. |
| `InboundEnvelopeSecurity::new(keys, config)` | The verifying half. Checks the security headers against a `VerificationKeySource`, under an `EnvelopeSecurityConfig` carrying the `VerificationPolicy`. |
| `RabbitMqTransportConfig::with_outbound_envelope_security(security)` | Sign every envelope the transport publishes. |
| `RabbitMqWorkerBuilder::envelope_security(security)` | Verify every delivery this worker consumes. |
| `RabbitMqRequestClientConfig::with_outbound_envelope_security(security)` | Sign the requests this client publishes. |
| `RabbitMqRequestClientConfig::with_envelope_security(security)` | Verify the replies this client receives. The request-reply path needs both: signing requests does not authenticate the replies that come back. |
| `VerificationPolicy::Required` | The default. Refuses any envelope that is not authenticated. |
| `VerificationPolicy::AllowInsecureUnauthenticatedEnvelopes` | Accepts unauthenticated envelopes. Named at that length on purpose: it disables the only defence against a forged message, and is meant for local development. |

The model, the exact fields the signature covers and the behaviour on a failed verification are in [Envelope security](../concepts/envelope-security.md). A valid signature proves who minted an envelope and that its covered headers
and payload were not altered. It does not prove the envelope is being seen for
the first time: a captured signed message verifies again, indefinitely, for as
long as its key is trusted. Replay is bounded by consumer-side deduplication,
which is not shipped yet (the v0.8 inbox), so a deployment that needs
at-most-once effects cannot rely on signing to get it.

### Request-reply

RabbitMQ entry points for the request-reply surface of
[`hexeract-bus`](hexeract-bus.md#request-reply). The model and its guarantees
are in [Request-reply](../concepts/request-reply.md).

#### Caller side

| Item | Role |
| --- | --- |
| `connect_request_client(uri, default_timeout, cancel)` | Returns a ready `RequestClient<RabbitMqTransport>`: a recovering publisher connection, a supervised connection for the reply inbox, an exclusive server-named inbox and its consumer, and a registry bounded at `DEFAULT_MAX_IN_FLIGHT`. Cancelling `cancel` stops the inbox consumer. Fails with `BusError::Connection` if either connection cannot be established, and refuses a cleartext `amqp://` URI to a host outside loopback before any socket opens. |
| `connect_request_client_with_config(uri, default_timeout, cancel, config)` | Same, with a `RabbitMqRequestClientConfig`. |
| `RabbitMqRequestClientConfig::default()` | Exactly the defaults of `connect_request_client`. |
| `.with_max_in_flight(n)` | Calls awaiting a reply before `RequestError::AtCapacity` (default `DEFAULT_MAX_IN_FLIGHT`, 1024). Zero admits no request. |
| `.with_connection_config(config)` | TLS and retry settings for both connections of the client. |
| `.with_metadata_limits(limits)` | One set of [metadata limits](#metadata-limits) for the publisher and the reply inbox, including every inbox rebuilt after a reconnect. |
| `.with_max_reply_payload_bytes(n)` | Largest reply body the inbox accepts (default `DEFAULT_MAX_PAYLOAD_BYTES`, 1 MiB, the worker's default bound on requests). A larger reply is counted `undecodable` and dropped before it is copied or deserialized; its call ends in `RequestError::Timeout`. Kept across reconnects. |
| `.with_outbound_envelope_security(security)` | Sign the requests this client publishes. |
| `.with_envelope_security(security)` | Verify the replies this client receives. Independent of signing; see [Envelope signing and verification](#envelope-signing-and-verification). |

The reply inbox itself (declaration, consumer, reconnection) is internal to
`connect_request_client` and not part of the public contract. Its design is
described under [Reply queue design](#reply-queue-design), and its reconnect
behaviour in [Request-reply](../concepts/request-reply.md).

#### Responder side

| Item | Role |
| --- | --- |
| `RabbitMqWorkerBuilder::register_request_handler::<R, _>(handler, transport)` | Wraps a `RequestHandler<R>` in a `RepliedHandler` and registers it under `R::MESSAGE_TYPE`, like `register_handler`. Replies go through a dedicated `RabbitMqReplyPublisher` built from `transport`'s connection, which always targets the AMQP default exchange: `transport`'s own exchange is never used for replies, only its connection, pool size and outbound envelope security. Registering the same type twice replaces the previous entry. |
| `RabbitMqWorkerBuilder::register_request_handler_with_counters::<R, _>(handler, transport, counters)` | Same, with a `ResponderCounters` the caller keeps a clone of, to read the requests refused before the handler runs. |
| `RabbitMqReplyPublisher::new(connection, pool_size, outbound_envelope_security)` | The `ReplyPublisher` the worker builds for you. Publishes to the default exchange only, accepts only an `amq.gen-` destination, and signs each reply when given an `OutboundEnvelopeSecurity`. Build it directly only to host `RepliedHandler` outside `RabbitMqWorker`. |

The worker's ack mode governs the request delivery like any other: under the
default `AckMode::Manual`, the request is acked only after the reply publish is
confirmed by the broker, so a crash in between redelivers the request and the
handler can run twice. Request handlers must be idempotent.

### Reply queue design

A request client declares its own exclusive, auto-delete, server-named queue
and publishes that name as its `reply_to`, rather than using the broker's
direct reply-to pseudo-queue. The cost is one extra declaration round trip per
connection, paid again on every reconnect. What it buys is an access-control
story that can be reasoned about with ordinary permissions: the inbox is a real
queue, named in the `amq.gen-` namespace the broker itself mints, so a
responder's right to publish into it is an ordinary publish permission rather
than a special case. It also lets the reply publisher refuse any `reply_to`
outside that namespace, which it does: a request carrying a hand-crafted
`reply_to` is dropped before the handler runs, and nothing is published. See
[Request-reply: wire contract](../concepts/request-reply.md).

### Topology helpers

| Item | Role |
| --- | --- |
| `declare_exchange(connection, &Exchange)` | Short-lived channel, `exchange.declare`. |
| `declare_queue(connection, &Queue)` | `queue.declare`. |
| `bind_queue(connection, &Binding)` | `queue.bind`. |
| `ensure_topology(connection, &[Exchange], &[Queue], &[Binding])` | Apply the three phases on a single channel, in dependency order. |

Documented as POC / dev-convenience: declare your topology once at startup, not on the publish hot path.

## Where to read next

- [Bus quick start](../getting-started/bus-quick-start.md)
- [Bus flow architecture](../architecture/bus-flow.md)
- [Worker concept](../concepts/worker.md)
- [Request-reply concept](../concepts/request-reply.md)
- Runnable examples: `cargo run --example 03_bus_pubsub -p hexeract-examples` (publish and consume), `cargo run --example 07_request_reply -p hexeract-examples` (request-reply)
