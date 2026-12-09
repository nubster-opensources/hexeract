# `hexeract-bus` API reference

Backend-agnostic core of the bus feature. Use it directly to write a custom transport or worker on top of a broker we do not yet ship. For RabbitMQ, pair it with [`hexeract-bus-rabbitmq`](hexeract-bus-rabbitmq.md).

The full rustdoc lives at <https://docs.rs/hexeract-bus>.

## Public surface

### Marker traits

| Item | Role |
| --- | --- |
| `Message` | Marker for any domain message flowing through the bus. Implementors define a stable `MESSAGE_TYPE: &'static str` used for routing. |

### Envelope and error

| Item | Role |
| --- | --- |
| `BusEnvelope` | In-flight representation of a message. Holds `message_id` (UUIDv7), `message_type`, JSON payload, `correlation_id`, optional `reply_to`, free-form application `headers`, `published_at`. Framework protocol metadata lives in a separate private collection. `Debug` masks the payload. |
| `BusEnvelope::new(correlation_id, &M)` | Builds a fresh envelope; mints `message_id`. |
| `BusEnvelope::with_headers(correlation_id, headers, &M)` | Builds a fresh envelope with custom headers. Rejects a reserved key with `BusError::ReservedHeaderNamespace`. |
| `BusEnvelope::with_reply_to(correlation_id, reply_to, &M)` | Builds a fresh envelope with a reply queue. |
| `BusEnvelope::header(key)` | Reads one header: a reserved key is served from the protocol collection, every other key from the application map. |
| `BusEnvelope::restore(...)` | Backend hook to rebuild an envelope from broker properties. Its map is application metadata. |
| `BusEnvelope::decode::<M>()` | Deserialises the payload and validates the `message_type` matches `M::MESSAGE_TYPE`. |
| `BusError` | Non-exhaustive error enum: `Serialization`, `Transport(Box<...>)`, `Connection { .. }` (carries a `retryable` flag), `Unroutable { .. }` (a mandatory publish the broker returned because no queue matched the routing key), `ReplyUndeliverable { destination, reply_code, reply_text }` (a reply whose inbox no longer exists), `ShutdownDrainTimedOut { abandoned, grace }` (a worker drain that hit its grace period), `MissingHandler { message_type }`, `TypeMismatch { expected, actual }`, `PayloadTooLarge { size, max }`, `InvalidTopology { reason }`, `ReservedHeaderNamespace`, `MetadataLimitExceeded { limit, actual, max }`, `InvalidMetadata { reason }`, `EnvelopeSecurity(EnvelopeSecurityError)` (an inbound envelope failed verification, or an outbound one could not be signed), `Internal(String)`. |

#### The reserved `x-hexeract-*` namespace

`BusEnvelope::headers` carries application metadata only. The complete
`x-hexeract-*` prefix belongs to the framework, and it is reserved in every
ASCII case variant: `X-Hexeract-Anything` is as reserved as
`x-hexeract-anything`.

An application helper that would place a reserved key in the application map
returns `BusError::ReservedHeaderNamespace`. `BusEnvelope::with_headers` and
`Transport::publish_with_headers` check it up front, and a RabbitMQ publish
revalidates the map, so mutating the public field directly after construction
cannot smuggle one onto the wire either.

Framework protocol fields (`x-hexeract-request-id`,
`x-hexeract-protocol-version`, `x-hexeract-reply-status`,
`x-hexeract-deadline`) and the six envelope-security headers (see
[Envelope security](#envelope-security)) are written through
an internal API and read back with `BusEnvelope::header`. Reading a reserved
key never returns an application value, and vice versa, so an application
header can no longer collide with a current or future protocol field.

`RESERVED_HEADER_PREFIX` and `is_reserved_header` are public for backends that
need to recognise the namespace themselves.

Metadata size limits are a backend concern; `hexeract-bus` owns the typed,
value-free error surface (`MetadataLimit`, `InvalidMetadataReason`) that
backends report through. See
[`hexeract-bus-rabbitmq`](hexeract-bus-rabbitmq.md#metadata-limits) for the
RabbitMQ bounds and their defaults.

### Topology

| Item | Role |
| --- | --- |
| `Exchange { name, kind, durable, auto_delete }` | Typed exchange declaration. Constructed via `Exchange::new(name, ExchangeKind)`. |
| `ExchangeKind` | `Direct`, `Topic`, `Fanout`, `Headers` (`#[non_exhaustive]`). |
| `Queue { name, durable, exclusive, auto_delete }` | Typed queue declaration. Constructed via `Queue::new(name)`. |
| `Binding { queue, exchange, routing_key }` | Typed binding. Constructed via `Binding::new(queue, exchange, routing_key)`. |
| `RoutingKey` | Newtype around `String`. Validated on construction and on `serde` deserialization via `try_from = "String"`. |
| `MAX_NAME_LEN` | `127` bytes, matching AMQP 0.9.1. |
| `MAX_ROUTING_KEY_LEN` | `255` bytes. |

### Transport contract

```rust
#[async_trait::async_trait]
pub trait Transport: Send + Sync + 'static {
    async fn publish_envelope(
        &self,
        routing_key: &str,
        envelope: &BusEnvelope,
    ) -> Result<Uuid, BusError>;

    async fn publish<M: Message>(
        &self,
        routing_key: &str,
        message: &M,
    ) -> Result<Uuid, BusError>;

    async fn publish_with_headers<M: Message>(
        &self,
        routing_key: &str,
        headers: HashMap<String, String>,
        message: &M,
    ) -> Result<Uuid, BusError>;

    async fn publish_with_correlation_id<M: Message>(
        &self,
        routing_key: &str,
        correlation_id: Uuid,
        message: &M,
    ) -> Result<Uuid, BusError>;
}
```

`publish_envelope` is the only required method: it publishes a pre-built `BusEnvelope` and returns its `message_id`. The other three have default implementations that mint an envelope and delegate to it, so a custom backend implements `publish_envelope` and inherits the rest. For the three helpers, the return value is the freshly minted `message_id` (UUIDv7) of the outgoing envelope. See [correlation ID](../concepts/correlation-id.md) for picking between the three methods.

`RawBusPublish` is a separate, narrower contract: `publish_raw(routing_key, message_id, message_type, payload)` publishes an already serialized message under a caller-chosen `message_id`, for producers that re-emit a message they did not originate (the scheduler is one). Pass a stable identifier when the same logical message may be republished, so consumers can deduplicate on it.

### Handler contract

```rust
#[trait_variant::make(Send)]
pub trait Handler<M: Message>: Send + Sync + 'static {
    type Error: Into<BusError> + Send + Sync + 'static;

    async fn handle(&self, message: M, ctx: &HandlerContext) -> Result<(), Self::Error>;
}
```

Symmetric with `hexeract_outbox::Handler<E>`. Pairs with `TypedHandler<M, H>` (the adapter) and `ErasedHandler` (the dyn-safe form the worker dispatches against).

### Request-reply

The backend-agnostic half of request-reply. The model, the guarantees and the
non-guarantees are explained in [Request-reply](../concepts/request-reply.md);
this section lists the items. The RabbitMQ entry points that assemble them are
on the [`hexeract-bus-rabbitmq` page](hexeract-bus-rabbitmq.md#request-reply).

#### Declaring a request

| Item | Role |
| --- | --- |
| `Request: Message` | A message that expects exactly one typed reply. Associated type `Reply: Message`. |
| `Request::DESTINATION` | Routing key the request is published to. Defaults to `MESSAGE_TYPE`; override it when the request must reach a dedicated queue. |

#### Caller side

| Item | Role |
| --- | --- |
| `RequestClient<T: Transport>` | Typed client over any transport. Cheap to clone: clones share one registry, one reply inbox and one set of counters. Backends provide a constructor that wires it (RabbitMQ: `connect_request_client`). |
| `RequestClient::new(transport, registry, reply_inbox, default_timeout, supervisor)` | Assemble a client from its collaborators, for a custom backend. |
| `RequestClient::request(request)` | Publish `request` and await its reply under the client's default timeout. Returns `R::Reply`. |
| `RequestClient::request_with(request, options)` | Same, with per-call `RequestOptions`. |
| `RequestClient::request_authenticated(request)` / `request_with_authenticated(request, options)` | Same, but return `AuthenticatedReply<R::Reply>`, which also carries what the client established about the reply's signer. |
| `RequestClient::close()` | Refuse new calls, wait for admitted publications to return from the transport, then wait for the reply consumer to stop. When it returns, the registry is closed and empty. |
| `RequestClient::counters()` | `RequestClientCountersSnapshot`: `in_flight`, `started`, `succeeded`, `timed_out`, `remote_failed`, `transport_failed`, `refused`, `publication_unknown`, `invalid_reply`, `cancelled`, plus `replies: ReplyCountersSnapshot`. |
| `AuthenticatedReply<T>` | `reply()`, `authentication()`, `into_parts()`. |
| `ReplyAuthentication` | `NotEnforced` (the client verifies nothing), `WaivedUnsigned` (envelope security is configured and an unsigned reply was accepted under an explicit waiver), `Authenticated(VerifiedPrincipal)`. |
| `RequestOptions` | `#[non_exhaustive]`, built with `RequestOptions::new()` and `with_timeout(duration)`, `with_destination(routing_key)`, `with_correlation_id(id)`. The timeout covers publication and the reply wait together; the correlation id joins an existing causal chain instead of opening a new one. |

#### `RequestError`

`#[non_exhaustive]`. Read the variants in terms of *whether the responder may
have acted*, since that decides whether a retry is safe.

| Variant | Responder may have acted? | Meaning |
| --- | --- | --- |
| `Encode(BusError)` | No | The request could not be encoded; the transport was never called. |
| `AtCapacity` | No | The client already has `max_in_flight` calls awaiting a reply. Refused at once, never queued. |
| `Closed` | No | The client was closed before the call was admitted. |
| `Transport(BusError)` | No if the reply inbox was reconnecting, otherwise possibly | The reply inbox was reconnecting (refused before publication), publication failed, or the reply channel was lost while the call was in flight. |
| `PublicationUnknown` | Yes | The client closed after the transport accepted the request and before a reply settled it. |
| `Timeout { elapsed, last_rejection, rejected_deliveries }` | Yes | The one end-to-end local deadline expired. `last_rejection` and `rejected_deliveries` tell a silent responder from one whose every reply was refused. |
| `TimeoutBeyondHorizon { timeout, horizon }` | No | The call's timeout exceeds `MAX_DEADLINE_HORIZON`; refused before registration and publication. |
| `Remote { error_type, request_id }` | Yes | The responder answered with an error reply. `error_type` is a `RemoteErrorType`; the detail stays in the responder's trace, indexed by `request_id`. |
| `Protocol(ProtocolViolation)` | Yes, except `IdentityCollision` | `MissingHeader`, `UnsupportedVersion`, `UnexpectedReplyType`, `IdentityMismatch`, or `IdentityCollision` (raised at registration, before publication). |
| `Decode(BusError)` | Yes | A well-formed reply whose payload does not decode into `R::Reply`. |

#### Responder side

| Item | Role |
| --- | --- |
| `RequestHandler<R: Request>` | `async fn handle(&self, request: R, ctx: &RequestContext<'_>) -> Result<R::Reply, Self::Error>`, with `type Error: Into<BusError>`. The request-reply counterpart of `Handler<M>`. |
| `RequestContext<'a>` | `#[non_exhaustive]`. Fields `request_id`, `protocol_version`, `deadline: Option<LocalDeadline>`, `handler: &HandlerContext`. `remaining()` returns the time left before the caller's deadline. `new(request_id, protocol_version, handler)` and `with_deadline(deadline)` exist to unit-test a handler. |
| `RepliedHandler<R, H, P>` | Adapts a `RequestHandler<R>` into the `ErasedHandler` a worker dispatches: validates `reply_to`, request identity, protocol version and deadline, runs the handler, then publishes the reply through `P: ReplyPublisher`. `new(handler, replies)`, `with_counters(handler, replies, counters)`, `counters()`. |
| `ReplyPublisher` | Backend contract for publishing a reply, kept apart from application routing. `accept_destination(raw)` turns an untrusted `reply_to` into a `ReplyDestination` or refuses it with `ReplyDestinationError` (`Empty`, `TooLong`, `IllegalCharacter`, `OutsideReplyNamespace`). |
| `ResponderCounters` / `ResponderCountersSnapshot` | Requests refused before the handler runs: `invalid_reply_to`, `invalid_request_id`, `unsupported_protocol_version`, `expired_deadline`, `invalid_deadline`, plus `reply_dropped_after_deadline`. |
| `RemoteErrorPayload` | The wire payload of an error reply: `error_type` and `request_id`, no free-form text. Not a `Message`. |
| `RemoteErrorType` | `Internal`, `Malformed`, `Unavailable`, `Unsupported`, `Expired`. `from_bus_error` collapses a `BusError` into one of them. |

#### Deadlines

| Item | Role |
| --- | --- |
| `Deadline` | Absolute wall-clock deadline carried in `x-hexeract-deadline` as Unix milliseconds. `after(timeout)`, `within_horizon(timeout)` (`Err(DeadlineViolation::BeyondHorizon)` past the one-hour horizon), `from_unix_millis`, `to_unix_millis`, `anchor(now)`. |
| `LocalDeadline` | The same deadline anchored on the local monotonic clock: `remaining()`, `is_expired()`, `as_instant()`. |
| `DeadlineReading` | Result of reading the header: `Live(LocalDeadline)`, `Expired`, `Invalid(DeadlineViolation)`. |
| `DeadlineViolation` | `Unreadable`, `BeyondHorizon`, `Missing` (no header at all). |
| `MAX_DEADLINE_HORIZON` | One hour: the longest deadline a responder accepts, and so the longest timeout a caller may use. |
| `read_deadline(envelope, now)` | Reads the deadline header of an envelope and judges it against `now`. |

#### Building a backend

Items a custom transport needs to host request-reply. An application using a
shipped backend does not touch them.

| Item | Role |
| --- | --- |
| `RequestRegistry` | Rendezvous between waiting calls and reply deliveries, keyed by request identity. `new(max_in_flight)`, `register(request_id, expectation)`, `resolve(envelope, authentication)`, `record_undecodable()`, `drain()`, `close()`, `is_closed()`, `len()`, `is_empty()`, `counters()`. The first *valid* reply for a slot wins; a refused delivery leaves the slot pending. |
| `DEFAULT_MAX_IN_FLIGHT` | `1024`. Zero admits no request at all. |
| `RegisterRejection` | `AtCapacity`, `Closed`, `SlotOccupied`. |
| `PendingReply<'a>` | RAII guard over one registered slot: `request_id()`, `wait()`, `last_rejection()`, `rejected_deliveries()`. Dropping it frees the slot. |
| `ReplyExpectation`, `ReplyRejection`, `ReplyRejectionKind` | What a slot accepts, why a delivery was refused, and the operational category it is counted under (`Undecodable`, `Orphaned`, `Unauthenticated`, `Invalid`, `Duplicate`, `Late`). |
| `ReplyCountersSnapshot` | Refused deliveries per `ReplyRejectionKind`. |
| `TransportRefusal` | Why a transport refused a delivery before any verdict on its content, reported to `resolve`. |
| `ReplyInboxState` | `Ready(name)` or `Reconnecting`, shared between the inbox supervisor and the client. |
| `RequestClientSupervisor` | Binds the reply-inbox consumer task to the client so `close()` can wait for it. `spawn(cancel, task)`, `detached(cancel)` for a client with no consumer, `abort_handle()`. |

#### Protocol constants

| Item | Value |
| --- | --- |
| `PROTOCOL_VERSION` | `1` |
| `PROTOCOL_VERSION_HEADER` | `x-hexeract-protocol-version` |
| `REQUEST_ID_HEADER` | `x-hexeract-request-id` |
| `REPLY_STATUS_HEADER` | `x-hexeract-reply-status`, valued `REPLY_STATUS_OK` (`ok`) or `REPLY_STATUS_ERROR` (`error`) |
| `REPLY_ERROR_MESSAGE_TYPE` | `hexeract.rpc.error` |
| `DEADLINE_HEADER` | `x-hexeract-deadline` |

The wire rules behind these values are in
[RPC protocol](../architecture/rpc-protocol.md).

### Envelope security

End-to-end signing and verification of envelopes, new in v0.7.0. The model, the signed fields, the headers and the failure behaviour are explained in [Envelope security](../concepts/envelope-security.md); this section lists the items, all re-exported at the crate root.

| Item | Role |
| --- | --- |
| `Issuer`, `Audience`, `KeyId` | Validated identities (non-empty printable ASCII, at most 128 bytes). |
| `SignatureAlgorithm` | `Ed25519`, the only algorithm. |
| `EnvelopeSigner<S: SigningKeySource>`, `SigningContext`, `SecurityHeaders` | `sign(&envelope, &context)` returns the six security headers to publish. |
| `EnvelopeVerifier<S: VerificationKeySource>`, `VerificationContext` | `verify(&envelope, &context)` returns `Ok(Some(VerifiedPrincipal))`, or `Ok(None)` only when the policy allows an unsigned envelope. |
| `EnvelopeSecurityConfig`, `VerificationPolicy` | Consumer settings. `Required` is the default; `AllowInsecureUnauthenticatedEnvelopes` is the explicit opt-out. |
| `DEFAULT_KEY_REFRESH_INTERVAL`, `MIN_KEY_REFRESH_INTERVAL` | 30 s and 1 s, the bounds on how often a verifier reloads its key source. |
| `VerifiedPrincipal` | The identity a verification established; it cannot be built outside the crate. |
| `VerificationKeySource`, `SigningKeySource`, `StaticKeySource` | Key source contracts and the in-memory implementation. |
| `VerificationKey`, `SigningKeyHandle`, `InvalidVerificationKey`, `KeySourceError` | Key material and its errors. A `VerificationKey` refuses weak points on construction. |
| `EnvelopeSecurityError`, `IdentityKind` | Rejection reasons. `BusError::EnvelopeSecurity` wraps them. |

The six header names live in `hexeract_bus::envelope_security::protocol` (`SIGNATURE_HEADER`, `KEY_ID_HEADER`, `ISSUER_HEADER`, `AUDIENCE_HEADER`, `ALGORITHM_HEADER`, `DESTINATION_HEADER`) next to `CANONICAL_DOMAIN`.

### Re-exports

`hexeract_bus` re-exports `BusEnvelope`, `BusError`, `Message`, `Transport`, `Handler`, `ErasedHandler`, `TypedHandler`, `BoxFuture`, the topology types `Exchange`, `ExchangeKind`, `Queue`, `Binding`, `RoutingKey`, `RawBusPublish`, every request-reply item listed above and the envelope-security types at the crate root.

## Where to read next

- [Bus quick start](../getting-started/bus-quick-start.md)
- [Bus flow architecture](../architecture/bus-flow.md)
- [Topology concept](../concepts/topology.md)
- [Correlation ID concept](../concepts/correlation-id.md)
- [Request-reply concept](../concepts/request-reply.md)
- [Envelope security concept](../concepts/envelope-security.md)
