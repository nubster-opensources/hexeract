//! Consumer worker that dispatches AMQP deliveries to typed handlers.
//!
//! The worker mirrors `hexeract_outbox::OutboxWorker`: it consumes
//! from a queue, decodes each delivery into the matching typed
//! handler via [`ErasedHandler`](hexeract_bus::ErasedHandler), and applies ack / nack semantics
//! based on the configured [`AckMode`].
//!
//! See [`RabbitMqWorkerBuilder`] for the entry point.

use std::any::Any;
use std::collections::HashMap;
use std::future::Future;
use std::ops::ControlFlow;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::time::Duration;

use futures_util::FutureExt;
use futures_util::StreamExt;
use hexeract_bus::BusError;
use hexeract_bus::ErasedHandler;
use hexeract_bus::Handler;
use hexeract_bus::Message;
use hexeract_bus::RepliedHandler;
use hexeract_bus::Request;
use hexeract_bus::RequestHandler;
use hexeract_bus::ResponderCounters;
use hexeract_bus::TypedHandler;
#[cfg(test)]
use hexeract_bus::VerificationPolicy;
use hexeract_bus::VerifiedPrincipal;
use hexeract_core::CorrelationId;
use hexeract_core::HandlerContext;
use hexeract_core::MessageId;
use hexeract_core::PublisherAuthentication;
use hexeract_core::PublisherIdentity;
use lapin::BasicProperties;
use lapin::Channel;
use lapin::message::Delivery;
use lapin::options::BasicAckOptions;
use lapin::options::BasicConsumeOptions;
use lapin::options::BasicNackOptions;
use lapin::options::BasicPublishOptions;
use lapin::options::BasicQosOptions;
use lapin::options::ConfirmSelectOptions;
use lapin::options::QueueDeclareOptions;
use lapin::types::AMQPValue;
use lapin::types::FieldTable;
use lapin::types::ShortString;
use tokio::sync::OwnedSemaphorePermit;
use tokio::sync::Semaphore;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::connection::RabbitMqConnection;
use crate::envelope_security::InboundEnvelopeSecurity;
use crate::metadata::AmqpMetadataLimits;
use crate::metadata::decode_headers;
use crate::metadata::needs_sanitized_quarantine;
use crate::reply_publisher::RabbitMqReplyPublisher;
use crate::transport::RabbitMqTransport;
use crate::transport::to_short_string;

/// Default consumer prefetch (`basic.qos`).
pub const DEFAULT_PREFETCH: u16 = 16;

/// Default per-delivery max attempts before giving up.
pub const DEFAULT_MAX_ATTEMPTS: u32 = 5;

/// Suffix appended to the consumed queue name to form the wait queue
/// that holds failed deliveries until their retry delay expires.
pub const RETRY_QUEUE_SUFFIX: &str = ".retry";

/// Header the worker stamps on every retry copy: the number of attempts
/// that have failed so far, as an AMQP `long-long-int`.
pub const RETRY_ATTEMPT_HEADER: &str = "x-hexeract-retry-attempt";

/// Default broker-side delay before a failed delivery is retried.
pub const DEFAULT_RETRY_DELAY: Duration = Duration::from_secs(5);

/// Default cap on the size of a consumed payload, in bytes (1 MiB).
pub const DEFAULT_MAX_PAYLOAD_BYTES: usize = 1024 * 1024;

/// Pause inserted before requeue-nacking a delivery whose transient
/// retry/dead-letter publish failed, so a persistently failing publish paces
/// the redelivery loop instead of spinning the CPU (#336).
const REQUEUE_PACE: Duration = Duration::from_millis(500);

/// Default grace period granted to in-flight handlers once the worker is cancelled.
pub const DEFAULT_SHUTDOWN_GRACE: Duration = Duration::from_secs(30);

/// Decision taken after an attempt to settle a delivery with the broker.
///
/// A single transient broker error on `basic_ack` / `basic_nack` /
/// dead-letter `basic_publish` must never tear down the long-running
/// consumer. This enum captures the outcome of one such broker
/// operation so the loop can decide whether to keep running. Every
/// variant keeps the consumer alive; the distinction is purely about
/// what to log and whether the delivery was left for redelivery.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DeliveryDisposition {
    /// The broker operation succeeded and the delivery is fully settled.
    Settled,
    /// A broker operation (`basic_ack` / `basic_nack`) failed and the
    /// delivery could not be settled; the error was logged and the
    /// consumer keeps running. This is reached only when the settle
    /// itself fails, which usually means the channel is dying: the broker
    /// redelivers the delivery once the channel or connection closes. A
    /// failed retry / dead-letter publish does *not* reach this state on a
    /// live channel; it nacks the delivery so its prefetch slot is freed.
    LeftForRedelivery,
}

impl DeliveryDisposition {
    /// Map the result of a broker settle operation into a disposition.
    ///
    /// `Ok` becomes [`DeliveryDisposition::Settled`]; any error becomes
    /// [`DeliveryDisposition::LeftForRedelivery`]. The helper is pure so
    /// the loop-survival policy can be unit-tested without a broker.
    fn from_settle_result(result: &Result<(), BusError>) -> Self {
        match result {
            Ok(()) => Self::Settled,
            Err(_) => Self::LeftForRedelivery,
        }
    }

    /// Whether the consumer loop should keep running after this outcome.
    ///
    /// Both variants return `true`: per-delivery settle failures are
    /// non-fatal to the consumer by design. Matching on the variant
    /// keeps the loop-survival decision colocated with the disposition,
    /// so a future fatal disposition only has to be added here.
    const fn keep_running(self) -> bool {
        match self {
            Self::Settled | Self::LeftForRedelivery => true,
        }
    }
}

/// Ack discipline for a [`RabbitMqWorker`].
///
/// The three modes trade delivery guarantees against throughput:
///
/// - [`AckMode::Manual`] is at-least-once: the broker redelivers until a
///   handler succeeds. Duplicates are possible whenever a settle
///   operation fails after its side effect took place (for example an
///   ack failing after the retry copy reached the wait queue), so
///   handlers must be idempotent.
/// - [`AckMode::AckOnReceive`] is at-most-once with an explicit ack: the
///   delivery is acknowledged as soon as it is received, before the handler
///   runs, so a handler failure is not retried. A crash after the ack and
///   before the handler completes drops that in-flight delivery.
/// - [`AckMode::Unacknowledged`] is fire-and-forget: the broker is told not
///   to expect any ack (`no_ack`), so it removes the message the moment it is
///   sent. Highest throughput, but any handler failure or crash loses the
///   message. Use only when loss is acceptable.
///
/// Marked `#[non_exhaustive]` so a future ack discipline can be added in a
/// minor version: downstream `match` arms must include a wildcard `_` arm.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[non_exhaustive]
pub enum AckMode {
    /// Ack only when the handler returns `Ok`. Handler failures are
    /// republished to the wait queue and retried after
    /// [`RabbitMqWorkerBuilder::retry_delay`], up to `max_attempts`,
    /// then routed to the dead-letter routing key if configured or
    /// dropped otherwise. At-least-once.
    #[default]
    Manual,
    /// Acknowledge each delivery explicitly as soon as it is received,
    /// before the handler runs (`no_ack` is not set). Handler failures are
    /// logged but never retried. At-most-once.
    AckOnReceive,
    /// Consume with `no_ack`: the broker removes the message on delivery,
    /// before the handler runs, and never expects an acknowledgement.
    /// Highest throughput, but handler failures and crashes lose the
    /// message. Fire-and-forget.
    ///
    /// The broker applies no `QoS` bound to a `no_ack` consumer, so
    /// [`RabbitMqWorkerBuilder::prefetch`] has no effect and there is no
    /// broker-side flow control: deliveries can accumulate in the client
    /// buffer without limit. The worker skips `basic.qos` in this mode.
    ///
    /// This stays at-most-once even with a managed shutdown: the worker
    /// waits for in-flight handlers within
    /// [`RabbitMqWorkerBuilder::shutdown_grace`] and aborts the rest, and the
    /// message an aborted handler was working on is gone for good.
    Unacknowledged,
}

/// Whether `basic.qos` prefetch is honoured under the given ack mode.
///
/// A `no_ack` consumer ([`AckMode::Unacknowledged`]) never settles a
/// delivery, so the broker applies no `QoS` bound to it: issuing
/// `basic.qos` would advertise a backpressure limit that does not
/// exist. The worker skips the call in that case.
const fn qos_applies(ack_mode: AckMode) -> bool {
    !matches!(ack_mode, AckMode::Unacknowledged)
}

/// Resolve the effective application-side in-flight bound for the run.
///
/// The bound only applies to a `no_ack` consumer
/// ([`AckMode::Unacknowledged`]); the other modes get broker-side flow
/// control through `basic.qos`, so an application-side semaphore would be
/// redundant and is suppressed by returning `None`. A zero bound never
/// reaches this function: [`require_positive_bound`] rejects it at
/// [`RabbitMqWorkerBuilder::build`], because a zero-permit semaphore can
/// never grant a permit and would deadlock the consume loop.
const fn effective_bound(ack_mode: AckMode, max_buffered: Option<usize>) -> Option<usize> {
    match (ack_mode, max_buffered) {
        (AckMode::Unacknowledged, Some(n)) => Some(n),
        _ => None,
    }
}

/// Application-side flow control for `no_ack` consumers.
///
/// Wraps a [`Semaphore`] sized to the configured bound. Each in-flight
/// delivery holds one permit for the lifetime of its dispatch; the
/// consume loop parks on [`Self::acquire`] once every permit is taken,
/// which stops it pulling new deliveries from the lapin stream until a
/// handler completes and returns its permit. This caps the number of
/// concurrently buffered deliveries at the bound without any broker
/// support, mirroring what `basic.qos` does for acked consumers.
#[derive(Clone)]
struct BoundedInFlight {
    semaphore: Arc<Semaphore>,
    #[allow(
        dead_code,
        reason = "read by in_flight(), which is broker-free test introspection"
    )]
    bound: usize,
}

impl BoundedInFlight {
    /// Build a flow controller that allows at most `bound` in-flight
    /// deliveries. `bound` is guaranteed non-zero by [`require_positive_bound`].
    fn new(bound: usize) -> Self {
        Self {
            semaphore: Arc::new(Semaphore::new(bound)),
            bound,
        }
    }

    /// Acquire one in-flight slot, parking until one is free or `cancel`
    /// fires.
    ///
    /// `Ok(None)` means `cancel` fired first: the caller is shutting down and
    /// must stop pulling deliveries. Cancellation wins a tie, so a worker
    /// that is both cancelled and offered a free slot still exits.
    ///
    /// The returned [`OwnedSemaphorePermit`] must be held for the whole
    /// dispatch and dropped only once it completes, so the slot is
    /// released exactly when the delivery is fully handled. The semaphore
    /// is never closed, so acquisition cannot fail; the error arm is
    /// mapped to a [`BusError`] to keep the consume loop alive rather than
    /// panicking.
    async fn acquire(
        &self,
        cancel: &CancellationToken,
    ) -> Result<Option<OwnedSemaphorePermit>, BusError> {
        tokio::select! {
            biased;
            () = cancel.cancelled() => Ok(None),
            permit = Arc::clone(&self.semaphore).acquire_owned() => permit
                .map(Some)
                .map_err(|err| BusError::Internal(format!("in-flight semaphore closed: {err}"))),
        }
    }

    /// Number of in-flight slots currently taken (bound minus available).
    ///
    /// Exposed so a test can assert the bound is never exceeded without a
    /// live broker.
    #[allow(
        dead_code,
        reason = "broker-free test introspection for the bound accounting"
    )]
    fn in_flight(&self) -> usize {
        self.bound
            .saturating_sub(self.semaphore.available_permits())
    }
}

/// Tuning parameters for a [`RabbitMqWorker`].
///
/// Crate-private: an application sets these through the matching
/// [`RabbitMqWorkerBuilder`] methods and never holds the value itself.
#[derive(Debug, Clone)]
pub(crate) struct RabbitMqWorkerConfig {
    /// Ack discipline applied to consumed deliveries.
    pub ack_mode: AckMode,
    /// Maximum number of attempts per delivery before giving up.
    pub max_attempts: u32,
    /// Per-channel prefetch (`basic.qos`).
    ///
    /// Bounds in-flight unacknowledged deliveries under
    /// [`AckMode::Manual`] and [`AckMode::AckOnReceive`]. Has no effect
    /// under [`AckMode::Unacknowledged`]: a `no_ack` consumer never
    /// acknowledges, so the broker applies no bound and exerts no flow
    /// control, and the worker skips the `basic.qos` call entirely.
    pub prefetch: u16,
    /// Optional name of the durable dead-letter queue that receives
    /// deliveries which exhausted their retry budget. The worker
    /// declares the queue at startup and publishes to it through the
    /// default exchange with a mandatory, confirmed and persistent
    /// publish, so an exhausted delivery is never silently lost.
    /// `None` drops exhausted deliveries with a warning instead.
    pub dead_letter_routing_key: Option<String>,
    /// Broker-side delay between retries, enforced by the TTL of the
    /// wait queue declared by the worker. The TTL is baked into the
    /// queue arguments at declare time, so changing this value for an
    /// existing wait queue makes the declaration fail with a broker
    /// precondition error: delete the `<queue>.retry` queue first.
    pub retry_delay: Duration,
    /// Maximum accepted payload size, in bytes, for a consumed delivery.
    ///
    /// Broker bytes cross a trust boundary: any client allowed to
    /// publish to the queue controls the payload, so the worker rejects
    /// oversize deliveries before copying or deserializing them. The
    /// rejected delivery follows the same path as an undecodable one:
    /// routed to the dead-letter queue when `dead_letter_routing_key`
    /// is configured, dropped with a warning otherwise. The broker has
    /// already buffered the frame when the worker sees it, so this cap
    /// bounds the consumer's work, not the network: pair it with the
    /// broker-side `max_message_size` to bound ingress.
    pub max_payload_bytes: usize,
    /// Optional application-side bound on the number of in-flight
    /// deliveries, simulating prefetch for a `no_ack` consumer.
    ///
    /// A `no_ack` consumer ([`AckMode::Unacknowledged`]) gets no
    /// broker-side `QoS` bound (see [`Self::prefetch`]), so a fast
    /// producer paired with a slow handler can let deliveries pile up in
    /// the client buffer without limit. When this is `Some(n)`, the
    /// worker gates dispatch behind a semaphore of `n` permits: it stops
    /// pulling new deliveries from the consumer stream until an in-flight
    /// handler completes and frees a slot, capping in-flight deliveries
    /// at `n`. A value of `Some(0)` is treated as no bound, matching
    /// `None`, because a zero-permit semaphore would deadlock the loop.
    ///
    /// `None` (the default) preserves the historical behaviour exactly:
    /// no application-side flow control. The bound is only consulted
    /// under [`AckMode::Unacknowledged`]; the other modes already get
    /// broker-side flow control through `basic.qos`.
    pub max_buffered: Option<usize>,
    /// Bounds applied to the AMQP metadata of an inbound delivery.
    ///
    /// Metadata crosses the same trust boundary as the payload, and
    /// [`Self::max_payload_bytes`] does not bound it: a tiny payload can carry
    /// a large field table. A delivery whose metadata exceeds these limits is
    /// rejected before any header is copied and before any typed handler runs,
    /// and follows the poison path with a quarantine copy whose field table is
    /// rebuilt empty rather than cloned.
    pub metadata_limits: AmqpMetadataLimits,
    /// Verification material and policy applied to every inbound delivery.
    ///
    /// `None` (the default) preserves the historical behaviour: deliveries
    /// are dispatched regardless of whether they carry a signature, and a
    /// missing `message_id`, `correlation_id` or timestamp is minted rather
    /// than rejected (the crate-private `RequiredEnvelopeFields::Lenient`).
    /// Configuring this under [`hexeract_bus::VerificationPolicy::Required`]
    /// additionally switches unsigned deliveries to the stricter mode: see
    /// [`RabbitMqWorkerBuilder::envelope_security`].
    ///
    /// Held behind an [`Arc`] rather than by value because
    /// [`hexeract_bus::EnvelopeVerifier`] carries a `Mutex` for its
    /// key-refresh rate limit and is therefore never [`Clone`], while this
    /// config is.
    pub envelope_security: Option<Arc<InboundEnvelopeSecurity>>,
    /// Declare the consumed queue (durable, not exclusive, not auto-delete)
    /// at startup, before consuming. `false` (the default) leaves the queue
    /// to its operator.
    pub should_declare_queue: bool,
    /// Grace period granted to in-flight handlers after cancellation.
    pub shutdown_grace: Duration,
}

impl Default for RabbitMqWorkerConfig {
    fn default() -> Self {
        Self {
            ack_mode: AckMode::default(),
            max_attempts: DEFAULT_MAX_ATTEMPTS,
            prefetch: DEFAULT_PREFETCH,
            dead_letter_routing_key: None,
            retry_delay: DEFAULT_RETRY_DELAY,
            max_payload_bytes: DEFAULT_MAX_PAYLOAD_BYTES,
            max_buffered: None,
            metadata_limits: AmqpMetadataLimits::default(),
            envelope_security: None,
            should_declare_queue: false,
            shutdown_grace: DEFAULT_SHUTDOWN_GRACE,
        }
    }
}

/// Fluent builder for [`RabbitMqWorker`], symmetric with
/// `PgOutboxWorkerBuilder` from `hexeract-outbox-sql`.
///
/// This stays an object builder, unlike the `*Config` types of this crate,
/// because it carries more than settings: it owns the live
/// [`RabbitMqConnection`] and the registered handlers, which no `Default`
/// value could stand in for. The naming rule follows from that split: a value
/// of a config type is set through a `with_*` method, while a builder sets its
/// parts through the bare name (`queue`, `prefetch`, `ack_mode`).
pub struct RabbitMqWorkerBuilder {
    connection: RabbitMqConnection,
    queue: Option<String>,
    handlers: HashMap<&'static str, Arc<dyn ErasedHandler>>,
    config: RabbitMqWorkerConfig,
}

impl RabbitMqWorkerBuilder {
    /// Build a fresh builder backed by `connection`.
    #[must_use]
    pub fn new(connection: RabbitMqConnection) -> Self {
        Self {
            connection,
            queue: None,
            handlers: HashMap::new(),
            config: RabbitMqWorkerConfig::default(),
        }
    }

    /// Set the queue the worker will consume from.
    #[must_use]
    pub fn queue(mut self, name: impl Into<String>) -> Self {
        self.queue = Some(name.into());
        self
    }

    /// Declare the consumed queue (durable, not exclusive, not auto-delete)
    /// when the worker starts, before consuming.
    ///
    /// Without this call the worker never declares the queue it consumes: the
    /// queue belongs to the operator, who chooses its arguments (TTL, quorum,
    /// dead-lettering), and consuming a queue that does not exist fails.
    /// Opt in for a queue the worker may own outright.
    ///
    /// A queue already declared with other arguments makes
    /// [`RabbitMqWorker::run`] fail with the broker's `PRECONDITION_FAILED`,
    /// surfaced as a [`BusError`].
    #[must_use]
    pub fn declare_queue(mut self) -> Self {
        self.config.should_declare_queue = true;
        self
    }

    /// Register a typed handler for messages of type `M`.
    ///
    /// Registering twice for the same `M::MESSAGE_TYPE` silently
    /// replaces the previous entry.
    #[must_use]
    pub fn register_handler<M, H>(mut self, handler: H) -> Self
    where
        M: Message,
        H: Handler<M>,
    {
        let erased: Arc<dyn ErasedHandler> = Arc::new(TypedHandler::<M, H>::new(handler));
        self.handlers.insert(M::MESSAGE_TYPE, erased);
        self
    }

    /// Register a request handler: decodes `R`, runs the handler, and
    /// auto-publishes the typed reply (or an encoded error) to the request
    /// `reply_to`.
    ///
    /// The reply is published through a dedicated [`RabbitMqReplyPublisher`],
    /// built internally from `transport`'s connection, which ALWAYS targets
    /// the AMQP default exchange. `transport`'s own exchange is not used for
    /// replies; it only sources the connection, the pool size and the
    /// outbound envelope security. This confines a caller-supplied
    /// `reply_to` to the default exchange regardless of how the responder's
    /// application transport is configured, while still signing every reply
    /// exactly as `transport` signs its own publishes.
    ///
    /// Registering twice for the same `R::MESSAGE_TYPE` silently replaces
    /// the previous entry, same as [`Self::register_handler`].
    #[must_use]
    pub fn register_request_handler<R, H>(
        self,
        handler: H,
        transport: Arc<RabbitMqTransport>,
    ) -> Self
    where
        R: Request,
        H: RequestHandler<R>,
    {
        self.register_request_handler_with_counters(
            handler,
            transport,
            ResponderCounters::default(),
        )
    }

    /// Register a request handler and expose its responder rejection totals.
    ///
    /// Retain a clone of `counters` to observe requests rejected for an
    /// invalid `reply_to`, request identity, or protocol version before the
    /// domain handler runs.
    ///
    /// The reply is published through a dedicated [`RabbitMqReplyPublisher`],
    /// built internally from `transport`'s connection, which ALWAYS targets
    /// the AMQP default exchange. `transport`'s own exchange is not used for
    /// replies; it only sources the connection, the pool size and the
    /// outbound envelope security. This confines a caller-supplied
    /// `reply_to` to the default exchange regardless of how the responder's
    /// application transport is configured, while still signing every reply
    /// exactly as `transport` signs its own publishes.
    ///
    /// Registering twice for the same `R::MESSAGE_TYPE` silently replaces
    /// the previous entry, same as [`Self::register_handler`].
    #[must_use]
    #[allow(
        clippy::needless_pass_by_value,
        reason = "the Arc<RabbitMqTransport> mirrors register_request_handler and only its \
                  connection, pool size and outbound envelope security are read here"
    )]
    pub fn register_request_handler_with_counters<R, H>(
        mut self,
        handler: H,
        transport: Arc<RabbitMqTransport>,
        counters: ResponderCounters,
    ) -> Self
    where
        R: Request,
        H: RequestHandler<R>,
    {
        let replies = Arc::new(RabbitMqReplyPublisher::new(
            transport.pool().connection().clone(),
            transport.pool().max_size(),
            transport.outbound_envelope_security(),
        ));
        let erased: Arc<dyn ErasedHandler> = Arc::new(
            RepliedHandler::<R, H, RabbitMqReplyPublisher>::with_counters(
                handler, replies, counters,
            ),
        );
        self.handlers.insert(R::MESSAGE_TYPE, erased);
        self
    }

    /// Override the [`AckMode`] (default [`AckMode::Manual`]).
    #[must_use]
    pub fn ack_mode(mut self, mode: AckMode) -> Self {
        self.config.ack_mode = mode;
        self
    }

    /// Override the per-delivery `max_attempts` (default [`DEFAULT_MAX_ATTEMPTS`]).
    ///
    /// A worker with [`Self::envelope_security`] under [`AckMode::Manual`]
    /// must set it to 1, or [`Self::build`] fails (#514).
    #[must_use]
    pub fn max_attempts(mut self, n: u32) -> Self {
        self.config.max_attempts = n;
        self
    }

    /// Override the consumer prefetch (default [`DEFAULT_PREFETCH`]).
    ///
    /// Per-channel `basic.qos` bound on in-flight unacknowledged deliveries
    /// under [`AckMode::Manual`] and [`AckMode::AckOnReceive`]. Has no effect
    /// under [`AckMode::Unacknowledged`]: a `no_ack` consumer never
    /// acknowledges, so the broker applies no bound and the worker skips the
    /// `basic.qos` call entirely.
    #[must_use]
    pub fn prefetch(mut self, n: u16) -> Self {
        self.config.prefetch = n;
        self
    }

    /// Route exhausted deliveries to the durable dead-letter queue
    /// named `routing_key`, declared by the worker at startup and fed
    /// through a mandatory, confirmed and persistent publish.
    ///
    /// Without it, exhausted deliveries are dropped with a warning instead.
    #[must_use]
    pub fn dead_letter_routing_key(mut self, routing_key: impl Into<String>) -> Self {
        self.config.dead_letter_routing_key = Some(routing_key.into());
        self
    }

    /// Override the broker-side retry delay (default [`DEFAULT_RETRY_DELAY`]).
    ///
    /// The delay is enforced by the TTL of the wait queue the worker declares,
    /// and the TTL is baked into the queue arguments at declare time: changing
    /// the value for an existing wait queue makes the declaration fail with a
    /// broker precondition error, so delete the `<queue>.retry` queue first.
    #[must_use]
    pub fn retry_delay(mut self, delay: Duration) -> Self {
        self.config.retry_delay = delay;
        self
    }

    /// Override the maximum accepted payload size in bytes (default
    /// [`DEFAULT_MAX_PAYLOAD_BYTES`]).
    ///
    /// Broker bytes cross a trust boundary: any client allowed to publish to
    /// the queue controls the payload, so the worker rejects an oversize
    /// delivery before copying or deserializing it. The rejected delivery
    /// follows the same path as an undecodable one: routed to the dead-letter
    /// queue when one is configured, dropped with a warning otherwise.
    #[must_use]
    pub fn max_payload_bytes(mut self, bytes: usize) -> Self {
        self.config.max_payload_bytes = bytes;
        self
    }

    /// Bound the AMQP metadata this worker accepts from a delivery.
    ///
    /// Metadata crosses the same trust boundary as the payload, and
    /// [`Self::max_payload_bytes`] does not bound it: a tiny payload can carry
    /// a large field table. A delivery whose metadata exceeds these limits is
    /// rejected before any header is copied and before any typed handler runs.
    #[must_use]
    pub fn metadata_limits(mut self, limits: AmqpMetadataLimits) -> Self {
        self.config.metadata_limits = limits;
        self
    }

    /// Verify every inbound delivery against `security`.
    ///
    /// Under a [`hexeract_bus::VerificationPolicy::Required`] policy an
    /// unsigned delivery is additionally held to the stricter decode rule: a
    /// missing `message_id`, `correlation_id` or timestamp is rejected rather
    /// than minted.
    ///
    /// Under [`AckMode::Manual`] it requires `.max_attempts(1)`, or
    /// [`Self::build`] fails: a delivery retried through the wait queue
    /// cannot pass verification on redelivery until #514, under either
    /// policy, since a signed delivery is verified even under the opt-out.
    #[must_use]
    pub fn envelope_security(mut self, security: Arc<InboundEnvelopeSecurity>) -> Self {
        self.config.envelope_security = Some(security);
        self
    }

    /// Bound the number of in-flight deliveries to `n` under
    /// [`AckMode::Unacknowledged`], simulating prefetch for a `no_ack`
    /// consumer that the broker leaves unbounded.
    ///
    /// `n` must be at least 1: [`Self::build`] rejects zero with
    /// [`BusError::Internal`], because a zero bound could never admit a
    /// delivery. Omit the call for an unbounded `no_ack` consumer. Has no
    /// effect under the other ack modes, which already get broker-side flow
    /// control through `basic.qos`.
    ///
    /// A worker parked on a full bound still observes cancellation: it stops
    /// waiting for a slot as soon as the token fires and moves on to the
    /// shutdown drain.
    #[must_use]
    pub fn max_buffered(mut self, n: usize) -> Self {
        self.config.max_buffered = Some(n);
        self
    }

    /// Grace period granted to in-flight handlers after cancellation
    /// (default [`DEFAULT_SHUTDOWN_GRACE`]). Handlers still running when it
    /// expires are aborted and [`RabbitMqWorker::run`] returns
    /// [`BusError::ShutdownDrainTimedOut`].
    ///
    /// The same grace bounds the drain when `run` exits on an error such as a
    /// lost connection. It only covers handlers spawned by a bounded
    /// [`AckMode::Unacknowledged`] consumer (see [`Self::max_buffered`]); a
    /// handler dispatched inline is awaited without a bound.
    #[must_use]
    pub fn shutdown_grace(mut self, grace: Duration) -> Self {
        self.config.shutdown_grace = grace;
        self
    }

    /// Build the worker.
    ///
    /// # Errors
    ///
    /// Returns [`BusError::Internal`] if [`Self::queue`] was never
    /// called (a worker without a queue has nothing to consume), if
    /// [`Self::max_buffered`] was given zero, or if [`Self::envelope_security`]
    /// is set under [`AckMode::Manual`] with a `max_attempts` above one (the
    /// default is [`DEFAULT_MAX_ATTEMPTS`]): a retried signed delivery cannot
    /// pass verification until #514, so call `.max_attempts(1)`.
    pub fn build(self) -> Result<RabbitMqWorker, BusError> {
        let queue = require_queue(self.queue)?;
        require_positive_bound(self.config.max_buffered)?;
        require_single_attempt_under_envelope_security(
            self.config.envelope_security.is_some(),
            self.config.ack_mode,
            self.config.max_attempts,
        )?;
        Ok(RabbitMqWorker {
            connection: self.connection,
            queue,
            handlers: Arc::new(self.handlers),
            config: self.config,
        })
    }
}

/// Enforce the one setting [`RabbitMqWorkerBuilder`] cannot default.
///
/// Split out of [`RabbitMqWorkerBuilder::build`] so the rule holds under
/// test without a broker: the builder owns a live [`RabbitMqConnection`],
/// which cannot be constructed offline.
///
/// # Errors
///
/// Returns [`BusError::Internal`] when no queue was named. Omitting a
/// builder setting is a caller bug, not untrusted input, so it does not
/// surface as [`BusError::InvalidTopology`].
fn require_queue(queue: Option<String>) -> Result<String, BusError> {
    queue
        .ok_or_else(|| BusError::Internal("RabbitMqWorkerBuilder requires a queue name".to_owned()))
}

/// Reject a zero `max_buffered`, the one setting that has no meaning.
/// Twin of `require_queue`, testable without a broker.
///
/// # Errors
///
/// Returns [`BusError::Internal`] when the bound is zero.
fn require_positive_bound(max_buffered: Option<usize>) -> Result<(), BusError> {
    if max_buffered == Some(0) {
        return Err(BusError::Internal(
            "RabbitMqWorkerBuilder::max_buffered requires at least 1; \
             omit the call for a no_ack consumer without a bound"
                .to_owned(),
        ));
    }
    Ok(())
}

/// Refuse delayed retries for a worker that verifies inbound envelopes.
///
/// A retried copy goes through the `<queue>.retry` wait queue, where the
/// broker adds `x-death` headers and changes the routing key: a signed
/// delivery can no longer pass verification on redelivery and is quarantined
/// as poison, or dropped without a dead-letter queue (#514). The guard holds
/// under every [`VerificationPolicy`], since a signed delivery is verified
/// even under the opt-out, and only under [`AckMode::Manual`], the one mode
/// that republishes a failed delivery. Twin of `require_queue`, testable
/// without a broker.
///
/// # Errors
///
/// Returns [`BusError::Internal`] when envelope security is set, the ack
/// mode is [`AckMode::Manual`] and `max_attempts` exceeds one.
fn require_single_attempt_under_envelope_security(
    has_envelope_security: bool,
    ack_mode: AckMode,
    max_attempts: u32,
) -> Result<(), BusError> {
    if has_envelope_security && ack_mode == AckMode::Manual && max_attempts > 1 {
        return Err(BusError::Internal(format!(
            "RabbitMqWorkerBuilder::envelope_security requires max_attempts(1) under \
             AckMode::Manual, got {max_attempts}: a retried signed delivery cannot pass \
             verification and would be quarantined as poison, see #514"
        )));
    }
    Ok(())
}

/// Long-running consumer that dispatches deliveries to typed handlers.
///
/// Built through [`RabbitMqWorkerBuilder`]. [`Self::run`] drives the
/// consume loop until the supplied [`CancellationToken`] fires.
///
/// # Retry flow
///
/// In [`AckMode::Manual`], a failed delivery is republished to a
/// durable wait queue (`<queue>.retry`, declared by the worker at
/// startup) whose per-queue TTL enforces [`RabbitMqWorkerBuilder::retry_delay`]
/// and whose dead-letter route points back at the consumed queue. The
/// retry count travels in the [`RETRY_ATTEMPT_HEADER`] header the
/// worker stamps on every retry copy, with the broker-maintained
/// `x-death` count as a fallback (the larger of the two wins), so it
/// survives worker restarts and never lives in process memory. The
/// worker owns the count because RabbitMQ 4.x, and 3.13.0 to 3.13.2,
/// no longer interpret the `x-death` header a client republishes.
/// Once the count reaches `max_attempts` the delivery is published
/// to the configured dead-letter queue, declared by the worker at
/// startup and written with a mandatory, confirmed and persistent
/// publish, or dropped with a warning when no dead-letter queue is
/// configured.
pub struct RabbitMqWorker {
    connection: RabbitMqConnection,
    queue: String,
    handlers: Arc<HashMap<&'static str, Arc<dyn ErasedHandler>>>,
    config: RabbitMqWorkerConfig,
}

impl RabbitMqWorker {
    /// Run the consume loop until `cancel` fires.
    ///
    /// `Ok(())` means the loop stopped on cancellation and every in-flight
    /// handler finished within the grace period
    /// ([`RabbitMqWorkerBuilder::shutdown_grace`]), and nothing else: a
    /// consumer stream that ends while the token has
    /// not fired signals a lost connection or channel and surfaces as
    /// [`BusError::Connection`], so a supervisor can rebuild and
    /// restart the worker. Only fatal setup errors (channel open,
    /// `basic_qos`, consumed, wait and dead-letter queue declarations,
    /// `confirm_select`, `basic_consume`) return immediately.
    /// Per-delivery handler failures are absorbed by the retry /
    /// ack-mode policy, and transient broker errors on settling a
    /// delivery (`basic_ack` / `basic_nack`) are logged and never abort
    /// the loop. A retry or dead-letter publish that fails on a live
    /// channel nacks the delivery (requeuing transient failures, dropping
    /// unroutable ones) so its prefetch slot is freed and the consumer
    /// never silently stalls; a failed settle leaves the delivery for
    /// redelivery once the channel closes.
    ///
    /// # Shutdown
    ///
    /// Every delivery receives a child of `cancel` as `ctx.cancellation`, so
    /// a handler that selects on it sees the shutdown. On cancellation the
    /// worker stops consuming, then waits for the in-flight `no_ack`
    /// handlers for at most the grace period; the ones still running after
    /// it are aborted and `run` returns [`BusError::ShutdownDrainTimedOut`].
    /// A handler dispatched inline (an acknowledged mode, or `no_ack`
    /// without `max_buffered`) is awaited without a bound.
    ///
    /// When `run` instead exits on an error, such as a lost connection, it
    /// still drains the in-flight handlers for the same grace period,
    /// without cancelling them, and returns the original error: it takes
    /// precedence over any drain failure, which is only logged. Errors raised
    /// while setting the worker up, before the first delivery, return
    /// immediately since nothing is in flight.
    ///
    /// [`AckMode::Unacknowledged`] stays at-most-once even with a managed
    /// shutdown: the broker has already discarded a message the aborted
    /// handler was working on.
    ///
    /// # Recovery
    ///
    /// The worker never reconnects on its own: recovery belongs to
    /// the caller, which rebuilds every piece of broker state from
    /// scratch on each iteration. Re-creating the worker re-declares
    /// the wait and dead-letter queues, re-enables publisher confirms
    /// and re-subscribes the consumer.
    ///
    /// ```rust,no_run
    /// # use std::time::Duration;
    /// # use hexeract_bus_rabbitmq::{
    /// #     RabbitMqConnection, RabbitMqConnectionConfig, RabbitMqWorkerBuilder,
    /// # };
    /// # use tokio_util::sync::CancellationToken;
    /// # async fn supervise(uri: &str, cancel: CancellationToken) -> Result<(), hexeract_bus::BusError> {
    /// loop {
    ///     let config = RabbitMqConnectionConfig::default()
    ///         .with_retry_attempts(5)
    ///         .with_retry_base_delay(Duration::from_millis(500));
    ///     let connection = RabbitMqConnection::connect_with_config(uri, &config).await?;
    ///     let worker = RabbitMqWorkerBuilder::new(connection)
    ///         .queue("orders.received")
    ///         .build()?;
    ///     match worker.run(cancel.clone()).await {
    ///         Ok(()) => break,
    ///         Err(_) if cancel.is_cancelled() => break,
    ///         Err(err) => {
    ///             tracing::error!(error = %err, "bus worker stopped, restarting");
    ///             tokio::time::sleep(Duration::from_secs(1)).await;
    ///         }
    ///     }
    /// }
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// Returns [`BusError::Connection`] if the consumer channel
    /// cannot be opened or if the consumer stream ends before
    /// cancellation (lost connection or channel),
    /// [`BusError::Transport`] if the broker rejects a setup command
    /// (queue declaration, `confirm_select` or
    /// [`Channel::basic_consume`]), and
    /// [`BusError::ShutdownDrainTimedOut`] if handlers were still running
    /// when the shutdown grace period expired. The last one is not a
    /// connection failure: a supervisor must not restart on it when the
    /// token it passed is cancelled, which the example above checks.
    #[allow(clippy::too_many_lines)]
    pub async fn run(self, cancel: CancellationToken) -> Result<(), BusError> {
        let this = Arc::new(self);
        let channel = this.connection.create_channel().await?;
        if qos_applies(this.config.ack_mode) {
            channel
                .basic_qos(this.config.prefetch, BasicQosOptions::default())
                .await
                .map_err(|err| BusError::Transport(Box::new(err)))?;
        }
        // Opt-in only (`RabbitMqWorkerBuilder::declare_queue`): without it the
        // queue belongs to the operator and the worker never declares it.
        if this.config.should_declare_queue {
            Self::declare_consumed_queue(&channel, &this.queue).await?;
        }
        // The retry wait queue is specific to Manual mode (the only mode
        // that republishes failed deliveries for a delayed retry).
        if matches!(this.config.ack_mode, AckMode::Manual) {
            Self::declare_retry_queue(&channel, &this.queue, this.config.retry_delay).await?;
        }
        // Dead-letter setup and publisher confirms are independent of the
        // ack mode. They were previously gated on Manual, which silently
        // broke dead-lettering for AckOnReceive (the poison path publishes
        // to the DLQ for every ack mode) and made the retry copy's confirm
        // resolve as `NotRequested`. Enable confirms whenever a confirmed
        // publish can occur: Manual always republishes (retry copy), and
        // any mode with a dead-letter routing key publishes to the DLQ.
        let needs_confirms = matches!(this.config.ack_mode, AckMode::Manual)
            || this.config.dead_letter_routing_key.is_some();
        if let Some(dead_letter_queue) = this.config.dead_letter_routing_key.as_deref() {
            Self::declare_dead_letter_queue(&channel, dead_letter_queue).await?;
        }
        if needs_confirms {
            channel
                .confirm_select(ConfirmSelectOptions::default())
                .await
                .map_err(|err| BusError::Transport(Box::new(err)))?;
        }

        // Resolve application-side flow control. It is only meaningful for
        // a `no_ack` consumer; for every other mode `basic.qos` already
        // bounds in-flight deliveries broker-side.
        let flow_control = effective_bound(this.config.ack_mode, this.config.max_buffered)
            .map(BoundedInFlight::new);
        if matches!(this.config.ack_mode, AckMode::Unacknowledged) && flow_control.is_none() {
            tracing::warn!(
                queue = %this.queue,
                "rabbitmq worker running AckMode::Unacknowledged (no_ack) without max_buffered: \
                 no flow control is active, a fast producer with a slow handler can grow the \
                 client buffer without limit; set RabbitMqWorkerBuilder::max_buffered to bound it"
            );
        }

        let no_ack = matches!(this.config.ack_mode, AckMode::Unacknowledged);
        let mut consumer = channel
            .basic_consume(
                to_short_string(this.queue.as_str(), "queue name")?,
                to_short_string(
                    format!("hexeract-{}", Uuid::now_v7()).as_str(),
                    "consumer tag",
                )?,
                BasicConsumeOptions {
                    no_ack,
                    ..BasicConsumeOptions::default()
                },
                FieldTable::default(),
            )
            .await
            .map_err(|err| BusError::Transport(Box::new(err)))?;

        // Tracks in-flight no_ack dispatches so shutdown can drain them
        // instead of dropping them (#338), and aborts the ones that outlive
        // the grace period. Empty on the acked paths, where the drain
        // resolves immediately.
        let mut in_flight: JoinSet<()> = JoinSet::new();
        // Why the loop ended: `Ok` on cancellation, otherwise the error to
        // report once the in-flight handlers have been drained.
        let mut outcome: Result<(), BusError> = Ok(());

        loop {
            tokio::select! {
                () = cancel.cancelled() => {
                    tracing::info!(queue = %this.queue, "rabbitmq worker cancelled");
                    break;
                }
                Some(joined) = in_flight.join_next(), if !in_flight.is_empty() => {
                    report_join_failure(joined);
                }
                next = consumer.next() => {
                    let Some(item) = next else {
                        if !cancel.is_cancelled() {
                            outcome = Err(BusError::connection(
                                "rabbitmq consumer stream ended unexpectedly: connection or channel lost",
                                true,
                            ));
                        }
                        break;
                    };
                    match item {
                        Ok(delivery) => {
                            let cancellation = cancel.child_token();
                            if let Some(flow_control) = flow_control.as_ref() {
                                // Bounded path (no_ack only). Park until an
                                // in-flight slot is free, then dispatch on a
                                // spawned task that holds the permit until the
                                // handler completes, capping concurrency at the
                                // bound. The broker already removed the message
                                // (no_ack), so a dropped task never strands an
                                // unacked delivery and there is nothing to settle.
                                let permit = match flow_control.acquire(&cancel).await {
                                    Ok(Some(permit)) => permit,
                                    Ok(None) => break,
                                    Err(err) => {
                                        outcome = Err(err);
                                        break;
                                    }
                                };
                                let worker = Arc::clone(&this);
                                let channel = channel.clone();
                                in_flight.spawn(async move {
                                    let _permit = permit;
                                    let _ = worker.dispatch(&channel, delivery, cancellation).await;
                                });
                            } else {
                                let disposition =
                                    this.dispatch(&channel, delivery, cancellation).await;
                                if !disposition.keep_running() {
                                    break;
                                }
                            }
                        }
                        Err(err) => {
                            tracing::warn!(error = %err, "rabbitmq consumer stream error");
                        }
                    }
                }
            }
        }

        // The drain always runs, on cancellation and on error alike, and it
        // does not cancel on the error path: those handlers were already
        // removed from the broker (no_ack) and may still finish their work.
        let drained = drain_in_flight(&mut in_flight, this.config.shutdown_grace).await;
        match (outcome, drained) {
            (Err(err), Err(drain_err)) => {
                tracing::warn!(
                    error = %drain_err,
                    "rabbitmq worker shutdown drain failed while exiting on an earlier error"
                );
                Err(err)
            }
            (Err(err), Ok(())) => Err(err),
            (Ok(()), drained) => drained,
        }
    }

    /// Verify `envelope`, delivered to `destination`, against `envelope_security`,
    /// then, only once verification passes, apply [`AckMode::AckOnReceive`]'s
    /// settle-before-handler behaviour.
    ///
    /// Generic over the broker operations (`ack`, `reject`) so the ordering,
    /// verification always strictly before any settlement, is unit-testable
    /// without a broker, the same pattern [`Self::retry_core`] and
    /// [`Self::exhausted_core`] already use for the retry and poison paths.
    /// [`Self::dispatch`] is the only real caller, and its `Channel` cannot
    /// be constructed outside a live connection.
    ///
    /// No `envelope_security` configured is an unconditional pass: `verify`
    /// is never even reached, so a key source such a worker might otherwise
    /// carry elsewhere in the process is never touched, and the worker's
    /// behaviour is exactly what it was before an envelope's producer could
    /// be authenticated at all.
    ///
    /// A verification failure is handed to `reject`, the same poison path a
    /// decode failure already uses, and `ack` is never called for it: an
    /// [`AckMode::AckOnReceive`] worker must not settle a forged or
    /// rerouted envelope as a success. `ack` runs only once verification has
    /// passed, and its own failure still stops [`Self::dispatch`] short of
    /// the handler, matching the settle-before-handler contract.
    ///
    /// `observed_user_id` is the delivery's AMQP `user-id` property, read by
    /// the caller before this call: this function is deliberately never
    /// handed the `Delivery` itself, only the one property it needs, so a
    /// reviewer can see from the signature alone that nothing else about the
    /// delivery feeds this decision. When a principal was actually verified
    /// (`Some`, never true when `envelope_security` is `None` or the policy
    /// accepted an unsigned envelope) and `observed_user_id` is present, the
    /// two identities must agree, or the delivery is rejected exactly like a
    /// signature failure: a broker-authenticated connection publishing as one
    /// user while presenting a signature from another is not a case this
    /// worker can tell apart from a forgery. An absent `user-id` is never a
    /// rejection; the property is optional, and a producer that never sets it
    /// is unaffected. This check runs here, before the [`AckMode::AckOnReceive`]
    /// settle-before-handler branch below, for the same reason the signature
    /// check itself does: it is still establishing the producer's identity,
    /// and nothing that settles a delivery as a success may run before that
    /// identity is established.
    async fn verify_before_settlement<A, AF, R, RF>(
        envelope_security: Option<&InboundEnvelopeSecurity>,
        envelope: &hexeract_bus::BusEnvelope,
        destination: &str,
        observed_user_id: Option<&str>,
        ack_on_receive: bool,
        ack: A,
        reject: R,
    ) -> ControlFlow<DeliveryDisposition, Option<hexeract_bus::VerifiedPrincipal>>
    where
        A: FnOnce() -> AF,
        AF: Future<Output = DeliveryDisposition>,
        R: FnOnce(hexeract_bus::EnvelopeSecurityError) -> RF,
        RF: Future<Output = DeliveryDisposition>,
    {
        let principal = match envelope_security {
            None => None,
            Some(security) => match security.verify(envelope, destination).await {
                Ok(principal) => principal,
                Err(err) => return ControlFlow::Break(reject(err).await),
            },
        };

        if let (Some(principal), Some(user_id)) = (&principal, observed_user_id)
            && principal.issuer().as_str() != user_id
        {
            return ControlFlow::Break(
                reject(hexeract_bus::EnvelopeSecurityError::BrokerUserMismatch).await,
            );
        }

        if ack_on_receive {
            let disposition = ack().await;
            if !matches!(disposition, DeliveryDisposition::Settled) {
                return ControlFlow::Break(disposition);
            }
        }

        ControlFlow::Continue(principal)
    }

    #[allow(clippy::too_many_lines)]
    async fn dispatch(
        &self,
        channel: &Channel,
        delivery: Delivery,
        cancellation: CancellationToken,
    ) -> DeliveryDisposition {
        let envelope = match delivery_to_envelope(
            &delivery.properties,
            &delivery.data,
            self.config.max_payload_bytes,
            self.config.metadata_limits,
            derive_required_envelope_fields(self.config.envelope_security.as_deref()),
        ) {
            Ok(env) => env,
            Err(err) => return self.handle_poison(channel, &delivery, &err).await,
        };

        // The producer's identity is established before any settlement, so a
        // forged or rerouted envelope is never acknowledged as a success
        // under AckMode::AckOnReceive; see Self::verify_before_settlement.
        let ack_on_receive = matches!(self.config.ack_mode, AckMode::AckOnReceive);
        let observed_user_id = delivery
            .properties
            .user_id()
            .as_ref()
            .map(ShortString::as_str);
        let verification = Self::verify_before_settlement(
            self.config.envelope_security.as_deref(),
            &envelope,
            delivery.routing_key.as_str(),
            observed_user_id,
            ack_on_receive,
            || async {
                let ack = channel
                    .basic_ack(delivery.delivery_tag, BasicAckOptions::default())
                    .await
                    .map_err(|err| BusError::Transport(Box::new(err)));
                if let Err(err) = &ack {
                    tracing::warn!(
                        delivery_tag = delivery.delivery_tag,
                        error = %err,
                        "rabbitmq ack-on-receive failed; consumer continues, broker will redeliver"
                    );
                }
                DeliveryDisposition::from_settle_result(&ack)
            },
            |err| {
                let error = BusError::EnvelopeSecurity(err);
                let delivery = &delivery;
                async move { self.handle_poison(channel, delivery, &error).await }
            },
        )
        .await;

        let authentication = match verification {
            ControlFlow::Break(disposition) => return disposition,
            ControlFlow::Continue(principal) => {
                if let Some(principal) = &principal {
                    tracing::debug!(
                        issuer = %principal.issuer(),
                        key_id = %principal.key_id(),
                        "inbound envelope verified"
                    );
                }
                authentication_from_verification(
                    self.config.envelope_security.as_deref(),
                    principal.as_ref(),
                )
            }
        };

        let ctx = build_handler_context(&envelope, authentication, cancellation);
        let outcome = match self.handlers.get(envelope.message_type.as_str()) {
            Some(handler) => AssertUnwindSafe(handler.handle(&envelope, &ctx))
                .catch_unwind()
                .await
                .unwrap_or_else(|payload| {
                    let msg = panic_message(&payload);
                    tracing::error!(
                        message_type = %envelope.message_type,
                        panic = %msg,
                        "handler panicked; treating as delivery failure"
                    );
                    Err(BusError::Internal(format!("handler panicked: {msg}")))
                }),
            None => Err(BusError::MissingHandler {
                message_type: envelope.message_type.clone(),
            }),
        };

        match self.config.ack_mode {
            AckMode::Manual => {
                self.handle_manual_outcome(channel, &delivery, &envelope, outcome)
                    .await
            }
            AckMode::AckOnReceive => {
                if let Err(err) = outcome {
                    tracing::warn!(
                        message_type = %envelope.message_type,
                        error = %err,
                        "handler failed under AckMode::AckOnReceive, delivery already acked"
                    );
                }
                DeliveryDisposition::Settled
            }
            AckMode::Unacknowledged => {
                if let Err(err) = outcome {
                    tracing::warn!(
                        message_type = %envelope.message_type,
                        error = %err,
                        "handler failed under AckMode::Unacknowledged (no_ack), message already gone"
                    );
                }
                DeliveryDisposition::Settled
            }
        }
    }

    async fn handle_manual_outcome(
        &self,
        channel: &Channel,
        delivery: &Delivery,
        envelope: &hexeract_bus::BusEnvelope,
        outcome: Result<(), BusError>,
    ) -> DeliveryDisposition {
        match outcome {
            Ok(()) => {
                let ack = channel
                    .basic_ack(delivery.delivery_tag, BasicAckOptions::default())
                    .await
                    .map_err(|err| BusError::Transport(Box::new(err)));
                if let Err(err) = &ack {
                    tracing::warn!(
                        message_id = %envelope.message_id,
                        delivery_tag = delivery.delivery_tag,
                        error = %err,
                        "rabbitmq ack failed; consumer continues, broker will redeliver"
                    );
                }
                DeliveryDisposition::from_settle_result(&ack)
            }
            Err(err) => {
                let wait_queue = wait_queue_name(&self.queue);
                // The retry header and `x-death` are attacker-influenced;
                // clamp the saturating add so a forged count near
                // `u32::MAX` cannot overflow (panic in debug, wrap to 0
                // then retry forever in release).
                let current =
                    failed_attempt_count(&delivery.properties, &wait_queue).saturating_add(1);
                // A permanent delivery failure (no handler registered, or a
                // reply the broker could never deliver) can never succeed on
                // redelivery: retrying it through the wait queue only burns
                // the retry budget and adds broker traffic. Route it
                // straight to the exhausted path instead.
                let route = route_failure(&err, current, self.config.max_attempts);
                if err.is_permanent_delivery_failure() {
                    tracing::warn!(
                        message_type = %envelope.message_type,
                        message_id = %envelope.message_id,
                        error = %err,
                        "permanent delivery failure; routing delivery straight to dead-letter without retry"
                    );
                } else {
                    tracing::warn!(
                        message_type = %envelope.message_type,
                        message_id = %envelope.message_id,
                        attempt = current,
                        max_attempts = self.config.max_attempts,
                        error = %err,
                        "handler failed"
                    );
                }
                match route {
                    FailureRoute::Retry => {
                        self.schedule_retry(channel, delivery, envelope, &wait_queue, current)
                            .await
                    }
                    FailureRoute::DeadLetter { attempts } => {
                        self.handle_exhausted(channel, delivery, envelope, attempts)
                            .await
                    }
                }
            }
        }
    }

    /// Republish the failed delivery to the wait queue, then ack the
    /// original. The wait queue TTL plus its dead-letter route back to
    /// the consumed queue turn this into a broker-side delayed retry,
    /// so the consumer never sleeps and the count survives restarts.
    async fn schedule_retry(
        &self,
        channel: &Channel,
        delivery: &Delivery,
        envelope: &hexeract_bus::BusEnvelope,
        wait_queue: &str,
        attempt: u32,
    ) -> DeliveryDisposition {
        Self::retry_core(
            move || async move {
                let published =
                    Self::publish_to_wait_queue(channel, delivery, envelope, wait_queue, attempt)
                        .await;
                if let Err(err) = &published {
                    tracing::warn!(
                        message_id = %envelope.message_id,
                        delivery_tag = delivery.delivery_tag,
                        error = %err,
                        "rabbitmq retry publish failed; original nacked so the prefetch slot is freed, consumer continues"
                    );
                }
                published
            },
            move |requeue| async move {
                Self::nack_after_failed_publish(channel, delivery, requeue, "retry publish").await
            },
            move || async move {
                let ack = channel
                    .basic_ack(delivery.delivery_tag, BasicAckOptions::default())
                    .await
                    .map_err(|err| BusError::Transport(Box::new(err)));
                if let Err(err) = &ack {
                    tracing::warn!(
                        message_id = %envelope.message_id,
                        delivery_tag = delivery.delivery_tag,
                        error = %err,
                        "rabbitmq ack after retry publish failed; consumer continues, broker may redeliver a duplicate"
                    );
                }
                ack
            },
        )
        .await
    }

    /// Nack a delivery whose retry / dead-letter publish failed so its
    /// prefetch slot is released on a live channel.
    ///
    /// `requeue` decides whether the broker re-queues the delivery for
    /// another attempt or drops it (see
    /// [`Self::requeue_on_publish_failure`]). A failure to nack is logged
    /// and surfaced so the caller records [`DeliveryDisposition::LeftForRedelivery`].
    async fn nack_after_failed_publish(
        channel: &Channel,
        delivery: &Delivery,
        requeue: bool,
        context: &str,
    ) -> Result<(), BusError> {
        if let Some(pace) = Self::requeue_pace(requeue) {
            // Cadence the transient redelivery so a persistently failing
            // publish does not spin the broker in a hot loop (#336).
            tokio::time::sleep(pace).await;
        }
        let nacked = channel
            .basic_nack(
                delivery.delivery_tag,
                BasicNackOptions {
                    requeue,
                    ..BasicNackOptions::default()
                },
            )
            .await
            .map_err(|err| BusError::Transport(Box::new(err)));
        if let Err(err) = &nacked {
            tracing::warn!(
                delivery_tag = delivery.delivery_tag,
                requeue,
                error = %err,
                "rabbitmq nack after failed {context} failed; consumer continues"
            );
        }
        nacked
    }

    /// Whether a delivery whose retry / dead-letter publish failed should
    /// be requeued when nacked.
    ///
    /// AMQP brokers only redeliver an unacked delivery after the channel
    /// or connection closes, never on a live channel, so leaving the
    /// delivery unsettled permanently consumes a prefetch slot and stalls
    /// the consumer. The delivery must therefore be nacked. The requeue
    /// flag depends on why the publish failed:
    ///
    /// - [`BusError::Unroutable`]: the destination queue is gone, so
    ///   requeuing would loop forever against a permanently missing
    ///   target. Drop the delivery (`requeue: false`), matching the
    ///   documented no-dead-letter behaviour.
    /// - any other (transient transport) error: the failure is likely
    ///   recoverable, so requeue (`requeue: true`) for another attempt.
    const fn requeue_on_publish_failure(err: &BusError) -> bool {
        !matches!(err, BusError::Unroutable { .. })
    }

    /// How long to pace a requeue nack, if at all.
    ///
    /// A transient publish failure (`requeue == true`) is paced by
    /// [`REQUEUE_PACE`]; an unroutable drop (`requeue == false`) is never
    /// paced because the delivery leaves the queue instead of coming back.
    const fn requeue_pace(requeue: bool) -> Option<Duration> {
        if requeue { Some(REQUEUE_PACE) } else { None }
    }

    /// Publish-then-settle core of the retry path, generic over the
    /// broker operations so the ordering is unit-testable without a
    /// broker.
    ///
    /// The original delivery is only acked once the copy is safely in
    /// the wait queue. A failed publish does not leave the delivery
    /// unacked (that would starve the prefetch window on a live channel):
    /// instead `settle_on_publish_failure` nacks it, requeuing or
    /// dropping per [`Self::requeue_on_publish_failure`].
    async fn retry_core<P, PF, S, SF, A, AF>(
        publish_to_wait_queue: P,
        settle_on_publish_failure: S,
        ack: A,
    ) -> DeliveryDisposition
    where
        P: FnOnce() -> PF,
        PF: Future<Output = Result<(), BusError>>,
        S: FnOnce(bool) -> SF,
        SF: Future<Output = Result<(), BusError>>,
        A: FnOnce() -> AF,
        AF: Future<Output = Result<(), BusError>>,
    {
        if let Err(err) = publish_to_wait_queue().await {
            let requeue = Self::requeue_on_publish_failure(&err);
            return DeliveryDisposition::from_settle_result(
                &settle_on_publish_failure(requeue).await,
            );
        }
        DeliveryDisposition::from_settle_result(&ack().await)
    }

    /// Declare the durable wait queue `<queue>.retry` whose per-queue
    /// TTL enforces the retry delay and whose dead-letter route points
    /// back at the consumed queue.
    ///
    /// Declaration is idempotent for identical arguments; a different
    /// `retry_delay` makes the broker reject it with a precondition
    /// error (see [`RabbitMqWorkerBuilder::retry_delay`]).
    async fn declare_consumed_queue(channel: &Channel, queue: &str) -> Result<(), BusError> {
        channel
            .queue_declare(
                to_short_string(queue, "queue name")?,
                QueueDeclareOptions {
                    durable: true,
                    exclusive: false,
                    auto_delete: false,
                    ..QueueDeclareOptions::default()
                },
                FieldTable::default(),
            )
            .await
            .map_err(|err| BusError::Transport(Box::new(err)))?;
        Ok(())
    }

    async fn declare_retry_queue(
        channel: &Channel,
        queue: &str,
        retry_delay: Duration,
    ) -> Result<(), BusError> {
        let ttl_ms = i64::try_from(retry_delay.as_millis()).unwrap_or(i64::MAX);
        let mut args = FieldTable::default();
        args.insert(
            ShortString::from("x-message-ttl"),
            AMQPValue::LongLongInt(ttl_ms),
        );
        args.insert(
            ShortString::from("x-dead-letter-exchange"),
            AMQPValue::LongString("".into()),
        );
        args.insert(
            ShortString::from("x-dead-letter-routing-key"),
            AMQPValue::LongString(queue.into()),
        );
        channel
            .queue_declare(
                to_short_string(wait_queue_name(queue).as_str(), "wait queue name")?,
                QueueDeclareOptions {
                    durable: true,
                    ..QueueDeclareOptions::default()
                },
                args,
            )
            .await
            .map_err(|err| BusError::Transport(Box::new(err)))?;
        Ok(())
    }

    /// Declare the durable dead-letter queue so the dead-letter
    /// routing key always has a bound queue on the default exchange
    /// and an exhausted delivery can never be silently unroutable.
    ///
    /// Declaration is idempotent for identical arguments; a pre-
    /// existing queue with different arguments makes the broker
    /// reject the setup with a precondition error, surfacing the
    /// conflict at startup instead of losing messages at runtime.
    async fn declare_dead_letter_queue(channel: &Channel, queue: &str) -> Result<(), BusError> {
        channel
            .queue_declare(
                to_short_string(queue, "dead-letter queue name")?,
                QueueDeclareOptions {
                    durable: true,
                    ..QueueDeclareOptions::default()
                },
                FieldTable::default(),
            )
            .await
            .map_err(|err| BusError::Transport(Box::new(err)))?;
        Ok(())
    }

    /// Whether the poison path settles with `basic_nack` instead of
    /// `basic_ack`.
    ///
    /// A manual consume without an application-level dead-letter queue
    /// nacks without requeue so a broker-level dead-letter exchange
    /// configured on the queue still receives the delivery. Every other
    /// combination acks: either the dead-letter copy is already safely
    /// queued, or the consume was ack-on-receive and its contract is
    /// at-most-once anyway.
    fn poison_settles_with_nack(ack_mode: AckMode, has_dead_letter: bool) -> bool {
        matches!(ack_mode, AckMode::Manual) && !has_dead_letter
    }

    /// Settle a delivery that failed to decode into an envelope: an
    /// oversize payload, a missing AMQP `type` property, a rejected
    /// envelope signature, or any other decode or verification failure.
    ///
    /// When `dead_letter_routing_key` is configured the raw delivery is
    /// routed to the dead-letter queue through the same mandatory,
    /// confirmed and persistent publish as an exhausted delivery, so a
    /// poison message is never silently lost; a failed publish nacks the
    /// delivery (requeuing transient failures, dropping unroutable ones)
    /// so its prefetch slot is freed rather than left to stall the
    /// consumer. Without a dead-letter queue the delivery is dropped with
    /// a warning. An `Unacknowledged` consume is already settled by the
    /// broker, so the dead-letter copy is best-effort.
    async fn handle_poison(
        &self,
        channel: &Channel,
        delivery: &Delivery,
        err: &BusError,
    ) -> DeliveryDisposition {
        let dead_letter = self.config.dead_letter_routing_key.as_deref();
        // The error itself carries only a reason and sizes, never a header key
        // or value, a signature or a payload, so logging it cannot echo
        // whatever the worker just refused.
        let needs_sanitized_copy = needs_sanitized_quarantine(err);
        log_poison_rejection(
            delivery.delivery_tag,
            err,
            dead_letter.is_some(),
            needs_sanitized_copy,
        );

        // A metadata violation or an envelope-security rejection is
        // quarantined with rebuilt properties; every other poison delivery
        // keeps its original properties as before.
        let quarantine_properties = || {
            if needs_sanitized_copy {
                properties_without_headers(&delivery.properties)
            } else {
                delivery.properties.clone()
            }
        };

        if matches!(self.config.ack_mode, AckMode::Unacknowledged) {
            if let Some(routing_key) = dead_letter {
                let published = self
                    .publish_dead_letter(
                        channel,
                        quarantine_properties(),
                        &delivery.data,
                        routing_key,
                    )
                    .await;
                if let Err(err) = &published {
                    tracing::error!(
                        delivery_tag = delivery.delivery_tag,
                        error = %err,
                        "rabbitmq dead-letter publish of poison delivery failed; delivery lost (no_ack consume)"
                    );
                }
            }
            return DeliveryDisposition::Settled;
        }

        let settle_with_nack =
            Self::poison_settles_with_nack(self.config.ack_mode, dead_letter.is_some());
        Self::exhausted_core(
            dead_letter.map(|routing_key| {
                move || async move {
                    let published = self
                        .publish_dead_letter(
                            channel,
                            quarantine_properties(),
                            &delivery.data,
                            routing_key,
                        )
                        .await;
                    if let Err(err) = &published {
                        tracing::error!(
                            delivery_tag = delivery.delivery_tag,
                            error = %err,
                            "rabbitmq dead-letter publish of poison delivery failed; original nacked so the prefetch slot is freed, consumer continues"
                        );
                    }
                    published
                }
            }),
            move |requeue| async move {
                Self::nack_after_failed_publish(
                    channel,
                    delivery,
                    requeue,
                    "dead-letter publish of poison delivery",
                )
                .await
            },
            move || async move {
                let settled = if settle_with_nack {
                    channel
                        .basic_nack(
                            delivery.delivery_tag,
                            BasicNackOptions {
                                requeue: false,
                                ..BasicNackOptions::default()
                            },
                        )
                        .await
                } else {
                    channel
                        .basic_ack(delivery.delivery_tag, BasicAckOptions::default())
                        .await
                }
                .map_err(|err| BusError::Transport(Box::new(err)));
                if let Err(err) = &settled {
                    tracing::warn!(
                        delivery_tag = delivery.delivery_tag,
                        error = %err,
                        "rabbitmq settle of poison delivery failed; consumer continues"
                    );
                }
                settled
            },
        )
        .await
    }

    async fn handle_exhausted(
        &self,
        channel: &Channel,
        delivery: &Delivery,
        envelope: &hexeract_bus::BusEnvelope,
        current: u32,
    ) -> DeliveryDisposition {
        if self.config.dead_letter_routing_key.is_none() {
            tracing::warn!(
                message_type = %envelope.message_type,
                message_id = %envelope.message_id,
                attempts = current,
                "delivery dropped after exhausting retry budget"
            );
        }
        Self::exhausted_core(
            self.config
                .dead_letter_routing_key
                .as_deref()
                .map(|routing_key| {
                    move || async move {
                        let published = self
                            .publish_dead_letter(
                                channel,
                                delivery.properties.clone(),
                                &envelope.payload,
                                routing_key,
                            )
                            .await;
                        if let Err(err) = &published {
                            tracing::error!(
                                message_type = %envelope.message_type,
                                message_id = %envelope.message_id,
                                delivery_tag = delivery.delivery_tag,
                                error = %err,
                                "rabbitmq dead-letter publish failed; original nacked so the prefetch slot is freed, consumer continues"
                            );
                        }
                        published
                    }
                }),
            move |requeue| async move {
                Self::nack_after_failed_publish(channel, delivery, requeue, "dead-letter publish")
                    .await
            },
            move || async move {
                let ack = channel
                    .basic_ack(delivery.delivery_tag, BasicAckOptions::default())
                    .await
                    .map_err(|err| BusError::Transport(Box::new(err)));
                if let Err(err) = &ack {
                    tracing::warn!(
                        message_id = %envelope.message_id,
                        delivery_tag = delivery.delivery_tag,
                        error = %err,
                        "rabbitmq ack after dead-letter failed; consumer continues, broker will redeliver"
                    );
                }
                ack
            },
        )
        .await
    }

    /// Dead-letter-then-settle core of the exhausted path, generic over
    /// the broker operations so the ordering is unit-testable without
    /// a broker.
    ///
    /// A `None` dead-letter means no routing key is configured and the
    /// delivery is dropped via the `ack`/nack closure. When the
    /// dead-letter publish fails the delivery is not left unsettled
    /// (which would starve the prefetch window on a live channel):
    /// `settle_on_publish_failure` nacks it, requeuing or dropping per
    /// [`Self::requeue_on_publish_failure`].
    async fn exhausted_core<P, PF, S, SF, A, AF>(
        dead_letter: Option<P>,
        settle_on_publish_failure: S,
        ack: A,
    ) -> DeliveryDisposition
    where
        P: FnOnce() -> PF,
        PF: Future<Output = Result<(), BusError>>,
        S: FnOnce(bool) -> SF,
        SF: Future<Output = Result<(), BusError>>,
        A: FnOnce() -> AF,
        AF: Future<Output = Result<(), BusError>>,
    {
        if let Some(publish) = dead_letter
            && let Err(err) = publish().await
        {
            let requeue = Self::requeue_on_publish_failure(&err);
            return DeliveryDisposition::from_settle_result(
                &settle_on_publish_failure(requeue).await,
            );
        }
        DeliveryDisposition::from_settle_result(&ack().await)
    }

    /// Republish a failed delivery to the wait queue with a mandatory,
    /// confirmed and persistent publish.
    ///
    /// The retry copy is forced to `delivery_mode` 2 so a transient
    /// original is not lost on a broker restart mid-retry, and the
    /// publisher confirm is awaited so the original is only acked once
    /// the broker has stored the copy: dropping the confirm (the prior
    /// behaviour) acked the original before the copy was durable, losing
    /// the message and violating the at-least-once contract. The publish
    /// is `mandatory` so a missing wait queue surfaces as
    /// [`BusError::Unroutable`] instead of being silently discarded.
    ///
    /// Only this republished copy carries the normalised message identity
    /// (see [`properties_with_effective_identity`]). A `basic_nack` with
    /// `requeue: true` makes the broker hand back the original message,
    /// whose properties cannot be modified, so that path keeps an unstable
    /// identity for a delivery that supplied no parseable UUID.
    async fn publish_to_wait_queue(
        channel: &Channel,
        delivery: &Delivery,
        envelope: &hexeract_bus::BusEnvelope,
        wait_queue: &str,
        attempt: u32,
    ) -> Result<(), BusError> {
        let routing_key = to_short_string(wait_queue, "wait queue name")?;
        let confirmation = channel
            .basic_publish(
                ShortString::from(""),
                routing_key,
                BasicPublishOptions {
                    mandatory: true,
                    ..BasicPublishOptions::default()
                },
                &delivery.data,
                with_retry_attempt(
                    properties_with_effective_identity(&delivery.properties, envelope),
                    attempt,
                )
                .with_delivery_mode(2),
            )
            .await
            .map_err(|err| BusError::Transport(Box::new(err)))?
            .await
            .map_err(|err| BusError::Transport(Box::new(err)))?;
        crate::confirm::confirmation_to_result(confirmation, "retry publish", wait_queue)
    }

    /// Publish a delivery's payload to the dead-letter queue with a
    /// mandatory, confirmed and persistent publish.
    ///
    /// The copy is forced to `delivery_mode` 2 so it survives a broker
    /// restart even when the original delivery was transient. Success
    /// requires a broker ack without a returned message; every other
    /// confirmation surfaces as an error so the caller leaves the
    /// original delivery unacked for redelivery.
    async fn publish_dead_letter(
        &self,
        channel: &Channel,
        properties: BasicProperties,
        payload: &[u8],
        routing_key: &str,
    ) -> Result<(), BusError> {
        let confirmation = channel
            .basic_publish(
                ShortString::from(""),
                to_short_string(routing_key, "dead-letter routing key")?,
                BasicPublishOptions {
                    mandatory: true,
                    ..BasicPublishOptions::default()
                },
                payload,
                properties.with_delivery_mode(2),
            )
            .await
            .map_err(|err| BusError::Transport(Box::new(err)))?
            .await
            .map_err(|err| BusError::Transport(Box::new(err)))?;
        crate::confirm::confirmation_to_result(confirmation, "dead-letter publish", routing_key)
    }
}

/// Log a poison delivery's rejection at the point it is settled.
///
/// Split out of [`RabbitMqWorker::handle_poison`] so the log line's field set
/// is unit-testable without a live `Channel`: `err` is the only field whose
/// content this worker did not choose itself, and every
/// [`BusError`] variant that reaches here (in particular
/// [`BusError::EnvelopeSecurity`]) renders a reason and, at most, bounded
/// sizes or identifiers, never a header key, a header value, a signature, a
/// signing key or a payload. Everything else logged is a size or a
/// caller-controlled flag, not data read from the delivery.
fn log_poison_rejection(
    delivery_tag: u64,
    err: &BusError,
    dead_letter: bool,
    needs_sanitized_copy: bool,
) {
    tracing::warn!(
        delivery_tag,
        error = %err,
        dead_letter,
        sanitized_metadata = needs_sanitized_copy,
        "rabbitmq delivery failed to decode before dispatch"
    );
}

/// Where a failed manual-acknowledgement delivery goes next.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FailureRoute {
    /// Republish through the wait queue for another attempt.
    Retry,
    /// Settle through the exhausted path after `attempts` attempts.
    DeadLetter {
        /// Number of attempts already spent, forwarded to `handle_exhausted`.
        attempts: u32,
    },
}

/// Decide the route of a failed delivery from its error and attempt count.
///
/// A permanent delivery failure (see [`BusError::is_permanent_delivery_failure`])
/// is routed straight to dead-letter with `attempts: 0`, regardless of
/// `attempt`: no retry could ever have succeeded, so none was spent.
/// Otherwise the ordinary retry budget applies.
fn route_failure(error: &BusError, attempt: u32, max_attempts: u32) -> FailureRoute {
    if error.is_permanent_delivery_failure() {
        FailureRoute::DeadLetter { attempts: 0 }
    } else if attempt < max_attempts {
        FailureRoute::Retry
    } else {
        FailureRoute::DeadLetter { attempts: attempt }
    }
}

/// Rebuild `properties` with an empty field table, keeping the bounded core
/// AMQP fields a quarantined message still needs to be diagnosed and routed.
///
/// Used for the dead-letter copy of a delivery rejected for its metadata or
/// its envelope signature (see [`needs_sanitized_quarantine`]). Cloning the
/// original properties would republish the very field table the worker just
/// refused, handing the sender a way to place unbounded or unauthenticated
/// metadata in the dead-letter queue and in whatever consumes it. Every field
/// copied here is a bounded scalar the AMQP frame itself constrains.
///
/// `user-id` is deliberately never copied, unlike every other field here.
/// The test for inclusion in this function is not only "is this field
/// bounded in size", it is also "does republishing this field commit this
/// worker's own connection to anything the broker will enforce". Every field
/// above is descriptive: a broker never rejects a republish because
/// `message-id` or `content-type` has a particular value. `user-id` is not
/// descriptive, it is an assertion the broker checks on every `basic.publish`:
/// the connecting client must be authenticated as exactly that user, or the
/// broker closes the channel with `PRECONDITION_FAILED`. The worker
/// republishing a quarantine copy authenticates as itself, not as whatever
/// issuer signed (or claimed to sign) the original envelope, so carrying
/// `user-id` forward would make the dead-letter publish fail precisely when
/// this function exists to handle it: a delivery whose signed issuer does not
/// match its `user-id` is exactly what the envelope-security rejection this
/// function serves is for.
///
/// The broker's own `x-death` history goes with the rest of the table, so a
/// quarantined copy replayed from the dead-letter queue starts its retry count
/// from zero (see [`failed_attempt_count`]). That is the intended trade: the history is
/// attacker-supplied metadata like any other entry, and a replayed message
/// whose metadata is still invalid is refused again before a handler runs, so
/// a reset counter cannot turn into an unbounded retry loop.
fn properties_without_headers(properties: &BasicProperties) -> BasicProperties {
    let mut rebuilt = BasicProperties::default();
    if let Some(content_type) = properties.content_type() {
        rebuilt = rebuilt.with_content_type(content_type.clone());
    }
    if let Some(content_encoding) = properties.content_encoding() {
        rebuilt = rebuilt.with_content_encoding(content_encoding.clone());
    }
    if let Some(delivery_mode) = properties.delivery_mode() {
        rebuilt = rebuilt.with_delivery_mode(*delivery_mode);
    }
    if let Some(priority) = properties.priority() {
        rebuilt = rebuilt.with_priority(*priority);
    }
    if let Some(correlation_id) = properties.correlation_id() {
        rebuilt = rebuilt.with_correlation_id(correlation_id.clone());
    }
    if let Some(reply_to) = properties.reply_to() {
        rebuilt = rebuilt.with_reply_to(reply_to.clone());
    }
    if let Some(expiration) = properties.expiration() {
        rebuilt = rebuilt.with_expiration(expiration.clone());
    }
    if let Some(message_id) = properties.message_id() {
        rebuilt = rebuilt.with_message_id(message_id.clone());
    }
    if let Some(timestamp) = properties.timestamp() {
        rebuilt = rebuilt.with_timestamp(*timestamp);
    }
    if let Some(kind) = properties.kind() {
        rebuilt = rebuilt.with_type(kind.clone());
    }
    if let Some(app_id) = properties.app_id() {
        rebuilt = rebuilt.with_app_id(app_id.clone());
    }
    if let Some(cluster_id) = properties.cluster_id() {
        rebuilt = rebuilt.with_cluster_id(cluster_id.clone());
    }
    rebuilt.with_headers(FieldTable::default())
}

/// Return `properties` carrying the envelope's effective identifiers.
///
/// `delivery_to_envelope` mints a UUID for a `message_id` or a
/// `correlation_id` the delivery did not supply, or supplied unparseable,
/// and that identifier exists only in the in-memory envelope. The retry
/// copy republishes the original properties, so without this the next
/// attempt mints a different identifier and one logical message changes
/// identity on every attempt, breaking correlation, trace continuity,
/// deduplication and any handler idempotency keyed by `message_id` (#427).
///
/// The returned copy differs from `properties` in `message_id` and
/// `correlation_id` only, and only where the delivery carried no
/// parseable UUID: a producer-supplied UUID round-trips verbatim, because
/// the envelope already holds the value parsed from that same property.
///
/// Everything else is preserved, the field table above all. That table
/// carries the broker's `x-death` history, the fallback source of the retry
/// count (see [`failed_attempt_count`]), and the base the worker header is
/// written onto (see [`with_retry_attempt`]), so this deliberately clones rather than
/// rebuilding field by field the way [`properties_without_headers`] does:
/// that function ends on `with_headers(FieldTable::default())`, which is
/// the right trade for a quarantined copy and would turn a retry bounded
/// by `max_attempts` into an endless loop here.
///
/// Writing these fields never overwrites a signed value. A signature over
/// the envelope forces the strict identifier policy, under which nothing
/// is minted at all, so the only deliveries whose properties change here
/// are the unsigned ones that supplied no identifier of their own.
fn properties_with_effective_identity(
    properties: &BasicProperties,
    envelope: &hexeract_bus::BusEnvelope,
) -> BasicProperties {
    let mut copy = properties.clone();
    if !is_parseable_uuid(properties.message_id().as_ref()) {
        copy = copy.with_message_id(envelope.message_id.to_string().into());
    }
    if !is_parseable_uuid(properties.correlation_id().as_ref()) {
        copy = copy.with_correlation_id(envelope.correlation_id.to_string().into());
    }
    copy
}

/// Whether an AMQP identifier property holds a value `Uuid::parse_str`
/// accepts.
///
/// This is the question [`delivery_to_envelope`] answers before it mints a
/// replacement, so the retry copy rewrites a property under exactly the
/// same condition and leaves a producer's own spelling untouched.
fn is_parseable_uuid(property: Option<&ShortString>) -> bool {
    property.is_some_and(|raw| Uuid::parse_str(raw.as_str()).is_ok())
}

/// Name of the wait queue paired with `queue`.
pub(crate) fn wait_queue_name(queue: &str) -> String {
    format!("{queue}{RETRY_QUEUE_SUFFIX}")
}

/// Wait for every task in `in_flight`, bounded by `grace`; abort the rest.
///
/// Used at shutdown of a `no_ack` consumer: those deliveries are already
/// removed from the broker, so a dropped in-flight task would silently lose a
/// message. Draining lets each handler run to completion instead (#338), and
/// the grace keeps a wedged handler from blocking shutdown forever.
///
/// # Errors
///
/// Returns [`BusError::ShutdownDrainTimedOut`] naming the aborted count.
async fn drain_in_flight(in_flight: &mut JoinSet<()>, grace: Duration) -> Result<(), BusError> {
    let drained = tokio::time::timeout(grace, async {
        while let Some(joined) = in_flight.join_next().await {
            report_join_failure(joined);
        }
    })
    .await;
    if drained.is_ok() {
        return Ok(());
    }
    // Count the tasks the abort actually stopped: one that finished at the
    // deadline but was not yet joined completed its work and is not abandoned.
    in_flight.abort_all();
    let mut abandoned = 0;
    while let Some(joined) = in_flight.join_next().await {
        match joined {
            Err(err) if err.is_cancelled() => abandoned += 1,
            other => report_join_failure(other),
        }
    }
    if abandoned == 0 {
        return Ok(());
    }
    tracing::warn!(
        abandoned,
        ?grace,
        "rabbitmq worker shutdown drain timed out; the remaining handlers were aborted"
    );
    Err(BusError::ShutdownDrainTimedOut { abandoned, grace })
}

/// Log a handler task that ended in a panic.
///
/// `dispatch` already catches handler panics, so this only fires for a panic
/// outside the handler. An aborted task is the drain's own doing and is not
/// reported.
fn report_join_failure(joined: Result<(), tokio::task::JoinError>) {
    if let Err(err) = joined
        && err.is_panic()
    {
        tracing::warn!(error = %err, "rabbitmq worker in-flight task panicked");
    }
}

/// Read the broker-maintained retry count from the `x-death` header.
///
/// Each time the broker dead-letters a message it appends or updates
/// an entry in `x-death`; the entry whose `queue` is the wait queue
/// and whose `reason` is `expired` counts the completed retry cycles.
/// Returns 0 when the header or the entry is absent (first attempt).
pub(crate) fn death_count(props: &BasicProperties, wait_queue: &str) -> u32 {
    let Some(headers) = props.headers().as_ref() else {
        return 0;
    };
    let Some(AMQPValue::FieldArray(deaths)) = headers.inner().get("x-death") else {
        return 0;
    };
    for death in deaths.as_slice() {
        let AMQPValue::FieldTable(entry) = death else {
            continue;
        };
        let fields = entry.inner();
        let queue_matches = matches!(
            fields.get("queue"),
            Some(AMQPValue::LongString(q)) if q.as_bytes() == wait_queue.as_bytes()
        );
        let reason_matches = matches!(
            fields.get("reason"),
            Some(AMQPValue::LongString(r)) if r.as_bytes() == b"expired"
        );
        if queue_matches
            && reason_matches
            && let Some(AMQPValue::LongLongInt(count)) = fields.get("count")
        {
            // `x-death` is an ordinary header any producer can forge:
            // a negative or huge count must not poison the retry
            // counter. Clamp negatives to 0 before the conversion so
            // `try_from` never maps a forged negative to `u32::MAX`.
            return u32::try_from(count.max(&0).to_owned()).unwrap_or(u32::MAX);
        }
    }
    0
}

/// Failed attempts so far: the larger of the worker header and the
/// `x-death` expired count of the wait queue, clamped as in #218.
pub(crate) fn failed_attempt_count(props: &BasicProperties, wait_queue: &str) -> u32 {
    death_count(props, wait_queue).max(retry_attempt_count(props))
}

/// Value of [`RETRY_ATTEMPT_HEADER`]; 0 when absent or not a long-long-int,
/// negatives clamped to 0, saturating at `u32::MAX`.
pub(crate) fn retry_attempt_count(props: &BasicProperties) -> u32 {
    let Some(headers) = props.headers().as_ref() else {
        return 0;
    };
    match headers.inner().get(RETRY_ATTEMPT_HEADER) {
        // The header is an ordinary one any producer can forge: clamp a
        // negative to 0 before the conversion, as `death_count` does.
        Some(AMQPValue::LongLongInt(count)) => u32::try_from((*count).max(0)).unwrap_or(u32::MAX),
        _ => 0,
    }
}

/// Copy of `properties` whose table carries `attempt` under
/// [`RETRY_ATTEMPT_HEADER`], overwriting any forged value, every other entry kept.
fn with_retry_attempt(properties: BasicProperties, attempt: u32) -> BasicProperties {
    let mut table = properties.headers().clone().unwrap_or_default();
    table.insert(
        ShortString::from(RETRY_ATTEMPT_HEADER),
        AMQPValue::LongLongInt(i64::from(attempt)),
    );
    properties.with_headers(table)
}

/// How strictly the AMQP properties covered by a signature must be present.
///
/// The policy only ever governs an *unsigned* delivery: a signed one always
/// demands its covered fields regardless of this setting, because a
/// derogation that let a present signature ride over a missing field would
/// make the signature unverifiable rather than optional. See
/// [`delivery_to_envelope`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) enum RequiredEnvelopeFields {
    /// Mint a fresh identifier or timestamp when the wire omits one.
    #[default]
    Lenient,
    /// Reject a delivery that omits any field a signature would cover.
    Strict,
}

/// Derive how strictly an *unsigned* delivery's AMQP properties must be
/// present, from the worker's configured inbound envelope security.
///
/// No configured security derives [`RequiredEnvelopeFields::Lenient`]: a
/// worker that never opted into envelope security keeps exactly its
/// behaviour from before this configuration existed. Once security is
/// configured, the policy's own
/// [`hexeract_bus::VerificationPolicy::allows_unauthenticated_envelopes`]
/// decides: this crate cannot even name a policy
/// [`hexeract_bus::VerificationPolicy`] does not yet expose, since the type
/// is `#[non_exhaustive]`, so the strict-by-default
/// reasoning for a future variant has to live where the enum is exhaustive,
/// with the type itself, not here as a catch-all this crate would have to
/// guess the side of. A signed delivery is already held to `Strict`
/// regardless of this value (see [`delivery_to_envelope`]), so this choice
/// only ever governs an unsigned one, and a policy that allows
/// unauthenticated envelopes accepts an unsigned delivery without verifying
/// it at all: minting a fresh `message_id`, `correlation_id` or
/// `published_at` for such a delivery is harmless, since there is no
/// signature left for a minted value to invalidate.
pub(crate) fn derive_required_envelope_fields(
    envelope_security: Option<&InboundEnvelopeSecurity>,
) -> RequiredEnvelopeFields {
    match envelope_security {
        None => RequiredEnvelopeFields::Lenient,
        Some(security) if security.policy().allows_unauthenticated_envelopes() => {
            RequiredEnvelopeFields::Lenient
        }
        Some(_) => RequiredEnvelopeFields::Strict,
    }
}

/// Rebuild a [`hexeract_bus::BusEnvelope`] from one AMQP delivery.
///
/// An identifier minted here for a missing or unparseable `message_id` or
/// `correlation_id` is persisted on the retry copy (see
/// [`properties_with_effective_identity`]), so it is stable from the first
/// attempt to the last.
///
/// Shared by the consumer worker and the reply inbox so both reconstruct a
/// delivery identically and, more importantly, bound it identically: a path
/// that decoded on weaker limits than the other would be a bypass of the
/// stricter one.
///
/// Both bounds are checked before anything is copied out of the delivery.
/// `max_payload_bytes` caps the message body; `metadata_limits` caps the AMQP
/// field table, which the payload cap does not cover, since a tiny payload can
/// still carry a large table.
///
/// `required_fields` governs only an unsigned delivery. A delivery carrying
/// the security signature header is always held to
/// [`RequiredEnvelopeFields::Strict`], because the signature covers
/// `message_id`, `correlation_id` and `published_at`: minting a replacement
/// for any of them would make the signature verify against values the
/// consumer just invented rather than the ones the publisher signed.
///
/// # Errors
///
/// Returns [`BusError::PayloadTooLarge`] when the body exceeds
/// `max_payload_bytes`, [`BusError::MetadataLimitExceeded`] or
/// [`BusError::InvalidMetadata`] when the field table violates
/// `metadata_limits`, [`BusError::InvalidTopology`] when the delivery carries
/// no AMQP `type` property to derive a `message_type` from, and
/// [`BusError::EnvelopeSecurity`] when a signed delivery, or an unsigned one
/// under [`RequiredEnvelopeFields::Strict`], has a problem with
/// `message_id`, `correlation_id` or its `timestamp` property (reported as
/// `published_at`, the name of the field in the signature's canonical
/// representation): [`hexeract_bus::EnvelopeSecurityError::MissingRequiredField`]
/// when the property is absent, or
/// [`hexeract_bus::EnvelopeSecurityError::MalformedRequiredField`] when
/// `message_id` or `correlation_id` is present but does not parse as a
/// UUID. `published_at` has no malformed case: the AMQP `timestamp`
/// property is a typed integer, so it can only be absent, never unparsable.
pub(crate) fn delivery_to_envelope(
    props: &BasicProperties,
    payload: &[u8],
    max_payload_bytes: usize,
    metadata_limits: AmqpMetadataLimits,
    required_fields: RequiredEnvelopeFields,
) -> Result<hexeract_bus::BusEnvelope, BusError> {
    use std::time::SystemTime;

    if payload.len() > max_payload_bytes {
        return Err(BusError::PayloadTooLarge {
            size: payload.len(),
            max: max_payload_bytes,
        });
    }

    // Metadata is measured before anything is cloned out of the delivery, so
    // an oversized field table costs a walk over memory `lapin` already
    // decoded rather than a second copy of it in an envelope.
    let (headers, protocol_headers) = decode_headers(props.headers().as_ref(), metadata_limits)?;

    // A signature covers `message_id`, `correlation_id` and `published_at`,
    // so a signed delivery must never let a missing field through under a
    // lenient policy: the policy only ever gets to decide the fate of an
    // *unsigned* delivery.
    let signature_present =
        protocol_headers.contains_key(hexeract_bus::envelope_security::protocol::SIGNATURE_HEADER);
    let strict = signature_present || required_fields == RequiredEnvelopeFields::Strict;

    let message_id = match props.message_id().as_ref() {
        Some(raw) => match Uuid::parse_str(raw.as_str()) {
            Ok(id) => id,
            Err(_) if strict => {
                return Err(BusError::EnvelopeSecurity(
                    hexeract_bus::EnvelopeSecurityError::MalformedRequiredField {
                        field: "message_id",
                    },
                ));
            }
            Err(_) => Uuid::now_v7(),
        },
        None if strict => {
            return Err(BusError::EnvelopeSecurity(
                hexeract_bus::EnvelopeSecurityError::MissingRequiredField {
                    field: "message_id",
                },
            ));
        }
        None => Uuid::now_v7(),
    };
    let correlation_id = match props.correlation_id().as_ref() {
        Some(raw) => match Uuid::parse_str(raw.as_str()) {
            Ok(id) => id,
            Err(_) if strict => {
                return Err(BusError::EnvelopeSecurity(
                    hexeract_bus::EnvelopeSecurityError::MalformedRequiredField {
                        field: "correlation_id",
                    },
                ));
            }
            Err(_) => Uuid::now_v7(),
        },
        None if strict => {
            return Err(BusError::EnvelopeSecurity(
                hexeract_bus::EnvelopeSecurityError::MissingRequiredField {
                    field: "correlation_id",
                },
            ));
        }
        None => Uuid::now_v7(),
    };
    let message_type = props
        .kind()
        .as_ref()
        .map(|s| s.as_str().to_owned())
        .ok_or_else(|| {
            // A foreign or malformed delivery is normal untrusted input,
            // not a framework bug, so it must not surface as
            // `BusError::Internal` (documented as "report upstream").
            BusError::InvalidTopology {
                reason: "rabbitmq delivery missing AMQP `type` property (envelope message_type)"
                    .to_owned(),
            }
        })?;
    let reply_to = props.reply_to().as_ref().map(|s| s.as_str().to_owned());

    // `published_at` is the publisher's creation instant, not the
    // consume time. The transport writes it into the AMQP `timestamp`
    // property; restore it from there and fall back to now only when the
    // property is absent (foreign producer that did not stamp it) and
    // `strict` does not demand it.
    //
    // The property is an untrusted `u64` read off the wire, and adding it to
    // the epoch with `+` panics when the sum leaves the range the platform can
    // represent. That panic would run before the handler's `catch_unwind`, so
    // the addition is fallible and a present but unrepresentable value is
    // rejected rather than replaced. This differs on purpose from the
    // `message_id` branch above, which falls back to a fresh UUID in lenient
    // mode: an identifier minted locally claims nothing about the producer,
    // whereas a minted `published_at` would assert a publication instant the
    // delivery never carried, indistinguishable from a real one for the
    // handler. The field is also covered by the signature. The asymmetry is
    // deliberate, not an oversight.
    //
    // Where the overflow boundary lies depends on the platform. `SystemTime`
    // is a `FILETIME` on Windows, counted in hundreds of nanoseconds since
    // 1601, and a `timespec` on Linux, so their upper ranges differ and an
    // intermediate value may be accepted on one platform and rejected on
    // another. This removes the panic; it does not make the boundary uniform.
    let published_at = match props.timestamp() {
        Some(secs) => SystemTime::UNIX_EPOCH
            .checked_add(Duration::from_secs(*secs))
            .ok_or_else(|| {
                BusError::EnvelopeSecurity(
                    hexeract_bus::EnvelopeSecurityError::MalformedRequiredField {
                        field: "published_at",
                    },
                )
            })?,
        None if strict => {
            return Err(BusError::EnvelopeSecurity(
                hexeract_bus::EnvelopeSecurityError::MissingRequiredField {
                    field: "published_at",
                },
            ));
        }
        None => SystemTime::now(),
    };

    Ok(hexeract_bus::BusEnvelope::restore_from_transport(
        message_id,
        message_type,
        payload.to_vec(),
        correlation_id,
        reply_to,
        headers,
        protocol_headers,
        published_at,
    ))
}

/// Turn the outcome of a verification into what a handler will read.
///
/// The waiver and the absence of security are kept apart: an unsigned envelope
/// accepted by an explicit exception is not the same posture as a consumer that
/// asks no question at all, and a handler that refuses the first should be able
/// to say so.
///
/// A principal always wins, including in the combination that cannot happen
/// today: with no configured security no verification runs, so no principal is
/// ever produced. That branch honours the principal instead of asserting the
/// impossibility, because a dispatch path must not abort a delivery over an
/// inconsistency it can survive. Should a later change to
/// `verify_before_settlement` ever yield one, the message is authenticated on
/// the strength of a signature that was genuinely checked.
pub(crate) fn authentication_from_verification(
    envelope_security: Option<&InboundEnvelopeSecurity>,
    principal: Option<&VerifiedPrincipal>,
) -> PublisherAuthentication {
    match (envelope_security, principal) {
        (_, Some(principal)) => {
            PublisherAuthentication::Authenticated(PublisherIdentity::from(principal))
        }
        (Some(_), None) => PublisherAuthentication::WaivedUnsigned,
        (None, None) => PublisherAuthentication::NotEnforced,
    }
}

/// Build the handler context from an already-decoded envelope.
///
/// Deriving the IDs from the envelope (rather than re-parsing the AMQP
/// properties) guarantees `ctx.message_id == envelope.message_id` and
/// `ctx.correlation_id == envelope.correlation_id` for the same
/// delivery: re-parsing minted a second, different random UUID whenever
/// a property was absent, breaking correlation between handler logs and
/// envelope-derived logs.
pub(crate) fn build_handler_context(
    envelope: &hexeract_bus::BusEnvelope,
    authentication: PublisherAuthentication,
    cancellation: CancellationToken,
) -> HandlerContext {
    HandlerContext::new(
        MessageId::from(envelope.message_id),
        CorrelationId::from(envelope.correlation_id),
    )
    .with_authentication(authentication)
    .with_cancellation(cancellation)
}

fn panic_message(payload: &Box<dyn Any + Send>) -> String {
    if let Some(s) = payload.downcast_ref::<&str>() {
        (*s).to_owned()
    } else if let Some(s) = payload.downcast_ref::<String>() {
        s.clone()
    } else {
        "unknown panic payload".to_owned()
    }
}

// Suppress an unused-import warning when only some helpers are used.
#[allow(dead_code)]
fn _suppress_unused_basic_properties(_p: BasicProperties) {}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::Ordering;

    use tracing_test::traced_test;

    use super::*;

    #[test]
    fn config_defaults_are_sane() {
        let cfg = RabbitMqWorkerConfig::default();
        assert_eq!(cfg.ack_mode, AckMode::Manual);
        assert_eq!(cfg.max_attempts, DEFAULT_MAX_ATTEMPTS);
        assert_eq!(cfg.prefetch, DEFAULT_PREFETCH);
        assert!(cfg.dead_letter_routing_key.is_none());
        assert_eq!(cfg.retry_delay, DEFAULT_RETRY_DELAY);
        assert_eq!(cfg.max_payload_bytes, DEFAULT_MAX_PAYLOAD_BYTES);
        assert_eq!(cfg.metadata_limits, AmqpMetadataLimits::default());
        assert!(cfg.envelope_security.is_none());
    }

    /// A missing handler can never succeed on redelivery, so it must be
    /// dead-lettered on its very first attempt, with no attempts recorded:
    /// this reproduces the short-circuit `handle_manual_outcome` already
    /// takes for `BusError::MissingHandler`, now proven independently of it.
    #[test]
    fn a_missing_handler_is_dead_lettered_without_retry() {
        let error = BusError::MissingHandler {
            message_type: "orders.placed".to_owned(),
        };
        assert_eq!(
            route_failure(&error, 1, 5),
            FailureRoute::DeadLetter { attempts: 0 }
        );
    }

    /// An undeliverable reply can never succeed on redelivery either, and
    /// must be dead-lettered the same way as a missing handler.
    #[test]
    fn an_undeliverable_reply_is_dead_lettered_without_retry() {
        let error = BusError::ReplyUndeliverable {
            destination: "amq.gen-inbox".to_owned(),
            reply_text: "NO_ROUTE".to_owned(),
            reply_code: 312,
        };
        assert_eq!(
            route_failure(&error, 1, 5),
            FailureRoute::DeadLetter { attempts: 0 }
        );
    }

    /// A transient failure still has retry budget left, so it must be
    /// retried rather than dead-lettered.
    #[test]
    fn a_transient_failure_is_retried_below_the_budget() {
        let error = BusError::Transport(Box::new(std::io::Error::other("channel closed")));
        assert_eq!(route_failure(&error, 1, 5), FailureRoute::Retry);
    }

    /// Once a transient failure has spent its whole retry budget, it must be
    /// dead-lettered, carrying the spent attempt count forward.
    #[test]
    fn a_transient_failure_is_dead_lettered_once_the_budget_is_spent() {
        let error = BusError::Transport(Box::new(std::io::Error::other("channel closed")));
        assert_eq!(
            route_failure(&error, 5, 5),
            FailureRoute::DeadLetter { attempts: 5 }
        );
    }

    fn inbound_security_with_policy(policy: VerificationPolicy) -> InboundEnvelopeSecurity {
        let keys: Arc<dyn hexeract_bus::VerificationKeySource> =
            Arc::new(hexeract_bus::StaticKeySource::builder().build());
        let config = hexeract_bus::EnvelopeSecurityConfig::new(
            hexeract_bus::Audience::new("ledger-service").expect("valid audience"),
        )
        .with_policy(policy);
        InboundEnvelopeSecurity::new(keys, config)
    }

    #[test]
    fn the_worker_derives_strict_fields_from_a_required_policy() {
        let security = inbound_security_with_policy(VerificationPolicy::Required);

        assert_eq!(
            derive_required_envelope_fields(Some(&security)),
            RequiredEnvelopeFields::Strict
        );
    }

    #[test]
    fn the_worker_stays_lenient_without_configured_security() {
        assert_eq!(
            derive_required_envelope_fields(None),
            RequiredEnvelopeFields::Lenient
        );
    }

    #[test]
    fn the_worker_stays_lenient_under_the_insecure_opt_out() {
        let security =
            inbound_security_with_policy(VerificationPolicy::AllowInsecureUnauthenticatedEnvelopes);

        // A signed envelope is already forced to `Strict` by
        // `delivery_to_envelope` regardless of this derivation (its own
        // `signature_present` check), so the opt-out only ever changes the
        // fate of an *unsigned* one. Under the opt-out an unsigned delivery
        // is accepted without any verification at all, so there is no
        // signature a minted `message_id`/`correlation_id`/`published_at`
        // could invalidate: `Lenient` is correct here, not `Strict`.
        assert_eq!(
            derive_required_envelope_fields(Some(&security)),
            RequiredEnvelopeFields::Lenient
        );
    }

    #[test]
    fn only_the_named_insecure_opt_out_derives_lenient_under_configured_security() {
        // `derive_required_envelope_fields` no longer matches on
        // `VerificationPolicy` itself: it asks
        // `VerificationPolicy::allows_unauthenticated_envelopes`, whose match
        // lives in `hexeract-bus`, the crate that owns the enum and can
        // therefore write it without a catch-all. A third variant added
        // there fails that match's compilation, not a guess made from here.
        // This crate still cannot name, let alone construct, such a variant,
        // since the type is `#[non_exhaustive]`, so what this test *can*
        // lock in is only the two variants it can name today, asserting the
        // complement directly rather than only the positive case for
        // `Required` as a special value.
        let known_variants = [
            VerificationPolicy::Required,
            VerificationPolicy::AllowInsecureUnauthenticatedEnvelopes,
        ];

        for policy in known_variants {
            let security = inbound_security_with_policy(policy);
            let expected = if policy == VerificationPolicy::AllowInsecureUnauthenticatedEnvelopes {
                RequiredEnvelopeFields::Lenient
            } else {
                RequiredEnvelopeFields::Strict
            };

            assert_eq!(
                derive_required_envelope_fields(Some(&security)),
                expected,
                "policy {policy:?} must derive {expected:?}"
            );
        }
    }

    /// Build AMQP properties carrying `headers` and the minimum a delivery
    /// needs to decode into an envelope.
    fn properties_with_headers<'a>(
        headers: impl IntoIterator<Item = (&'a str, &'a str)>,
    ) -> BasicProperties {
        let mut table = lapin::types::FieldTable::default();
        for (key, value) in headers {
            table.insert(key.into(), AMQPValue::LongString(value.as_bytes().into()));
        }
        BasicProperties::default()
            .with_type("orders.placed".into())
            .with_headers(table)
    }

    #[test]
    fn delivery_decoding_enforces_the_configured_metadata_limits() {
        let props = properties_with_headers([("tenant", "acme")]);

        let envelope = delivery_to_envelope(
            &props,
            b"{}",
            DEFAULT_MAX_PAYLOAD_BYTES,
            AmqpMetadataLimits::default(),
            RequiredEnvelopeFields::Lenient,
        )
        .expect("an ordinary application header must decode under the defaults");
        assert_eq!(
            envelope.headers.get("tenant").map(String::as_str),
            Some("acme")
        );

        let err = delivery_to_envelope(
            &props,
            b"{}",
            DEFAULT_MAX_PAYLOAD_BYTES,
            AmqpMetadataLimits {
                max_headers: 0,
                ..AmqpMetadataLimits::default()
            },
            RequiredEnvelopeFields::Lenient,
        )
        .expect_err("a deny-all header count must reject the delivery");
        assert!(
            matches!(
                err,
                BusError::MetadataLimitExceeded {
                    limit: hexeract_bus::MetadataLimit::HeaderCount,
                    ..
                }
            ),
            "the configured limit must decide, not the default"
        );
    }

    #[test]
    fn deliveries_needing_sanitized_quarantine_are_recognized_and_others_are_not() {
        assert!(needs_sanitized_quarantine(
            &BusError::ReservedHeaderNamespace
        ));
        assert!(needs_sanitized_quarantine(
            &BusError::MetadataLimitExceeded {
                limit: hexeract_bus::MetadataLimit::TotalBytes,
                actual: 1,
                max: 0,
            }
        ));
        assert!(needs_sanitized_quarantine(&BusError::InvalidMetadata {
            reason: hexeract_bus::InvalidMetadataReason::NonUtf8LongString,
        }));
        assert!(needs_sanitized_quarantine(&BusError::EnvelopeSecurity(
            hexeract_bus::EnvelopeSecurityError::SignatureMismatch
        )));
        assert!(!needs_sanitized_quarantine(&BusError::InvalidTopology {
            reason: "unrelated".to_owned(),
        }));
        assert!(!needs_sanitized_quarantine(&BusError::PayloadTooLarge {
            size: 2,
            max: 1
        }));
    }

    #[test]
    fn sanitized_properties_preserve_core_fields_and_drop_headers() {
        let original = properties_with_headers([("tenant", "acme")])
            .with_content_type("application/json".into())
            .with_message_id("11111111-1111-1111-1111-111111111111".into())
            .with_correlation_id("22222222-2222-2222-2222-222222222222".into())
            .with_reply_to("orders.replies".into())
            .with_timestamp(1_756_000_000)
            .with_delivery_mode(2);

        let sanitized = properties_without_headers(&original);

        assert_eq!(sanitized.message_id(), original.message_id());
        assert_eq!(sanitized.correlation_id(), original.correlation_id());
        assert_eq!(sanitized.kind(), original.kind());
        assert_eq!(sanitized.content_type(), original.content_type());
        assert_eq!(sanitized.reply_to(), original.reply_to());
        assert_eq!(sanitized.timestamp(), original.timestamp());
        assert_eq!(sanitized.delivery_mode(), original.delivery_mode());

        let headers = sanitized
            .headers()
            .as_ref()
            .expect("sanitized properties must carry an explicit empty table");
        assert!(
            headers.inner().is_empty(),
            "the rejected field table must be rebuilt, never cloned"
        );
    }

    #[test]
    fn a_quarantined_copy_carries_no_user_id() {
        // An implementation that copies `user_id` like every other core
        // field would pass every assertion above: none of them look at it.
        // This is the field the broker itself enforces on republish, so it
        // is the one core field a quarantine copy must never carry forward.
        let original = properties_with_headers([("tenant", "acme")])
            .with_user_id("billing-service".into())
            .with_message_id("11111111-1111-1111-1111-111111111111".into());

        let sanitized = properties_without_headers(&original);

        assert_eq!(
            sanitized.user_id(),
            &None,
            "the worker republishes a quarantine copy under its own broker \
             identity; forwarding the original `user-id` would make that \
             republish fail with PRECONDITION_FAILED whenever it disagrees"
        );
        assert_eq!(
            sanitized.message_id(),
            original.message_id(),
            "removing user_id must not disturb the other preserved fields"
        );
    }

    #[test]
    #[traced_test]
    fn a_rejection_log_carries_no_key_no_signature_no_payload_no_header_value() {
        // Stand-ins for the four kinds of content a rejection log must never
        // carry. None of them is ever passed to `log_poison_rejection`, so
        // this test also guards the call site in `handle_poison`: a future
        // edit that started forwarding `delivery.data` or
        // `delivery.properties.headers()` into the log would be caught here
        // even though this function's own signature never changed.
        const SIGNING_KEY_MARKER: &str = "ed25519-signing-key-3f9a";
        const SIGNATURE_MARKER: &str = "MEUCIQDsomeBase64UrlSafeSignatureValue";
        const PAYLOAD_MARKER: &str = "{\"card_number\":\"4111111111111111\"}";
        const HEADER_VALUE_MARKER: &str = "tenant-confidential-value";

        let err =
            BusError::EnvelopeSecurity(hexeract_bus::EnvelopeSecurityError::SignatureMismatch);
        log_poison_rejection(7, &err, false, true);

        assert!(!logs_contain(SIGNING_KEY_MARKER));
        assert!(!logs_contain(SIGNATURE_MARKER));
        assert!(!logs_contain(PAYLOAD_MARKER));
        assert!(!logs_contain(HEADER_VALUE_MARKER));
    }

    #[test]
    fn qos_is_skipped_only_under_unacknowledged() {
        assert!(qos_applies(AckMode::Manual));
        assert!(qos_applies(AckMode::AckOnReceive));
        assert!(!qos_applies(AckMode::Unacknowledged));
    }

    #[test]
    fn config_default_has_no_application_side_bound() {
        assert!(
            RabbitMqWorkerConfig::default().max_buffered.is_none(),
            "the default must preserve the historical unbounded behaviour"
        );
    }

    #[test]
    fn effective_bound_only_applies_to_unacknowledged() {
        // The acked modes get broker-side flow control via basic.qos, so
        // an application-side bound is suppressed even when configured.
        assert_eq!(effective_bound(AckMode::Manual, Some(16)), None);
        assert_eq!(effective_bound(AckMode::AckOnReceive, Some(16)), None);
        assert_eq!(effective_bound(AckMode::Unacknowledged, Some(16)), Some(16));
    }

    #[test]
    fn effective_bound_is_none_without_a_configured_bound() {
        // A missing bound means "no flow control". A zero bound never gets
        // here: `require_positive_bound` refuses it at `build()`.
        assert_eq!(effective_bound(AckMode::Unacknowledged, None), None);
    }

    #[tokio::test]
    async fn bounded_in_flight_caps_concurrent_permits_at_the_bound() {
        let flow_control = BoundedInFlight::new(2);
        assert_eq!(flow_control.in_flight(), 0);

        // Take both slots: in-flight reaches the bound and no more.
        let cancel = CancellationToken::new();
        let first = flow_control
            .acquire(&cancel)
            .await
            .expect("permit one")
            .expect("not cancelled");
        let second = flow_control
            .acquire(&cancel)
            .await
            .expect("permit two")
            .expect("not cancelled");
        assert_eq!(flow_control.in_flight(), 2);

        // A third acquire must not resolve while the bound is saturated.
        let blocked = flow_control.acquire(&cancel);
        tokio::pin!(blocked);
        assert!(
            futures_util::poll!(blocked.as_mut()).is_pending(),
            "acquiring beyond the bound must park until a slot frees"
        );

        // Free one slot: the parked acquire now resolves and the count
        // never exceeds the bound.
        drop(first);
        let third = blocked
            .await
            .expect("third permit after a slot freed")
            .expect("not cancelled");
        assert_eq!(flow_control.in_flight(), 2);

        drop(second);
        drop(third);
        assert_eq!(flow_control.in_flight(), 0);
    }

    #[test]
    fn delivery_to_envelope_extracts_message_id_from_amqp_properties() {
        let message_id = Uuid::from_u128(0xABCD);
        let correlation_id = Uuid::from_u128(0x1234);
        let props = BasicProperties::default()
            .with_message_id(message_id.to_string().into())
            .with_correlation_id(correlation_id.to_string().into())
            .with_type("orders.placed".into());

        let envelope = delivery_to_envelope(
            &props,
            b"{\"order_id\":\"x\"}",
            DEFAULT_MAX_PAYLOAD_BYTES,
            AmqpMetadataLimits::default(),
            RequiredEnvelopeFields::Lenient,
        )
        .expect("must decode");
        assert_eq!(envelope.message_id, message_id);
        assert_eq!(envelope.correlation_id, correlation_id);
        assert_eq!(envelope.message_type, "orders.placed");
    }

    #[test]
    fn delivery_to_envelope_mints_fresh_message_id_when_property_missing() {
        let props = BasicProperties::default().with_type("orders.placed".into());

        let envelope = delivery_to_envelope(
            &props,
            b"{}",
            DEFAULT_MAX_PAYLOAD_BYTES,
            AmqpMetadataLimits::default(),
            RequiredEnvelopeFields::Lenient,
        )
        .expect("must decode");
        assert_ne!(envelope.message_id, Uuid::nil());
        assert_ne!(envelope.correlation_id, Uuid::nil());
        assert_eq!(envelope.message_type, "orders.placed");
    }

    #[test]
    fn delivery_to_envelope_returns_invalid_topology_when_type_property_missing() {
        let props = BasicProperties::default();
        let err = delivery_to_envelope(
            &props,
            b"{}",
            DEFAULT_MAX_PAYLOAD_BYTES,
            AmqpMetadataLimits::default(),
            RequiredEnvelopeFields::Lenient,
        )
        .expect_err("missing `type` must surface as a non-Internal error");
        match err {
            BusError::InvalidTopology { reason } => assert!(reason.contains("type")),
            other => panic!(
                "expected InvalidTopology (untrusted input, not a framework bug), got {other:?}"
            ),
        }
    }

    #[test]
    fn delivery_to_envelope_restores_published_at_from_timestamp_property() {
        let published_at_secs = 1_700_000_000u64;
        let props = BasicProperties::default()
            .with_type("orders.placed".into())
            .with_timestamp(published_at_secs);
        let envelope = delivery_to_envelope(
            &props,
            b"{}",
            DEFAULT_MAX_PAYLOAD_BYTES,
            AmqpMetadataLimits::default(),
            RequiredEnvelopeFields::Lenient,
        )
        .expect("must decode");
        let restored = envelope
            .published_at
            .duration_since(std::time::UNIX_EPOCH)
            .expect("after epoch")
            .as_secs();
        assert_eq!(
            restored, published_at_secs,
            "published_at must come from the AMQP timestamp, not consume time"
        );
    }

    #[test]
    fn delivery_to_envelope_rejects_an_unrepresentable_timestamp() {
        let props = BasicProperties::default()
            .with_type("orders.placed".into())
            .with_timestamp(u64::MAX);

        let err = delivery_to_envelope(
            &props,
            b"{}",
            DEFAULT_MAX_PAYLOAD_BYTES,
            AmqpMetadataLimits::default(),
            RequiredEnvelopeFields::Lenient,
        )
        .expect_err("an unrepresentable timestamp must be rejected, not panic or fall back");
        match err {
            BusError::EnvelopeSecurity(
                hexeract_bus::EnvelopeSecurityError::MalformedRequiredField { field },
            ) => assert_eq!(field, "published_at"),
            other => panic!("expected EnvelopeSecurity(MalformedRequiredField), got {other:?}"),
        }
    }

    #[test]
    fn delivery_to_envelope_rejects_an_unrepresentable_timestamp_under_strict_fields() {
        let props = BasicProperties::default()
            .with_type("orders.placed".into())
            .with_message_id(Uuid::from_u128(1).to_string().into())
            .with_correlation_id(Uuid::from_u128(2).to_string().into())
            .with_timestamp(u64::MAX);

        let err = delivery_to_envelope(
            &props,
            b"{}",
            DEFAULT_MAX_PAYLOAD_BYTES,
            AmqpMetadataLimits::default(),
            RequiredEnvelopeFields::Strict,
        )
        .expect_err("an unrepresentable timestamp must be rejected in strict mode too");
        match err {
            BusError::EnvelopeSecurity(
                hexeract_bus::EnvelopeSecurityError::MalformedRequiredField { field },
            ) => assert_eq!(field, "published_at"),
            other => panic!("expected EnvelopeSecurity(MalformedRequiredField), got {other:?}"),
        }
    }

    #[test]
    fn build_handler_context_shares_ids_with_envelope_when_properties_missing() {
        // No message_id / correlation_id properties: the envelope mints
        // fresh UUIDs, and the context must reuse exactly those, not mint
        // a second independent pair.
        let props = BasicProperties::default().with_type("orders.placed".into());
        let envelope = delivery_to_envelope(
            &props,
            b"{}",
            DEFAULT_MAX_PAYLOAD_BYTES,
            AmqpMetadataLimits::default(),
            RequiredEnvelopeFields::Lenient,
        )
        .expect("must decode");
        let ctx = build_handler_context(
            &envelope,
            PublisherAuthentication::NotEnforced,
            CancellationToken::new(),
        );
        assert_eq!(*ctx.message_id.as_uuid(), envelope.message_id);
        assert_eq!(*ctx.correlation_id.as_uuid(), envelope.correlation_id);
    }

    #[test]
    fn death_count_saturates_on_negative_count() {
        // A forged negative count must clamp to 0, never to u32::MAX.
        let props = x_death_properties(vec![x_death_entry("orders.retry", "expired", -1)]);
        assert_eq!(death_count(&props, "orders.retry"), 0);
    }

    #[test]
    fn retry_counter_does_not_overflow_at_u32_max() {
        // A forged count at i64::MAX maps to u32::MAX; +1 must saturate,
        // not wrap to 0 (which would retry forever) or panic in debug.
        let props = x_death_properties(vec![x_death_entry("orders.retry", "expired", i64::MAX)]);
        let current = death_count(&props, "orders.retry").saturating_add(1);
        assert_eq!(current, u32::MAX);
    }

    #[test]
    fn requeue_on_publish_failure_drops_unroutable_and_requeues_transient() {
        let unroutable = BusError::Unroutable {
            routing_key: "dlq".to_owned(),
            reply_text: "NO_ROUTE".to_owned(),
            reply_code: 312,
        };
        assert!(
            !RabbitMqWorker::requeue_on_publish_failure(&unroutable),
            "an unroutable DLQ must drop, not loop forever"
        );
        let transient = BusError::Transport(Box::new(std::io::Error::other("broker hiccup")));
        assert!(
            RabbitMqWorker::requeue_on_publish_failure(&transient),
            "a transient transport error must requeue for another attempt"
        );
    }

    #[test]
    fn requeue_pace_paces_only_transient_requeue() {
        // A transient publish failure (requeue: true) is paced so the broker
        // does not redeliver instantly in a hot CPU loop; an unroutable drop
        // (requeue: false) leaves the queue and is never paced (#336).
        assert_eq!(RabbitMqWorker::requeue_pace(true), Some(REQUEUE_PACE));
        assert_eq!(RabbitMqWorker::requeue_pace(false), None);
    }

    #[tokio::test(start_paused = true)]
    async fn drain_in_flight_waits_for_spawned_tasks() {
        use std::sync::atomic::AtomicUsize;

        let done = Arc::new(AtomicUsize::new(0));
        let mut in_flight = JoinSet::new();
        for _ in 0..8 {
            let done = Arc::clone(&done);
            in_flight.spawn(async move {
                tokio::time::sleep(Duration::from_millis(20)).await;
                done.fetch_add(1, Ordering::SeqCst);
            });
        }
        drain_in_flight(&mut in_flight, Duration::from_secs(5))
            .await
            .expect("criterion 3: every task finishing within the grace must drain to Ok");
        assert_eq!(
            done.load(Ordering::SeqCst),
            8,
            "criterion 3: drain must wait for every in-flight no_ack handler to finish (#338)"
        );
    }

    /// Flips a flag when dropped, so a test can prove a task was aborted.
    struct DropFlag(Arc<AtomicBool>);

    impl Drop for DropFlag {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn drain_in_flight_reports_the_abandoned_count_when_the_grace_expires() {
        let grace = Duration::from_secs(2);
        let mut in_flight = JoinSet::new();
        in_flight.spawn(std::future::pending::<()>());

        let outcome = drain_in_flight(&mut in_flight, grace).await;

        match outcome {
            Err(BusError::ShutdownDrainTimedOut {
                abandoned,
                grace: reported,
            }) => {
                assert_eq!(
                    abandoned, 1,
                    "criterion 4: the never-finishing task must be counted as abandoned"
                );
                assert_eq!(
                    reported, grace,
                    "criterion 4: the error must carry the grace it was given"
                );
            }
            other => panic!(
                "criterion 4: an expired drain must return ShutdownDrainTimedOut, got {other:?}"
            ),
        }
    }

    #[tokio::test(start_paused = true)]
    async fn drain_in_flight_aborts_the_tasks_it_abandons() {
        let was_dropped = Arc::new(AtomicBool::new(false));
        let mut in_flight = JoinSet::new();
        let guard = DropFlag(Arc::clone(&was_dropped));
        in_flight.spawn(async move {
            let _guard = guard;
            std::future::pending::<()>().await;
        });

        let _ = drain_in_flight(&mut in_flight, Duration::from_secs(2)).await;
        for _ in 0..4 {
            tokio::task::yield_now().await;
        }

        assert!(
            was_dropped.load(Ordering::SeqCst),
            "criterion 4: a task abandoned by the drain must be aborted, not left running"
        );
    }

    #[test]
    fn require_positive_bound_rejects_zero() {
        let err = require_positive_bound(Some(0))
            .expect_err("criterion 1: a zero max_buffered has no meaning and must be refused");

        assert!(
            matches!(err, BusError::Internal(_)),
            "criterion 1: a zero bound is a caller bug and must surface as Internal, got {err:?}"
        );
    }

    #[test]
    fn require_positive_bound_accepts_one_and_unset() {
        require_positive_bound(Some(1))
            .expect("criterion 1: a bound of one is the smallest valid bound");
        require_positive_bound(None)
            .expect("criterion 1: an unset bound means unbounded and must be accepted");
    }

    #[test]
    fn retries_are_refused_under_envelope_security_in_manual_mode() {
        let err = require_single_attempt_under_envelope_security(
            true,
            AckMode::Manual,
            DEFAULT_MAX_ATTEMPTS,
        )
        .expect_err("a retried signed delivery cannot pass verification until #514");

        let BusError::Internal(message) = &err else {
            panic!(
                "a refused configuration is a caller bug and must surface as Internal, got {err:?}"
            );
        };
        assert!(
            message.contains("max_attempts(1)") && message.contains("#514"),
            "the refusal must name the fix and the tracking issue, got {message:?}"
        );
    }

    #[test]
    fn two_attempts_are_already_refused_under_envelope_security() {
        require_single_attempt_under_envelope_security(true, AckMode::Manual, 2)
            .expect_err("the first retry is the one that fails verification");
    }

    #[test]
    fn a_single_attempt_is_accepted_under_envelope_security() {
        require_single_attempt_under_envelope_security(true, AckMode::Manual, 1)
            .expect("a single attempt never takes the retry path");
    }

    #[test]
    fn retries_are_accepted_without_envelope_security() {
        require_single_attempt_under_envelope_security(
            false,
            AckMode::Manual,
            DEFAULT_MAX_ATTEMPTS,
        )
        .expect("an unverified worker keeps its retry budget");
    }

    #[test]
    fn modes_without_retry_are_accepted_under_envelope_security() {
        for ack_mode in [AckMode::AckOnReceive, AckMode::Unacknowledged] {
            require_single_attempt_under_envelope_security(true, ack_mode, DEFAULT_MAX_ATTEMPTS)
                .unwrap_or_else(|err| {
                    panic!("{ack_mode:?} never republishes, so it must be accepted, got {err:?}")
                });
        }
    }

    #[test]
    fn handler_context_cancellation_follows_the_token_it_was_given() {
        let parent = CancellationToken::new();
        let props = BasicProperties::default().with_type("orders.placed".into());
        let envelope = delivery_to_envelope(
            &props,
            b"{}",
            DEFAULT_MAX_PAYLOAD_BYTES,
            AmqpMetadataLimits::default(),
            RequiredEnvelopeFields::Lenient,
        )
        .expect("must decode");
        let ctx = build_handler_context(
            &envelope,
            PublisherAuthentication::NotEnforced,
            parent.child_token(),
        );
        assert!(
            !ctx.is_cancelled(),
            "criterion 2: the context must not start cancelled"
        );

        parent.cancel();

        assert!(
            ctx.is_cancelled(),
            "criterion 2: cancelling the parent must cancel ctx.cancellation"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn bounded_in_flight_acquire_returns_none_once_cancelled_with_no_free_permit() {
        let flow_control = BoundedInFlight::new(1);
        let cancel = CancellationToken::new();
        let _held = flow_control
            .acquire(&cancel)
            .await
            .expect("first permit")
            .expect("not cancelled");

        let waiting = flow_control.acquire(&cancel);
        tokio::pin!(waiting);
        assert!(
            futures_util::poll!(waiting.as_mut()).is_pending(),
            "criterion 5: with no free permit the acquire must park"
        );
        cancel.cancel();

        let outcome = tokio::time::timeout(Duration::from_secs(1), waiting)
            .await
            .expect("criterion 5: cancellation must release a parked acquire promptly")
            .expect("criterion 5: cancellation is not an error");
        assert!(
            outcome.is_none(),
            "criterion 5: a cancelled acquire must yield None, not a permit"
        );
    }

    #[test]
    fn delivery_to_envelope_recovers_headers_and_reply_to() {
        let mut headers = lapin::types::FieldTable::default();
        headers.insert(
            ShortString::from("tenant"),
            lapin::types::AMQPValue::LongString("acme".into()),
        );
        let props = BasicProperties::default()
            .with_type("orders.placed".into())
            .with_reply_to(ShortString::from("orders.replies"))
            .with_headers(headers);

        let envelope = delivery_to_envelope(
            &props,
            b"{}",
            DEFAULT_MAX_PAYLOAD_BYTES,
            AmqpMetadataLimits::default(),
            RequiredEnvelopeFields::Lenient,
        )
        .expect("must decode");
        assert_eq!(
            envelope.headers.get("tenant").map(String::as_str),
            Some("acme")
        );
        assert_eq!(envelope.reply_to.as_deref(), Some("orders.replies"));
    }

    fn lenient_envelope(props: &BasicProperties) -> hexeract_bus::BusEnvelope {
        delivery_to_envelope(
            props,
            b"{}",
            DEFAULT_MAX_PAYLOAD_BYTES,
            AmqpMetadataLimits::default(),
            RequiredEnvelopeFields::Lenient,
        )
        .expect("must decode")
    }

    #[test]
    fn effective_identity_fills_an_absent_message_id_from_the_envelope() {
        let props = BasicProperties::default().with_type("orders.placed".into());
        let envelope = lenient_envelope(&props);

        let copy = properties_with_effective_identity(&props, &envelope);

        assert_eq!(
            copy.message_id().as_ref().map(ShortString::as_str),
            Some(envelope.message_id.to_string().as_str())
        );
    }

    #[test]
    fn effective_identity_replaces_an_unparseable_message_id_with_the_envelope_one() {
        let props = BasicProperties::default()
            .with_type("orders.placed".into())
            .with_message_id("not-a-uuid".into());
        let envelope = lenient_envelope(&props);

        let copy = properties_with_effective_identity(&props, &envelope);

        assert_eq!(
            copy.message_id().as_ref().map(ShortString::as_str),
            Some(envelope.message_id.to_string().as_str())
        );
    }

    #[test]
    fn effective_identity_keeps_a_valid_message_id_verbatim() {
        let message_id = Uuid::from_u128(0xABCD);
        let props = BasicProperties::default()
            .with_type("orders.placed".into())
            .with_message_id(message_id.to_string().into());
        let envelope = lenient_envelope(&props);

        let copy = properties_with_effective_identity(&props, &envelope);

        assert_eq!(
            copy.message_id().as_ref().map(ShortString::as_str),
            Some(message_id.to_string().as_str())
        );
    }

    #[test]
    fn effective_identity_keeps_a_non_canonical_message_id_byte_for_byte() {
        let spelling = "{ABCDEF01-2345-6789-ABCD-EF0123456789}";
        let props = BasicProperties::default()
            .with_type("orders.placed".into())
            .with_message_id(spelling.into());
        let envelope = lenient_envelope(&props);

        let copy = properties_with_effective_identity(&props, &envelope);

        assert_eq!(
            copy.message_id().as_ref().map(ShortString::as_str),
            Some(spelling)
        );
    }

    #[test]
    fn effective_identity_keeps_a_non_canonical_correlation_id_byte_for_byte() {
        let spelling = "ABCDEF01-2345-6789-ABCD-EF0123456789";
        let props = BasicProperties::default()
            .with_type("orders.placed".into())
            .with_correlation_id(spelling.into());
        let envelope = lenient_envelope(&props);

        let copy = properties_with_effective_identity(&props, &envelope);

        assert_eq!(
            copy.correlation_id().as_ref().map(ShortString::as_str),
            Some(spelling)
        );
    }

    #[test]
    fn effective_identity_fills_an_absent_correlation_id_from_the_envelope() {
        let props = BasicProperties::default().with_type("orders.placed".into());
        let envelope = lenient_envelope(&props);

        let copy = properties_with_effective_identity(&props, &envelope);

        assert_eq!(
            copy.correlation_id().as_ref().map(ShortString::as_str),
            Some(envelope.correlation_id.to_string().as_str())
        );
    }

    #[test]
    fn effective_identity_replaces_an_unparseable_correlation_id_with_the_envelope_one() {
        let props = BasicProperties::default()
            .with_type("orders.placed".into())
            .with_correlation_id("not-a-uuid".into());
        let envelope = lenient_envelope(&props);

        let copy = properties_with_effective_identity(&props, &envelope);

        assert_eq!(
            copy.correlation_id().as_ref().map(ShortString::as_str),
            Some(envelope.correlation_id.to_string().as_str())
        );
    }

    #[test]
    fn effective_identity_keeps_a_valid_correlation_id_verbatim() {
        let correlation_id = Uuid::from_u128(0x1234);
        let props = BasicProperties::default()
            .with_type("orders.placed".into())
            .with_correlation_id(correlation_id.to_string().into());
        let envelope = lenient_envelope(&props);

        let copy = properties_with_effective_identity(&props, &envelope);

        assert_eq!(
            copy.correlation_id().as_ref().map(ShortString::as_str),
            Some(correlation_id.to_string().as_str())
        );
    }

    /// The retry count is read from the `x-death` history in the field table,
    /// so a copy that drops the table turns a bounded retry into an endless
    /// loop.
    #[test]
    fn effective_identity_preserves_the_field_table_including_x_death() {
        let mut headers = lapin::types::FieldTable::default();
        headers.insert(
            ShortString::from("x-death"),
            lapin::types::AMQPValue::FieldArray(
                vec![lapin::types::AMQPValue::LongString("history".into())].into(),
            ),
        );
        headers.insert(
            ShortString::from("tenant"),
            lapin::types::AMQPValue::LongString("acme".into()),
        );
        let props = BasicProperties::default()
            .with_type("orders.placed".into())
            .with_headers(headers);
        let envelope = lenient_envelope(&props);

        let copy = properties_with_effective_identity(&props, &envelope);

        assert!(
            props
                .headers()
                .as_ref()
                .is_some_and(|table| table.inner().contains_key("x-death")),
            "the origin must carry a non-empty field table"
        );
        assert_eq!(copy.headers(), props.headers());
    }

    #[test]
    fn effective_identity_preserves_unrelated_properties() {
        let props = BasicProperties::default()
            .with_type("orders.placed".into())
            .with_reply_to(ShortString::from("orders.replies"))
            .with_app_id(ShortString::from("checkout"));
        let envelope = lenient_envelope(&props);

        let copy = properties_with_effective_identity(&props, &envelope);

        assert_eq!(copy.reply_to(), props.reply_to());
        assert_eq!(copy.app_id(), props.app_id());
    }

    #[test]
    fn poison_settles_with_nack_only_for_manual_without_dead_letter() {
        assert!(RabbitMqWorker::poison_settles_with_nack(
            AckMode::Manual,
            false
        ));
        assert!(!RabbitMqWorker::poison_settles_with_nack(
            AckMode::Manual,
            true
        ));
        assert!(!RabbitMqWorker::poison_settles_with_nack(
            AckMode::AckOnReceive,
            false
        ));
        assert!(!RabbitMqWorker::poison_settles_with_nack(
            AckMode::AckOnReceive,
            true
        ));
    }

    #[test]
    fn delivery_to_envelope_rejects_oversize_payload() {
        let props = BasicProperties::default().with_type("orders.placed".into());
        let payload = vec![b'x'; 9];

        let err = delivery_to_envelope(
            &props,
            &payload,
            8,
            AmqpMetadataLimits::default(),
            RequiredEnvelopeFields::Lenient,
        )
        .expect_err("oversize payload must be rejected before the copy");
        match err {
            BusError::PayloadTooLarge { size, max } => {
                assert_eq!(size, 9);
                assert_eq!(max, 8);
            }
            other => panic!("expected PayloadTooLarge, got {other:?}"),
        }
    }

    #[test]
    fn delivery_to_envelope_accepts_payload_at_limit() {
        let props = BasicProperties::default().with_type("orders.placed".into());
        let payload = b"{}";

        let envelope = delivery_to_envelope(
            &props,
            payload,
            payload.len(),
            AmqpMetadataLimits::default(),
            RequiredEnvelopeFields::Lenient,
        )
        .expect("payload exactly at the limit must pass");
        assert_eq!(envelope.payload, payload);
    }

    #[test]
    fn build_handler_context_propagates_message_id_and_correlation_id() {
        let message_id = Uuid::from_u128(0x42);
        let correlation_id = Uuid::from_u128(0x7);
        let props = BasicProperties::default()
            .with_message_id(message_id.to_string().into())
            .with_correlation_id(correlation_id.to_string().into())
            .with_type("orders.placed".into());

        let envelope = delivery_to_envelope(
            &props,
            b"{}",
            DEFAULT_MAX_PAYLOAD_BYTES,
            AmqpMetadataLimits::default(),
            RequiredEnvelopeFields::Lenient,
        )
        .expect("must decode");
        let ctx = build_handler_context(
            &envelope,
            PublisherAuthentication::NotEnforced,
            CancellationToken::new(),
        );
        assert_eq!(*ctx.message_id.as_uuid(), message_id);
        assert_eq!(*ctx.correlation_id.as_uuid(), correlation_id);
    }

    #[test]
    fn build_handler_context_mints_fresh_ids_when_properties_missing() {
        let props = BasicProperties::default().with_type("orders.placed".into());
        let envelope = delivery_to_envelope(
            &props,
            b"{}",
            DEFAULT_MAX_PAYLOAD_BYTES,
            AmqpMetadataLimits::default(),
            RequiredEnvelopeFields::Lenient,
        )
        .expect("must decode");
        let ctx = build_handler_context(
            &envelope,
            PublisherAuthentication::NotEnforced,
            CancellationToken::new(),
        );
        assert_ne!(*ctx.message_id.as_uuid(), Uuid::nil());
        assert_ne!(*ctx.correlation_id.as_uuid(), Uuid::nil());
    }

    #[test]
    fn lenient_mode_still_mints_a_missing_message_id() {
        let props = BasicProperties::default().with_type("orders.placed".into());

        let envelope = delivery_to_envelope(
            &props,
            b"{}",
            DEFAULT_MAX_PAYLOAD_BYTES,
            AmqpMetadataLimits::default(),
            RequiredEnvelopeFields::Lenient,
        )
        .expect("lenient mode must still mint a missing message_id");
        assert_ne!(envelope.message_id, Uuid::nil());
    }

    #[test]
    fn strict_mode_rejects_a_missing_message_id() {
        let props = BasicProperties::default().with_type("orders.placed".into());

        let err = delivery_to_envelope(
            &props,
            b"{}",
            DEFAULT_MAX_PAYLOAD_BYTES,
            AmqpMetadataLimits::default(),
            RequiredEnvelopeFields::Strict,
        )
        .expect_err("strict mode must reject a missing message_id");
        match err {
            BusError::EnvelopeSecurity(
                hexeract_bus::EnvelopeSecurityError::MissingRequiredField { field },
            ) => assert_eq!(field, "message_id"),
            other => panic!("expected EnvelopeSecurity(MissingRequiredField), got {other:?}"),
        }
    }

    #[test]
    fn strict_mode_rejects_a_missing_correlation_id() {
        let props = BasicProperties::default()
            .with_type("orders.placed".into())
            .with_message_id(Uuid::from_u128(1).to_string().into());

        let err = delivery_to_envelope(
            &props,
            b"{}",
            DEFAULT_MAX_PAYLOAD_BYTES,
            AmqpMetadataLimits::default(),
            RequiredEnvelopeFields::Strict,
        )
        .expect_err("strict mode must reject a missing correlation_id");
        match err {
            BusError::EnvelopeSecurity(
                hexeract_bus::EnvelopeSecurityError::MissingRequiredField { field },
            ) => assert_eq!(field, "correlation_id"),
            other => panic!("expected EnvelopeSecurity(MissingRequiredField), got {other:?}"),
        }
    }

    #[test]
    fn strict_mode_rejects_a_missing_published_at() {
        let props = BasicProperties::default()
            .with_type("orders.placed".into())
            .with_message_id(Uuid::from_u128(1).to_string().into())
            .with_correlation_id(Uuid::from_u128(2).to_string().into());

        let err = delivery_to_envelope(
            &props,
            b"{}",
            DEFAULT_MAX_PAYLOAD_BYTES,
            AmqpMetadataLimits::default(),
            RequiredEnvelopeFields::Strict,
        )
        .expect_err("strict mode must reject a missing published_at");
        match err {
            BusError::EnvelopeSecurity(
                hexeract_bus::EnvelopeSecurityError::MissingRequiredField { field },
            ) => assert_eq!(field, "published_at"),
            other => panic!("expected EnvelopeSecurity(MissingRequiredField), got {other:?}"),
        }
    }

    #[test]
    fn strict_mode_rejects_an_unparsable_message_id() {
        let props = BasicProperties::default()
            .with_type("orders.placed".into())
            .with_message_id("not-a-uuid".into());

        let err = delivery_to_envelope(
            &props,
            b"{}",
            DEFAULT_MAX_PAYLOAD_BYTES,
            AmqpMetadataLimits::default(),
            RequiredEnvelopeFields::Strict,
        )
        .expect_err("strict mode must reject an unparsable message_id rather than mint one");
        match err {
            BusError::EnvelopeSecurity(
                hexeract_bus::EnvelopeSecurityError::MalformedRequiredField { field },
            ) => assert_eq!(field, "message_id"),
            other => panic!("expected EnvelopeSecurity(MalformedRequiredField), got {other:?}"),
        }
    }

    #[test]
    fn strict_mode_rejects_an_unparsable_correlation_id() {
        let props = BasicProperties::default()
            .with_type("orders.placed".into())
            .with_message_id(Uuid::from_u128(1).to_string().into())
            .with_correlation_id("not-a-uuid".into());

        let err = delivery_to_envelope(
            &props,
            b"{}",
            DEFAULT_MAX_PAYLOAD_BYTES,
            AmqpMetadataLimits::default(),
            RequiredEnvelopeFields::Strict,
        )
        .expect_err("strict mode must reject an unparsable correlation_id rather than mint one");
        match err {
            BusError::EnvelopeSecurity(
                hexeract_bus::EnvelopeSecurityError::MalformedRequiredField { field },
            ) => assert_eq!(field, "correlation_id"),
            other => panic!("expected EnvelopeSecurity(MalformedRequiredField), got {other:?}"),
        }
    }

    #[test]
    fn lenient_mode_mints_an_unparsable_message_id() {
        let props = BasicProperties::default()
            .with_type("orders.placed".into())
            .with_message_id("not-a-uuid".into());

        let envelope = delivery_to_envelope(
            &props,
            b"{}",
            DEFAULT_MAX_PAYLOAD_BYTES,
            AmqpMetadataLimits::default(),
            RequiredEnvelopeFields::Lenient,
        )
        .expect("lenient mode must mint a fresh id rather than reject an unparsable one");
        assert_ne!(envelope.message_id, Uuid::nil());
    }

    #[test]
    fn a_signed_envelope_requires_its_fields_even_in_lenient_mode() {
        let props = properties_with_headers([(
            hexeract_bus::envelope_security::protocol::SIGNATURE_HEADER,
            "irrelevant-signature-value",
        )]);

        let err = delivery_to_envelope(
            &props,
            b"{}",
            DEFAULT_MAX_PAYLOAD_BYTES,
            AmqpMetadataLimits::default(),
            RequiredEnvelopeFields::Lenient,
        )
        .expect_err("a signed envelope must require its fields even under a lenient policy");
        match err {
            BusError::EnvelopeSecurity(
                hexeract_bus::EnvelopeSecurityError::MissingRequiredField { field },
            ) => assert_eq!(field, "message_id"),
            other => panic!("expected EnvelopeSecurity(MissingRequiredField), got {other:?}"),
        }
    }

    #[test]
    fn an_unsigned_envelope_is_untouched_in_lenient_mode() {
        let props = BasicProperties::default().with_type("orders.placed".into());

        let envelope = delivery_to_envelope(
            &props,
            b"{}",
            DEFAULT_MAX_PAYLOAD_BYTES,
            AmqpMetadataLimits::default(),
            RequiredEnvelopeFields::Lenient,
        )
        .expect("an unsigned envelope under a lenient policy must still mint missing fields");
        assert_ne!(envelope.message_id, Uuid::nil());
        assert_ne!(envelope.correlation_id, Uuid::nil());
    }

    #[test]
    fn ack_mode_default_is_manual() {
        assert_eq!(AckMode::default(), AckMode::Manual);
    }

    #[test]
    fn ack_error_keeps_the_consumer_running() {
        let settle_failed: Result<(), BusError> =
            Err(BusError::Internal("simulated basic_ack failure".to_owned()));
        let disposition = DeliveryDisposition::from_settle_result(&settle_failed);
        assert_eq!(disposition, DeliveryDisposition::LeftForRedelivery);
        assert!(
            disposition.keep_running(),
            "a settle (ack/nack) error must not abort the consume loop"
        );
    }

    #[test]
    fn nack_error_keeps_the_consumer_running() {
        let settle_failed: Result<(), BusError> = Err(BusError::Transport(Box::new(
            std::io::Error::other("simulated basic_nack failure"),
        )));
        let disposition = DeliveryDisposition::from_settle_result(&settle_failed);
        assert_eq!(disposition, DeliveryDisposition::LeftForRedelivery);
        assert!(disposition.keep_running());
    }

    #[test]
    fn successful_settle_keeps_running_and_marks_settled() {
        let settled: Result<(), BusError> = Ok(());
        let disposition = DeliveryDisposition::from_settle_result(&settled);
        assert_eq!(disposition, DeliveryDisposition::Settled);
        assert!(disposition.keep_running());
    }

    #[test]
    fn require_queue_rejects_a_builder_that_never_named_one() {
        let err = require_queue(None).expect_err("a worker with no queue has nothing to consume");

        match err {
            BusError::Internal(reason) => assert!(
                reason.contains("queue"),
                "the message must name the setting the caller left out, got {reason}"
            ),
            other => panic!(
                "expected Internal (forgetting a builder setting is a caller bug, not untrusted \
                 input), got {other:?}"
            ),
        }
    }

    #[test]
    fn require_queue_returns_the_name_it_was_given() {
        let queue = require_queue(Some("orders.received".to_owned()))
            .expect("a builder that named a queue must build");

        assert_eq!(queue, "orders.received");
    }

    /// A dead-letter closure type that can name `None` for the no-DL case.
    type NoDeadLetter = fn() -> std::future::Ready<Result<(), BusError>>;

    #[tokio::test]
    async fn exhausted_core_nacks_instead_of_acking_when_dead_letter_publish_fails() {
        let ack_called = AtomicBool::new(false);
        let nack_called = AtomicBool::new(false);

        let disposition = RabbitMqWorker::exhausted_core(
            Some(|| async {
                Err(BusError::Transport(Box::new(std::io::Error::other(
                    "dead-letter broker down",
                ))))
            }),
            |_requeue| async {
                nack_called.store(true, Ordering::SeqCst);
                Ok(())
            },
            || async {
                ack_called.store(true, Ordering::SeqCst);
                Ok(())
            },
        )
        .await;

        // On a live channel a failed dead-letter must nack (freeing the
        // prefetch slot), never ack and never leave the delivery unsettled.
        assert_eq!(disposition, DeliveryDisposition::Settled);
        assert!(
            nack_called.load(Ordering::SeqCst),
            "a failed dead-letter publish must nack to free the prefetch slot"
        );
        assert!(
            !ack_called.load(Ordering::SeqCst),
            "the success ack path must not run when the publish failed"
        );
    }

    #[tokio::test]
    async fn exhausted_core_requeues_transient_drops_unroutable() {
        let requeue_seen = std::sync::atomic::AtomicU8::new(0);
        // Transient transport error -> requeue: true.
        RabbitMqWorker::exhausted_core(
            Some(|| async {
                Err(BusError::Transport(Box::new(std::io::Error::other(
                    "hiccup",
                ))))
            }),
            |requeue| {
                requeue_seen.store(u8::from(requeue), Ordering::SeqCst);
                async { Ok(()) }
            },
            || async { Ok(()) },
        )
        .await;
        assert_eq!(
            requeue_seen.load(Ordering::SeqCst),
            1,
            "transient must requeue"
        );

        // Unroutable (DLQ gone) -> requeue: false.
        RabbitMqWorker::exhausted_core(
            Some(|| async {
                Err(BusError::Unroutable {
                    routing_key: "dlq".to_owned(),
                    reply_text: "NO_ROUTE".to_owned(),
                    reply_code: 312,
                })
            }),
            |requeue| {
                requeue_seen.store(u8::from(requeue), Ordering::SeqCst);
                async { Ok(()) }
            },
            || async { Ok(()) },
        )
        .await;
        assert_eq!(
            requeue_seen.load(Ordering::SeqCst),
            0,
            "unroutable must drop"
        );
    }

    #[tokio::test]
    async fn exhausted_core_acks_when_dead_letter_publish_succeeds() {
        let disposition = RabbitMqWorker::exhausted_core(
            Some(|| async { Ok(()) }),
            |_requeue| async { Ok(()) },
            || async { Ok(()) },
        )
        .await;
        assert_eq!(disposition, DeliveryDisposition::Settled);
    }

    #[tokio::test]
    async fn exhausted_core_acks_when_no_dead_letter_configured() {
        let disposition = RabbitMqWorker::exhausted_core(
            None::<NoDeadLetter>,
            |_requeue| async { Ok(()) },
            || async { Ok(()) },
        )
        .await;
        assert_eq!(disposition, DeliveryDisposition::Settled);
    }

    #[tokio::test]
    async fn exhausted_core_reports_left_for_redelivery_when_final_ack_fails() {
        let disposition = RabbitMqWorker::exhausted_core(
            Some(|| async { Ok(()) }),
            |_requeue| async { Ok(()) },
            || async { Err(BusError::Internal("simulated basic_ack failure".to_owned())) },
        )
        .await;
        assert_eq!(disposition, DeliveryDisposition::LeftForRedelivery);
    }

    #[tokio::test]
    async fn exhausted_core_reports_left_for_redelivery_when_nack_also_fails() {
        let disposition = RabbitMqWorker::exhausted_core(
            Some(|| async { Err(BusError::Transport(Box::new(std::io::Error::other("down")))) }),
            |_requeue| async {
                Err(BusError::Transport(Box::new(std::io::Error::other(
                    "nack failed too",
                ))))
            },
            || async { Ok(()) },
        )
        .await;
        assert_eq!(disposition, DeliveryDisposition::LeftForRedelivery);
    }

    #[tokio::test]
    async fn retry_core_nacks_instead_of_acking_when_wait_queue_publish_fails() {
        let ack_called = AtomicBool::new(false);
        let nack_called = AtomicBool::new(false);

        let disposition = RabbitMqWorker::retry_core(
            || async {
                Err(BusError::Transport(Box::new(std::io::Error::other(
                    "wait queue publish failed",
                ))))
            },
            |_requeue| async {
                nack_called.store(true, Ordering::SeqCst);
                Ok(())
            },
            || async {
                ack_called.store(true, Ordering::SeqCst);
                Ok(())
            },
        )
        .await;

        assert_eq!(disposition, DeliveryDisposition::Settled);
        assert!(
            nack_called.load(Ordering::SeqCst),
            "a failed retry publish must nack to free the prefetch slot"
        );
        assert!(
            !ack_called.load(Ordering::SeqCst),
            "the success ack path must not run when the publish failed"
        );
    }

    #[tokio::test]
    async fn retry_core_acks_only_after_successful_publish() {
        let published = AtomicBool::new(false);
        let acked_after_publish = AtomicBool::new(false);

        let disposition = RabbitMqWorker::retry_core(
            || async {
                published.store(true, Ordering::SeqCst);
                Ok(())
            },
            |_requeue| async { Ok(()) },
            || async {
                acked_after_publish.store(published.load(Ordering::SeqCst), Ordering::SeqCst);
                Ok(())
            },
        )
        .await;

        assert_eq!(disposition, DeliveryDisposition::Settled);
        assert!(
            acked_after_publish.load(Ordering::SeqCst),
            "ack must run after the wait queue publish succeeded"
        );
    }

    #[tokio::test]
    async fn retry_core_reports_left_for_redelivery_when_ack_fails() {
        let disposition = RabbitMqWorker::retry_core(
            || async { Ok(()) },
            |_requeue| async { Ok(()) },
            || async { Err(BusError::Internal("simulated basic_ack failure".to_owned())) },
        )
        .await;
        assert_eq!(disposition, DeliveryDisposition::LeftForRedelivery);
    }

    #[test]
    fn wait_queue_name_appends_suffix() {
        assert_eq!(wait_queue_name("orders"), "orders.retry");
    }

    fn x_death_properties(entries: Vec<AMQPValue>) -> BasicProperties {
        let mut headers = FieldTable::default();
        headers.insert(
            ShortString::from("x-death"),
            AMQPValue::FieldArray(lapin::types::FieldArray::from(entries)),
        );
        BasicProperties::default().with_headers(headers)
    }

    fn x_death_entry(queue: &str, reason: &str, count: i64) -> AMQPValue {
        let mut entry = FieldTable::default();
        entry.insert(
            ShortString::from("queue"),
            AMQPValue::LongString(queue.into()),
        );
        entry.insert(
            ShortString::from("reason"),
            AMQPValue::LongString(reason.into()),
        );
        entry.insert(ShortString::from("count"), AMQPValue::LongLongInt(count));
        AMQPValue::FieldTable(entry)
    }

    #[test]
    fn death_count_returns_zero_without_headers() {
        let props = BasicProperties::default();
        assert_eq!(death_count(&props, "orders.retry"), 0);
    }

    #[test]
    fn death_count_returns_zero_for_entries_of_other_queues() {
        let props = x_death_properties(vec![x_death_entry("payments.retry", "expired", 4)]);
        assert_eq!(death_count(&props, "orders.retry"), 0);
    }

    #[test]
    fn death_count_ignores_non_expired_reasons() {
        let props = x_death_properties(vec![x_death_entry("orders.retry", "rejected", 4)]);
        assert_eq!(death_count(&props, "orders.retry"), 0);
    }

    #[test]
    fn death_count_reads_the_expired_entry_of_the_wait_queue() {
        let props = x_death_properties(vec![
            x_death_entry("payments.retry", "expired", 9),
            x_death_entry("orders.retry", "rejected", 1),
            x_death_entry("orders.retry", "expired", 3),
        ]);
        assert_eq!(death_count(&props, "orders.retry"), 3);
    }

    fn properties_with_worker_header(value: AMQPValue) -> BasicProperties {
        let mut headers = FieldTable::default();
        headers.insert(ShortString::from(RETRY_ATTEMPT_HEADER), value);
        BasicProperties::default().with_headers(headers)
    }

    #[test]
    fn retry_attempt_count_returns_zero_without_the_header() {
        let props = BasicProperties::default();
        assert_eq!(
            retry_attempt_count(&props),
            0,
            "a first delivery has no worker header"
        );
    }

    #[test]
    fn retry_attempt_count_reads_the_worker_header() {
        let props = properties_with_worker_header(AMQPValue::LongLongInt(2));
        assert_eq!(
            retry_attempt_count(&props),
            2,
            "the header value is the failed attempt count"
        );
    }

    #[test]
    fn retry_attempt_count_clamps_a_forged_negative_and_saturates() {
        let negative = properties_with_worker_header(AMQPValue::LongLongInt(-5));
        assert_eq!(
            retry_attempt_count(&negative),
            0,
            "a forged negative must clamp to 0, not wrap to u32::MAX"
        );
        let huge = properties_with_worker_header(AMQPValue::LongLongInt(i64::MAX));
        assert_eq!(
            retry_attempt_count(&huge),
            u32::MAX,
            "a huge value must saturate at u32::MAX"
        );
    }

    #[test]
    fn retry_attempt_count_ignores_a_header_of_another_type() {
        let props = properties_with_worker_header(AMQPValue::LongString("99".into()));
        assert_eq!(
            retry_attempt_count(&props),
            0,
            "only a long-long-int is a counter"
        );
    }

    #[test]
    fn failed_attempt_count_takes_the_larger_of_header_and_x_death() {
        let mut header_larger =
            x_death_properties(vec![x_death_entry("orders.retry", "expired", 1)]);
        let mut table = header_larger.headers().clone().expect("x-death table");
        table.insert(
            ShortString::from(RETRY_ATTEMPT_HEADER),
            AMQPValue::LongLongInt(3),
        );
        header_larger = header_larger.with_headers(table);
        assert_eq!(
            failed_attempt_count(&header_larger, "orders.retry"),
            3,
            "the worker header (3) outranks the x-death count (1)"
        );

        let mut x_death_larger =
            x_death_properties(vec![x_death_entry("orders.retry", "expired", 4)]);
        let mut table = x_death_larger.headers().clone().expect("x-death table");
        table.insert(
            ShortString::from(RETRY_ATTEMPT_HEADER),
            AMQPValue::LongLongInt(1),
        );
        x_death_larger = x_death_larger.with_headers(table);
        assert_eq!(
            failed_attempt_count(&x_death_larger, "orders.retry"),
            4,
            "the x-death count (4) outranks the worker header (1)"
        );
    }

    #[test]
    fn with_retry_attempt_overwrites_a_forged_value_and_keeps_other_headers() {
        let mut headers = FieldTable::default();
        headers.insert(
            ShortString::from(RETRY_ATTEMPT_HEADER),
            AMQPValue::LongLongInt(999),
        );
        headers.insert(
            ShortString::from("x-death"),
            AMQPValue::FieldArray(vec![AMQPValue::LongString("history".into())].into()),
        );
        headers.insert(
            ShortString::from("tenant"),
            AMQPValue::LongString("acme".into()),
        );
        let props = BasicProperties::default().with_headers(headers);

        let copy = with_retry_attempt(props, 2);

        let table = copy.headers().clone().expect("the copy keeps a table");
        assert_eq!(
            table.inner().get(RETRY_ATTEMPT_HEADER),
            Some(&AMQPValue::LongLongInt(2)),
            "the forged 999 must be overwritten by the worker value"
        );
        assert_eq!(
            table.inner().get("x-death"),
            Some(&AMQPValue::FieldArray(
                vec![AMQPValue::LongString("history".into())].into()
            )),
            "x-death must be kept unchanged"
        );
        assert_eq!(
            table.inner().get("tenant"),
            Some(&AMQPValue::LongString("acme".into())),
            "unrelated headers must be kept unchanged"
        );
    }

    #[test]
    fn retry_copy_carries_the_failed_attempt_and_the_effective_identity() {
        let props = BasicProperties::default().with_type("orders.placed".into());
        let envelope = lenient_envelope(&props);

        let copy = with_retry_attempt(properties_with_effective_identity(&props, &envelope), 2);

        let table = copy.headers().clone().expect("the copy carries a table");
        assert_eq!(
            table.inner().get(RETRY_ATTEMPT_HEADER),
            Some(&AMQPValue::LongLongInt(2)),
            "the retry copy must carry the failed attempt count"
        );
        assert_eq!(
            copy.message_id().as_ref().map(ShortString::as_str),
            Some(envelope.message_id.to_string().as_str()),
            "the retry copy must carry the effective message id"
        );
    }

    mod verify_before_settlement {
        //! `RabbitMqWorker::verify_before_settlement` establishes the
        //! producer's identity before any settlement, without a broker: the
        //! `ack` and `reject` operations are closures a test can observe
        //! instead of a live `Channel`, the same pattern already used by
        //! `Self::retry_core` and `Self::exhausted_core` above.

        use std::sync::atomic::AtomicUsize;

        use async_trait::async_trait;
        use ed25519_dalek::SigningKey;
        use hexeract_bus::Audience;
        use hexeract_bus::BusEnvelope;
        use hexeract_bus::EnvelopeSecurityConfig;
        use hexeract_bus::EnvelopeSecurityError;
        use hexeract_bus::Issuer;
        use hexeract_bus::KeyId;
        use hexeract_bus::KeySourceError;
        use hexeract_bus::SecurityHeaders;
        use hexeract_bus::SigningKeyHandle;
        use hexeract_bus::SigningKeySource;
        use hexeract_bus::StaticKeySource;
        use hexeract_bus::VerificationKey;
        use hexeract_bus::VerificationKeySource;

        use super::*;
        use crate::envelope_security::OutboundEnvelopeSecurity;

        const ANNOUNCED_DESTINATION: &str = "orders.placed";
        const REROUTED_DESTINATION: &str = "orders.placed.eu";

        fn issuer() -> Issuer {
            Issuer::new("billing-service").expect("valid issuer")
        }

        fn audience() -> Audience {
            Audience::new("ledger-service").expect("valid audience")
        }

        fn key_id() -> KeyId {
            KeyId::new("2026-09").expect("valid key id")
        }

        fn signing_key() -> SigningKey {
            SigningKey::from_bytes(&[7; 32])
        }

        fn security_with_policy(policy: VerificationPolicy) -> InboundEnvelopeSecurity {
            let keys: Arc<dyn VerificationKeySource> = Arc::new(
                StaticKeySource::builder()
                    .with_verification_key(
                        issuer(),
                        key_id(),
                        VerificationKey::try_from(signing_key().verifying_key())
                            .expect("test key is a valid verification key"),
                    )
                    .build(),
            );
            let config = EnvelopeSecurityConfig::new(audience()).with_policy(policy);
            InboundEnvelopeSecurity::new(keys, config)
        }

        fn required_security() -> InboundEnvelopeSecurity {
            security_with_policy(VerificationPolicy::Required)
        }

        fn derogation_security() -> InboundEnvelopeSecurity {
            security_with_policy(VerificationPolicy::AllowInsecureUnauthenticatedEnvelopes)
        }

        fn unsigned_envelope() -> BusEnvelope {
            BusEnvelope::restore_from_transport(
                Uuid::from_u128(1),
                "orders.placed.v1".to_owned(),
                b"{}".to_vec(),
                Uuid::from_u128(2),
                None,
                HashMap::new(),
                HashMap::new(),
                std::time::SystemTime::now(),
            )
        }

        fn apply_security_headers(
            envelope: &BusEnvelope,
            headers: &SecurityHeaders,
        ) -> BusEnvelope {
            let mut protocol_headers = HashMap::new();
            for (name, value) in headers {
                protocol_headers.insert(name.to_owned(), value.to_owned());
            }
            BusEnvelope::restore_from_transport(
                envelope.message_id,
                envelope.message_type.clone(),
                envelope.payload.clone(),
                envelope.correlation_id,
                envelope.reply_to.clone(),
                envelope.headers.clone(),
                protocol_headers,
                envelope.published_at,
            )
        }

        /// Sign a fresh envelope for `destination`, correctly, with the same
        /// key `required_security`/`derogation_security` trust.
        fn signed_envelope(destination: &str) -> BusEnvelope {
            let envelope = unsigned_envelope();
            let signing_keys: Arc<dyn SigningKeySource> = Arc::new(
                StaticKeySource::builder()
                    .with_signing_key(key_id(), SigningKeyHandle::from(signing_key()))
                    .build(),
            );
            let outbound = OutboundEnvelopeSecurity::new(issuer(), audience(), signing_keys);
            let headers = outbound
                .sign(&envelope, destination)
                .expect("signing must succeed");
            apply_security_headers(&envelope, &headers)
        }

        /// A signed envelope whose payload was altered after signing: the
        /// signature headers are present and well-formed, but no longer
        /// match the canonical representation. Stands in for a forged
        /// delivery, distinct from one delivered to the wrong destination.
        fn forged_envelope(destination: &str) -> BusEnvelope {
            let mut envelope = signed_envelope(destination);
            envelope.payload = b"{ \"tampered\": true }".to_vec();
            envelope
        }

        #[derive(Debug, Default, Clone)]
        struct CountingKeySource {
            lookups: Arc<AtomicUsize>,
        }

        impl CountingKeySource {
            fn lookups(&self) -> Arc<AtomicUsize> {
                Arc::clone(&self.lookups)
            }
        }

        #[async_trait]
        impl VerificationKeySource for CountingKeySource {
            async fn verification_key(
                &self,
                _issuer: &Issuer,
                _key_id: &KeyId,
            ) -> Result<VerificationKey, KeySourceError> {
                self.lookups.fetch_add(1, Ordering::Relaxed);
                Err(KeySourceError::UnknownKey)
            }

            async fn refresh(&self) -> Result<(), KeySourceError> {
                Ok(())
            }
        }

        /// Stand-in for `Self::dispatch`'s handler invocation: reached only
        /// when `verify_before_settlement` resolves to `ControlFlow::Continue`,
        /// exactly as `Self::dispatch` only reaches `self.handlers.get(...)`
        /// in that case.
        #[expect(
            clippy::too_many_arguments,
            reason = "mirrors verify_before_settlement's own parameter list plus the test's \
                      handler-call counter; splitting it would not make either side clearer"
        )]
        async fn dispatch_like<A, AF, R, RF>(
            envelope_security: Option<&InboundEnvelopeSecurity>,
            envelope: &BusEnvelope,
            destination: &str,
            observed_user_id: Option<&str>,
            ack_on_receive: bool,
            ack: A,
            reject: R,
            handler_calls: &AtomicUsize,
        ) -> DeliveryDisposition
        where
            A: FnOnce() -> AF,
            AF: Future<Output = DeliveryDisposition>,
            R: FnOnce(EnvelopeSecurityError) -> RF,
            RF: Future<Output = DeliveryDisposition>,
        {
            match RabbitMqWorker::verify_before_settlement(
                envelope_security,
                envelope,
                destination,
                observed_user_id,
                ack_on_receive,
                ack,
                reject,
            )
            .await
            {
                ControlFlow::Break(disposition) => disposition,
                ControlFlow::Continue(_) => {
                    handler_calls.fetch_add(1, Ordering::SeqCst);
                    DeliveryDisposition::Settled
                }
            }
        }

        fn noop_ack() -> DeliveryDisposition {
            DeliveryDisposition::Settled
        }

        #[tokio::test]
        async fn a_forged_envelope_never_reaches_the_handler() {
            let security = required_security();
            let envelope = forged_envelope(ANNOUNCED_DESTINATION);
            let handler_calls = AtomicUsize::new(0);
            let reject_error = std::sync::Mutex::new(None);

            let disposition = dispatch_like(
                Some(&security),
                &envelope,
                ANNOUNCED_DESTINATION,
                None,
                true,
                || async { noop_ack() },
                |err| {
                    *reject_error.lock().expect("lock") = Some(err);
                    async { DeliveryDisposition::LeftForRedelivery }
                },
                &handler_calls,
            )
            .await;

            assert_eq!(disposition, DeliveryDisposition::LeftForRedelivery);
            assert_eq!(
                handler_calls.load(Ordering::SeqCst),
                0,
                "a forged envelope must never reach the handler"
            );
            assert!(matches!(
                *reject_error.lock().expect("lock"),
                Some(EnvelopeSecurityError::SignatureMismatch)
            ));
        }

        #[tokio::test]
        async fn a_rerouted_envelope_is_rejected_as_a_destination_mismatch() {
            let security = required_security();
            // Signed for ANNOUNCED_DESTINATION, but the delivery actually
            // arrived on REROUTED_DESTINATION: a valid signature produced
            // for one queue replayed onto another.
            let envelope = signed_envelope(ANNOUNCED_DESTINATION);
            let handler_calls = AtomicUsize::new(0);
            let reject_error = std::sync::Mutex::new(None);

            let disposition = dispatch_like(
                Some(&security),
                &envelope,
                REROUTED_DESTINATION,
                None,
                true,
                || async { noop_ack() },
                |err| {
                    *reject_error.lock().expect("lock") = Some(err);
                    async { DeliveryDisposition::LeftForRedelivery }
                },
                &handler_calls,
            )
            .await;

            assert_eq!(disposition, DeliveryDisposition::LeftForRedelivery);
            assert_eq!(
                handler_calls.load(Ordering::SeqCst),
                0,
                "a rerouted envelope must never reach the handler"
            );
            // Distinct from a forged envelope's rejection reason: a caller
            // reading this error (or the log line it feeds) can tell a
            // destination mismatch apart from a broken signature.
            assert!(matches!(
                *reject_error.lock().expect("lock"),
                Some(EnvelopeSecurityError::DestinationMismatch)
            ));
        }

        #[tokio::test]
        async fn a_correctly_signed_envelope_reaches_the_handler() {
            // Symmetric to the two rejection tests above: a worker that
            // rejected every envelope would also satisfy them, so this
            // proves a validly signed one, delivered to the destination it
            // was signed for, still reaches the handler under the same
            // `Required` policy.
            let security = required_security();
            let envelope = signed_envelope(ANNOUNCED_DESTINATION);
            let handler_calls = AtomicUsize::new(0);
            let ack_called = AtomicBool::new(false);

            let disposition = dispatch_like(
                Some(&security),
                &envelope,
                ANNOUNCED_DESTINATION,
                None,
                true,
                || async {
                    ack_called.store(true, Ordering::SeqCst);
                    noop_ack()
                },
                |_err| async { DeliveryDisposition::LeftForRedelivery },
                &handler_calls,
            )
            .await;

            assert_eq!(disposition, DeliveryDisposition::Settled);
            assert_eq!(handler_calls.load(Ordering::SeqCst), 1);
            assert!(ack_called.load(Ordering::SeqCst));
        }

        #[tokio::test]
        async fn verification_precedes_the_ack_on_receive_settlement() {
            // A worker under AckMode::AckOnReceive settles before the
            // handler runs, but must never settle a delivery whose producer
            // failed verification as a success: proved here by asserting
            // `ack` is never called, not merely that the final disposition
            // happens to look right.
            let security = required_security();
            let envelope = forged_envelope(ANNOUNCED_DESTINATION);
            let ack_called = AtomicBool::new(false);
            let reject_called = AtomicBool::new(false);

            let outcome = RabbitMqWorker::verify_before_settlement(
                Some(&security),
                &envelope,
                ANNOUNCED_DESTINATION,
                None,
                true,
                || async {
                    ack_called.store(true, Ordering::SeqCst);
                    noop_ack()
                },
                |_err| async {
                    reject_called.store(true, Ordering::SeqCst);
                    DeliveryDisposition::LeftForRedelivery
                },
            )
            .await;

            assert!(matches!(
                outcome,
                ControlFlow::Break(DeliveryDisposition::LeftForRedelivery)
            ));
            assert!(
                reject_called.load(Ordering::SeqCst),
                "a rejected envelope must be settled through the poison path"
            );
            assert!(
                !ack_called.load(Ordering::SeqCst),
                "ack-on-receive must never settle a delivery whose producer failed \
                 verification as a success"
            );
        }

        #[tokio::test]
        async fn an_unsigned_envelope_passes_under_the_named_derogation() {
            let security = derogation_security();
            let envelope = unsigned_envelope();
            let handler_calls = AtomicUsize::new(0);
            let ack_called = AtomicBool::new(false);

            let disposition = dispatch_like(
                Some(&security),
                &envelope,
                ANNOUNCED_DESTINATION,
                None,
                true,
                || async {
                    ack_called.store(true, Ordering::SeqCst);
                    noop_ack()
                },
                |_err| async { DeliveryDisposition::LeftForRedelivery },
                &handler_calls,
            )
            .await;

            assert_eq!(disposition, DeliveryDisposition::Settled);
            assert_eq!(handler_calls.load(Ordering::SeqCst), 1);
            assert!(ack_called.load(Ordering::SeqCst));
        }

        #[tokio::test]
        async fn a_signed_envelope_is_still_verified_under_the_derogation() {
            // The derogation tolerates the *absence* of a signature; it must
            // never skip verification of one that is present. A worker that
            // short-circuits to "always accept" once the derogation is
            // configured would pass the previous test but fail this one.
            let security = derogation_security();
            let envelope = forged_envelope(ANNOUNCED_DESTINATION);
            let handler_calls = AtomicUsize::new(0);
            let ack_called = AtomicBool::new(false);
            let reject_error = std::sync::Mutex::new(None);

            let disposition = dispatch_like(
                Some(&security),
                &envelope,
                ANNOUNCED_DESTINATION,
                None,
                true,
                || async {
                    ack_called.store(true, Ordering::SeqCst);
                    noop_ack()
                },
                |err| {
                    *reject_error.lock().expect("lock") = Some(err);
                    async { DeliveryDisposition::LeftForRedelivery }
                },
                &handler_calls,
            )
            .await;

            assert_eq!(disposition, DeliveryDisposition::LeftForRedelivery);
            assert_eq!(
                handler_calls.load(Ordering::SeqCst),
                0,
                "a broken signature must still be rejected under the derogation"
            );
            assert!(!ack_called.load(Ordering::SeqCst));
            assert!(matches!(
                *reject_error.lock().expect("lock"),
                Some(EnvelopeSecurityError::SignatureMismatch)
            ));
        }

        #[tokio::test]
        async fn an_unconfigured_worker_behaves_exactly_as_before() {
            // No `InboundEnvelopeSecurity` is ever constructed for an
            // unconfigured worker, so there is no verification key source it
            // could reach for; this counting source stands in for one that
            // exists elsewhere in the process (shared across workers) but
            // was never wired into this one, and must stay untouched.
            let counting = CountingKeySource::default();
            let lookups = counting.lookups();
            let envelope = unsigned_envelope();
            let handler_calls = AtomicUsize::new(0);
            let ack_called = AtomicBool::new(false);

            let disposition = dispatch_like(
                None,
                &envelope,
                ANNOUNCED_DESTINATION,
                None,
                true,
                || async {
                    ack_called.store(true, Ordering::SeqCst);
                    noop_ack()
                },
                |_err| async { DeliveryDisposition::LeftForRedelivery },
                &handler_calls,
            )
            .await;

            assert_eq!(disposition, DeliveryDisposition::Settled);
            assert_eq!(handler_calls.load(Ordering::SeqCst), 1);
            assert!(ack_called.load(Ordering::SeqCst));
            assert_eq!(
                lookups.load(Ordering::Relaxed),
                0,
                "an unconfigured worker must never consult a verification key source"
            );
        }

        // ----------------------------------------------------- user-id checks

        #[tokio::test]
        async fn a_mismatched_user_id_is_rejected() {
            // An implementation that never looks at `observed_user_id` would
            // pass every test above and this one would catch it: the
            // envelope is validly signed, so only the user-id comparison can
            // explain a rejection here.
            let security = required_security();
            let envelope = signed_envelope(ANNOUNCED_DESTINATION);
            let handler_calls = AtomicUsize::new(0);
            let ack_called = AtomicBool::new(false);
            let reject_error = std::sync::Mutex::new(None);

            let disposition = dispatch_like(
                Some(&security),
                &envelope,
                ANNOUNCED_DESTINATION,
                Some("someone-else"),
                true,
                || async {
                    ack_called.store(true, Ordering::SeqCst);
                    noop_ack()
                },
                |err| {
                    *reject_error.lock().expect("lock") = Some(err);
                    async { DeliveryDisposition::LeftForRedelivery }
                },
                &handler_calls,
            )
            .await;

            assert_eq!(disposition, DeliveryDisposition::LeftForRedelivery);
            assert_eq!(
                handler_calls.load(Ordering::SeqCst),
                0,
                "a delivery whose user-id disagrees with the verified issuer must never \
                 reach the handler"
            );
            assert!(
                !ack_called.load(Ordering::SeqCst),
                "the mismatch must be caught before the ack-on-receive settle"
            );
            assert!(matches!(
                *reject_error.lock().expect("lock"),
                Some(EnvelopeSecurityError::BrokerUserMismatch)
            ));
        }

        #[tokio::test]
        async fn an_absent_user_id_is_not_a_rejection() {
            // The symmetric case: an implementation that rejected as soon as
            // a principal exists, regardless of whether `user-id` was even
            // present, would fail here while passing the mismatch test above.
            let security = required_security();
            let envelope = signed_envelope(ANNOUNCED_DESTINATION);
            let handler_calls = AtomicUsize::new(0);
            let ack_called = AtomicBool::new(false);

            let disposition = dispatch_like(
                Some(&security),
                &envelope,
                ANNOUNCED_DESTINATION,
                None,
                true,
                || async {
                    ack_called.store(true, Ordering::SeqCst);
                    noop_ack()
                },
                |_err| async { DeliveryDisposition::LeftForRedelivery },
                &handler_calls,
            )
            .await;

            assert_eq!(disposition, DeliveryDisposition::Settled);
            assert_eq!(handler_calls.load(Ordering::SeqCst), 1);
            assert!(ack_called.load(Ordering::SeqCst));
        }

        #[tokio::test]
        async fn a_matching_user_id_passes() {
            // Without this test, an implementation that rejected every
            // present `user-id` (matching or not) would still pass the two
            // tests above.
            let security = required_security();
            let envelope = signed_envelope(ANNOUNCED_DESTINATION);
            let handler_calls = AtomicUsize::new(0);
            let ack_called = AtomicBool::new(false);

            let disposition = dispatch_like(
                Some(&security),
                &envelope,
                ANNOUNCED_DESTINATION,
                Some(issuer().as_str()),
                true,
                || async {
                    ack_called.store(true, Ordering::SeqCst);
                    noop_ack()
                },
                |_err| async { DeliveryDisposition::LeftForRedelivery },
                &handler_calls,
            )
            .await;

            assert_eq!(disposition, DeliveryDisposition::Settled);
            assert_eq!(handler_calls.load(Ordering::SeqCst), 1);
            assert!(ack_called.load(Ordering::SeqCst));
        }

        #[tokio::test]
        async fn a_user_id_is_ignored_without_a_verified_principal() {
            // The check only ever compares against a principal a signature
            // was actually checked against. An unsigned envelope accepted
            // under the derogation never establishes one, so a `user-id`
            // that would mismatch any real issuer must still pass here: an
            // implementation that compared against, say, an empty issuer
            // would reject this and fail the derogation's own contract.
            let security = derogation_security();
            let envelope = unsigned_envelope();
            let handler_calls = AtomicUsize::new(0);
            let ack_called = AtomicBool::new(false);

            let disposition = dispatch_like(
                Some(&security),
                &envelope,
                ANNOUNCED_DESTINATION,
                Some("someone-else"),
                true,
                || async {
                    ack_called.store(true, Ordering::SeqCst);
                    noop_ack()
                },
                |_err| async { DeliveryDisposition::LeftForRedelivery },
                &handler_calls,
            )
            .await;

            assert_eq!(disposition, DeliveryDisposition::Settled);
            assert_eq!(handler_calls.load(Ordering::SeqCst), 1);
            assert!(ack_called.load(Ordering::SeqCst));
        }

        #[test]
        fn no_configured_security_enforces_nothing() {
            assert_eq!(
                authentication_from_verification(None, None),
                PublisherAuthentication::NotEnforced
            );
        }

        #[test]
        fn configured_security_without_a_principal_is_a_waiver() {
            let security = derogation_security();
            assert_eq!(
                authentication_from_verification(Some(&security), None),
                PublisherAuthentication::WaivedUnsigned
            );
        }

        #[tokio::test]
        async fn a_principal_becomes_an_authenticated_publisher() {
            let security = required_security();
            let envelope = signed_envelope(ANNOUNCED_DESTINATION);
            let principal = security
                .verify(&envelope, ANNOUNCED_DESTINATION)
                .await
                .expect("a correctly signed envelope must verify")
                .expect("a signed envelope must yield a principal");
            match authentication_from_verification(Some(&security), Some(&principal)) {
                PublisherAuthentication::Authenticated(identity) => {
                    assert_eq!(identity.issuer(), "billing-service");
                }
                other => panic!("expected an authenticated publisher, got {other:?}"),
            }
        }
    }
}
