# Changelog

All notable changes to this crate are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this crate adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

The workspace [CHANGELOG.md](https://github.com/nubster-opensources/hexeract/blob/main/CHANGELOG.md) is the complete history of every release, including the changes to this crate that are not repeated here (configurable TLS, the plaintext transport refusal, envelope security on the transport, `ReplyUndeliverable`, the RabbitMQ 4.4.1 test baseline and more). This file keeps the entries specific to this crate.

## [Unreleased]

## [0.7.0] - 2026-12-09

### Added

- `RabbitMqWorkerBuilder::shutdown_grace` and `DEFAULT_SHUTDOWN_GRACE` (30
  seconds), the time in-flight handlers get after cancellation. Handlers still
  running when it expires are aborted and `RabbitMqWorker::run` returns the new
  `hexeract_bus::BusError::ShutdownDrainTimedOut { abandoned, grace }`, which is
  not a connection failure. (#425)
- The reply inbox now reports the identity it verified instead of discarding it: the principal established when a reply's signature is checked reaches the waiting caller as a `hexeract_bus::ReplyAuthentication`, readable through `RequestClient::request_authenticated`. A client with no envelope security reports `NotEnforced`, which is the historical behaviour made visible rather than a change of it. Rejection is unaffected: a reply that fails verification still never reaches a correlation slot. (#551)
- Exclusive, auto-delete, server-named reply inbox (`declare_reply_inbox` / `run_reply_inbox`) consumed on a connection distinct from the auto-recovering publisher, routing every delivery to a `hexeract_bus::RequestRegistry` by request id, read from the `x-hexeract-request-id` header. (#400)
- `connect_request_client`, assembling a ready-to-use `RequestClient<RabbitMqTransport>`: an auto-recovering publisher transport plus a supervised reply inbox whose background task drains in-flight requests, reconnects and re-declares a fresh inbox on broker loss. On loss, the supervisor marks the inbox `Reconnecting` **before** it drains the registry, never after: that order is what makes a call registering after the drain observe the reconnect instead of a stale ready inbox it would wait out its whole timeout against. (#400)
- `RabbitMqWorkerBuilder::register_request_handler`, registering a `RequestHandler` on the worker so an incoming request is dispatched and its reply, or an encoded error, published back automatically via `RepliedHandler`. (#401)
- `RabbitMqWorkerBuilder::register_request_handler_with_counters`, registering the same responder while sharing a `ResponderCounters` handle that reports invalid reply destinations, request identities and protocol versions rejected before handler dispatch. (#491)
- `AmqpMetadataLimits`, bounding AMQP metadata in both directions: at most
  `DEFAULT_MAX_HEADERS` (64) top-level headers, `DEFAULT_MAX_HEADER_KEY_BYTES`
  (128) bytes per key, `DEFAULT_MAX_HEADER_VALUE_BYTES` (8 KiB) per top-level
  value and `DEFAULT_MAX_METADATA_BYTES` (32 KiB) across all keys and values.
  Every dimension is a byte length, input sitting exactly on a limit is
  accepted, a one-byte overflow is rejected, and zero is a valid deny-all
  value. Configure it with `RabbitMqTransportConfig::with_metadata_limits`,
  `RabbitMqWorkerBuilder::metadata_limits` or
  `RabbitMqRequestClientConfig::with_metadata_limits`; the request-client
  setting reaches the publisher and every reply inbox the supervisor rebuilds
  after a reconnect. (#448)
- `RabbitMqRequestClientConfig::with_outbound_envelope_security`, signing
  every request the client publishes: the outbound counterpart of
  `with_envelope_security`, which only verifies the replies that come back. The
  value reaches the publisher transport `connect_request_client_with_config`
  builds internally, so a client signs its requests without giving up the
  supervised reply inbox that reconnects and re-declares a fresh inbox after
  a broker loss. Absent by default, in which case a request leaves unsigned
  exactly as before. (#551)

### Changed

- **Breaking behaviour change.** `RabbitMqWorkerBuilder::max_buffered(0)` is
  refused: `build()` returns `BusError::Internal` instead of treating zero as
  "no bound". Migration: omit the `max_buffered` call for a `no_ack` consumer
  without a bound. (#425)
- **Breaking behaviour change.** `RabbitMqWorker::run` returns `Ok(())` only
  when every in-flight handler finished within the shutdown grace period, and
  `BusError::ShutdownDrainTimedOut` otherwise; it used to return `Ok(())` and
  leave the tasks running. When `run` exits on a lost connection it drains the
  in-flight handlers for the same grace period without cancelling them, then
  returns the original connection error. A worker parked on a full
  `max_buffered` bound leaves it as soon as the token fires. Migration: a
  supervisor that restarts the worker on any error must first test
  `cancel.is_cancelled()`, as the example in the `run` documentation shows.
  `AckMode::Unacknowledged` remains at-most-once. (#425)
- **Breaking behaviour change.** `ctx.cancellation` in a worker handler is now
  a child of the token passed to `run`, for every ack mode, so a handler that
  selects on it observes the shutdown. It used to be a fresh token. A handler
  that selects on it exits earlier, and under `AckMode::Manual` an error
  returned because of the cancellation goes through the retry path, which keeps
  at-least-once. (#425)
- Breaking: `BusError::Connection` is now a struct variant `{ source, retryable }`.
  Build it with `BusError::connection(source, retryable)` and read the transience
  classification with `BusError::is_retryable_connection()`.
- Publishing an envelope whose application headers use any ASCII case variant
  of the reserved `x-hexeract-*` namespace now fails with
  `BusError::ReservedHeaderNamespace` instead of putting the header on the
  wire. Reserved keys are accepted from the wire in canonical lowercase only:
  `X-Hexeract-Request-Id` is invalid metadata, never an alias. (#448)
- Breaking: the public surface settles on one configuration style.
  `RabbitMqConnectionConfig` carries the retry settings
  (`with_retry_attempts`, `with_retry_base_delay`), so `connect` now retries and
  `connect_with_retry` and `connect_with_retry_with_config` are removed.
  `RabbitMqTransportConfig` gains `with_exchange` and `fire_and_forget` and is
  what `RabbitMqTransport::new_with_config` takes; `new_with_transport_config`,
  `with_exchange` and `with_exchange_with_config` are removed and
  `RabbitMqTransport::from_connection` is no longer public.
  `RabbitMqRequestClientConfig` has private fields and `with_*` setters, and
  `RabbitMqRequestClientConfigBuilder` is removed. `RabbitMqWorkerConfig` is
  no longer public. `RabbitMqWorkerBuilder::declare_queue()` opts in to
  declaring the consumed queue at startup.

### Fixed

- Concurrent publications share the channel pool: the pooled channel is
  released as soon as the publish is sent and the confirm is awaited on a clone
  of the channel, instead of holding the channel for the whole round trip.
  Recovery after a failed confirm is unchanged. (#344)
- The `no_ack` shutdown test waits for the handlers to start with a rendezvous
  instead of polling a counter. (#525)
- A small payload can no longer smuggle unbounded metadata past the worker's
  resource bounds: `max_payload_bytes` never covered the AMQP field table, so
  a tiny message could still carry a large one, which the worker cloned into a
  `BusEnvelope` and handed to a typed handler. Inbound tables are now measured
  before anything is copied, counting nested arrays and tables iteratively so
  attacker-controlled nesting cannot consume the call stack, and only valid
  UTF-8 long strings reach the envelope. A delivery refused this way follows
  the existing poison path without reaching a handler, and its dead-letter copy
  rebuilds its AMQP properties with an empty field table rather than
  republishing the metadata just refused. The reply inbox applies the same
  limits through the same decoder and drops a violation before it can take a
  correlation slot. Errors and logs report a reason and sizes only, never a
  header key or value. These limits run after `lapin` has decoded a delivery,
  so they bound the client's work and complement broker ingress limits rather
  than replacing them; authenticating metadata remains out of scope (#444).
  (#448)
- The publisher self-heals after a broker outage: the connection enables lapin
  auto-recovery, so a long-lived publisher transparently reconnects and replays
  its topology instead of failing forever (#334).
- A publish issued during the reconnect window is retried once across the
  recovered channel, so a transient blip does not surface as a publish failure
  (#334).
- Connect fails fast on a permanent authentication failure (`ACCESS_REFUSED`)
  instead of hammering the broker through the whole retry budget. The
  publisher's recovery backoff is bounded so a refused or unreachable connect
  returns promptly rather than looping for minutes (#340).
- The consumer worker deliberately does not enable lapin auto-recovery: a dead
  broker ends its consumer stream so `RabbitMqWorker::run` returns a connection
  error for its supervisor to rebuild and restart, instead of blocking forever
  while lapin keeps the subscription in recovery. Auto-recovery is reserved for
  the long-lived publisher, which has no supervisor to rebuild it (#334).
- Transient requeue nacks are paced, ending the redelivery hot loop that spun
  the CPU when a retry or dead-letter publish kept failing (#336).
- In-flight `no_ack` handlers are drained at shutdown, so a cancelled
  unacknowledged consumer no longer silently loses messages that the broker had
  already removed from the queue (#338).
