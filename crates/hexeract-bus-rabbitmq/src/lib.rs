//! RabbitMQ transport backend for the Hexeract messaging framework.
//!
//! This crate plugs the `hexeract-bus` [`hexeract_bus::Transport`]
//! contract on top of [`lapin`], the de-facto async AMQP 0.9.1 client
//! for Rust. It ships these building blocks:
//!
//! - [`RabbitMqConnection`]: a thin wrapper over [`lapin::Connection`]
//!   that exposes a bounded retry loop for the **initial** connection.
//!   A consumer connection does not reconnect on its own: if the broker
//!   drops it the worker surfaces
//!   [`hexeract_bus::BusError::Connection`] and the caller rebuilds the
//!   worker (see [`worker::RabbitMqWorker::run`] for the recommended
//!   supervisor loop). The publisher connection, in contrast, enables
//!   `lapin` auto-recovery and heals itself after a broker outage.
//! - [`ChannelPool`]: a small per-publisher pool of [`lapin::Channel`]
//!   handles, reusing channels across publishes instead of opening one
//!   per call.
//! - [`RabbitMqTransport`]: the actual [`hexeract_bus::Transport`]
//!   implementation. Constructed from an AMQP URI and either the
//!   default exchange or a typed [`hexeract_bus::Exchange`].
//! - The [`topology`] module: dev-convenience helpers that apply
//!   `hexeract-bus` topology declarations on a running broker.
//! - Request/reply: [`connect_request_client`] assembles a ready-to-use
//!   [`hexeract_bus::RequestClient`] on an exclusive reply inbox that a
//!   supervisor keeps alive across broker losses, and
//!   [`worker::RabbitMqWorkerBuilder::register_request_handler`] serves
//!   requests on the responder side.
//!
//! Integration testing relies on `testcontainers` against a real
//! RabbitMQ container; those tests are tagged `#[ignore]` and run via
//! `cargo test -p hexeract-bus-rabbitmq -- --ignored`.

/// Publisher confirm mapping shared by the transport and the worker.
pub(crate) mod confirm;
/// Bounded reconnect loop around a `lapin` connection.
pub mod connection;
/// Application-facing surface for envelope signing and verification material.
pub mod envelope_security;
/// Bounded AMQP metadata codec shared by the transport, worker and reply inbox.
pub mod metadata;
/// Per-publisher pool of `lapin` channels.
pub mod pool;
/// Consumer for the exclusive, auto-delete reply inbox of the
/// request-reply client path.
pub(crate) mod reply_inbox;
/// Dedicated reply publisher, always targeting the AMQP default exchange.
pub mod reply_publisher;
/// Facade assembling a supervised request-reply client.
pub mod request_client;
/// Topology declaration helpers backed by lapin.
pub mod topology;
/// [`hexeract_bus::Transport`] implementation backed by RabbitMQ.
pub mod transport;
/// Consumer worker dispatching to typed handlers.
pub mod worker;

pub use connection::RabbitMqConnection;
pub use connection::RabbitMqConnectionConfig;
pub use connection::redact_uri;
pub use envelope_security::InboundEnvelopeSecurity;
pub use envelope_security::OutboundEnvelopeSecurity;
pub use lapin::tcp::OwnedIdentity;
pub use lapin::tcp::OwnedTLSConfig;
pub use metadata::AmqpMetadataLimits;
pub use metadata::DEFAULT_MAX_HEADER_KEY_BYTES;
pub use metadata::DEFAULT_MAX_HEADER_VALUE_BYTES;
pub use metadata::DEFAULT_MAX_HEADERS;
pub use metadata::DEFAULT_MAX_METADATA_BYTES;
pub use pool::ChannelPool;
pub use pool::PooledChannel;
pub use reply_publisher::RabbitMqReplyPublisher;
pub use request_client::RabbitMqRequestClientConfig;
pub use request_client::connect_request_client;
pub use request_client::connect_request_client_with_config;
pub use topology::bind_queue;
pub use topology::declare_exchange;
pub use topology::declare_queue;
pub use topology::ensure_topology;
pub use transport::RabbitMqTransport;
pub use transport::RabbitMqTransportConfig;
pub use worker::AckMode;
pub use worker::DEFAULT_SHUTDOWN_GRACE;
pub use worker::RabbitMqWorker;
pub use worker::RabbitMqWorkerBuilder;

/// Test-only entry point for [`reply_inbox::declare_reply_inbox`].
///
/// Reexported so the crate's own `tests/` integration suite, which lives
/// outside the crate for privacy purposes, can drive the reply inbox
/// consumer end to end. Not part of the crate's public contract: it may
/// change or disappear without a semver bump.
#[doc(hidden)]
pub use reply_inbox::declare_reply_inbox as declare_reply_inbox_for_test;
/// Test-only entry point for [`reply_inbox::run_reply_inbox`].
///
/// See [`declare_reply_inbox_for_test`] for why this is reexported.
#[doc(hidden)]
pub use reply_inbox::run_reply_inbox as run_reply_inbox_for_test;
