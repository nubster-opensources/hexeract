//! Message bus primitives for the Hexeract messaging framework.
//!
//! This crate ships the backend-agnostic primitives the rest of the bus
//! ecosystem composes on top of: the [`Message`] marker trait, the
//! in-flight [`BusEnvelope`] carried across the wire, the unified
//! [`BusError`] type, the strongly-typed topology declarations
//! ([`Exchange`], [`Queue`], [`Binding`], [`RoutingKey`]), the
//! backend-agnostic [`Transport`] publish contract and the
//! consumer-side dispatch primitives ([`Handler`], [`ErasedHandler`],
//! [`TypedHandler`]).
//!
//! It also ships the backend-agnostic request-reply primitives: the
//! [`Request`] trait naming a typed reply, [`RequestClient`] (configured
//! per call through [`RequestOptions`]) and [`RequestError`] (with its
//! [`ProtocolViolation`] source) on the caller side, [`RequestHandler`],
//! [`RequestContext`] and [`RepliedHandler`] on the responder side,
//! and the [`RequestRegistry`] (with its RAII [`PendingReply`] guard)
//! routing a reply back to its in-flight request by request identity. A
//! failed reply carries only a closed-set [`RemoteErrorType`] category plus
//! the request identity, never a free-form failure message: the full trace
//! stays on the responder side. The wire contract between the two sides
//! ([`REPLY_STATUS_HEADER`], [`REPLY_STATUS_OK`], [`REPLY_STATUS_ERROR`],
//! [`REPLY_ERROR_MESSAGE_TYPE`], [`RemoteErrorPayload`]) is documented in
//! full in the [RPC protocol](https://github.com/nubster-opensources/hexeract/blob/main/docs/architecture/rpc-protocol.md)
//! reference.
//!
//! It also ships end-to-end envelope authentication: [`EnvelopeSigner`] binds
//! a deterministic canonical representation of an envelope to its
//! destination and intended [`Audience`] with an Ed25519 signature, and
//! [`EnvelopeVerifier`] checks that binding before any typed decoding, using
//! key material supplied by an application-wired [`VerificationKeySource`].
//! Verification is required by default; an application that deliberately
//! runs without it opts out with
//! [`VerificationPolicy::AllowInsecureUnauthenticatedEnvelopes`]. A
//! successful verification yields a [`VerifiedPrincipal`], the only way to
//! obtain one. TLS still protects a single connection hop: this protects the
//! message itself, end to end. A request caller reads that same proof for
//! the reply it receives through [`RequestClient::request_authenticated`].
//!
//! Backend implementations live in companion crates such as
//! `hexeract-bus-rabbitmq`.

/// Per-call observation of one request-reply attempt: its span and its
/// contribution to a [`RequestClient`]'s counters.
pub(crate) mod call_observation;
/// Absolute deadlines carried across the bus by the request-reply protocol.
pub mod deadline;
/// In-flight representation of a message crossing the bus.
pub mod envelope;
/// End-to-end authenticity and integrity of envelopes crossing the bus.
pub mod envelope_security;
/// Errors raised by the bus primitives, transports and workers.
pub mod error;
/// Consumer-side dispatch primitives invoked by the bus worker.
pub mod handler;
/// Marker trait for domain messages that flow through the bus.
pub mod message;
/// Contract for publishing a raw message with a caller-supplied id.
pub mod raw_publish;
/// Sanitized failure payload published on the request-reply error channel.
pub mod remote_error;
/// Adapter that erases a [`RequestHandler`] into an [`ErasedHandler`].
pub mod replied_handler;
/// Whether an inbound delivery is an acceptable reply for a pending slot.
pub mod reply_acceptance;
/// What a request caller learns about the identity that signed its reply.
pub mod reply_authentication;
/// The destination a reply is published to, validated at construction.
pub mod reply_destination;
/// Shared state of the reply inbox a [`RequestClient`] publishes its
/// return address into.
pub mod reply_inbox_state;
/// Contract for publishing a reply, isolated from application routing.
pub mod reply_publisher;
/// What an operator counts when a reply delivery is refused.
pub mod reply_rejection_kind;
/// Trait for messages that expect a single typed reply.
pub mod request;
/// Generic request-reply client built on top of a [`Transport`].
pub mod request_client;
/// Point-in-time totals of calls issued through a [`RequestClient`].
pub mod request_client_counters;
/// Opaque handle binding a request client's reply-inbox consumer task to its
/// completion signal.
pub mod request_client_supervisor;
/// What a request handler knows about the call it is serving.
pub mod request_context;
/// Errors observed by the caller of a request-reply round trip.
pub mod request_error;
/// Responder-side handler that produces a typed reply for a [`Request`].
pub mod request_handler;
/// Per-call overrides for a request issued through a [`RequestClient`].
pub mod request_options;
/// Closed-set categorization of a finished request-reply call.
pub(crate) mod request_outcome;
/// Rendezvous point between request callers and reply deliveries, keyed by
/// request identity.
pub mod request_registry;
/// Shared counters for requests rejected before responder dispatch.
pub mod responder_counters;
/// Wire constants of the request-reply protocol.
pub mod rpc_protocol;
/// Bounded memory of the identities that recently left the slot table.
mod slot_retirement;
/// Test-only capture of spans and events emitted through `tracing`.
#[cfg(test)]
pub(crate) mod span_capture;
/// Strongly-typed topology declarations shared by transports.
pub mod topology;
/// Backend-agnostic publish contract implemented by bus backends.
pub mod transport;
/// Why a transport refused a delivery before any verdict on its content.
pub mod transport_refusal;

pub use deadline::Deadline;
pub use deadline::DeadlineReading;
pub use deadline::DeadlineViolation;
pub use deadline::LocalDeadline;
pub use deadline::MAX_DEADLINE_HORIZON;
pub use envelope::BusEnvelope;
pub use envelope_security::error::EnvelopeSecurityError;
pub use envelope_security::error::IdentityKind;
pub use envelope_security::identity::Audience;
pub use envelope_security::identity::Issuer;
pub use envelope_security::identity::KeyId;
pub use envelope_security::identity::SignatureAlgorithm;
pub use envelope_security::key_source::InvalidVerificationKey;
pub use envelope_security::key_source::KeySourceError;
pub use envelope_security::key_source::SigningKeyHandle;
pub use envelope_security::key_source::SigningKeySource;
pub use envelope_security::key_source::StaticKeySource;
pub use envelope_security::key_source::VerificationKey;
pub use envelope_security::key_source::VerificationKeySource;
pub use envelope_security::policy::DEFAULT_KEY_REFRESH_INTERVAL;
pub use envelope_security::policy::EnvelopeSecurityConfig;
pub use envelope_security::policy::MIN_KEY_REFRESH_INTERVAL;
pub use envelope_security::policy::VerificationPolicy;
pub use envelope_security::principal::VerifiedPrincipal;
pub use envelope_security::signer::EnvelopeSigner;
pub use envelope_security::signer::SecurityHeaders;
pub use envelope_security::signer::SigningContext;
pub use envelope_security::verifier::EnvelopeVerifier;
pub use envelope_security::verifier::VerificationContext;
pub use error::BusError;
pub use error::InvalidMetadataReason;
pub use error::MetadataLimit;
pub use handler::BoxFuture;
pub use handler::ErasedHandler;
pub use handler::Handler;
pub use handler::TypedHandler;
pub use message::Message;
pub use raw_publish::RawBusPublish;
pub use remote_error::RemoteErrorPayload;
pub use remote_error::RemoteErrorType;
pub use replied_handler::RepliedHandler;
pub use reply_acceptance::ReplyExpectation;
pub use reply_acceptance::ReplyRejection;
pub use reply_authentication::ReplyAuthentication;
pub use reply_destination::ReplyDestination;
pub use reply_destination::ReplyDestinationError;
pub use reply_inbox_state::ReplyInboxState;
pub use reply_publisher::ReplyPublisher;
pub use reply_rejection_kind::ReplyRejectionKind;
pub use request::Request;
pub use request_client::AuthenticatedReply;
pub use request_client::RequestClient;
pub use request_client_counters::RequestClientCountersSnapshot;
pub use request_client_supervisor::RequestClientSupervisor;
pub use request_context::RequestContext;
pub use request_error::ProtocolViolation;
pub use request_error::RequestError;
pub use request_handler::RequestHandler;
pub use request_options::RequestOptions;
pub use request_registry::DEFAULT_MAX_IN_FLIGHT;
pub use request_registry::PendingReply;
pub use request_registry::RegisterRejection;
pub use request_registry::ReplyCountersSnapshot;
pub use request_registry::RequestRegistry;
pub use responder_counters::ResponderCounters;
pub use responder_counters::ResponderCountersSnapshot;
pub use rpc_protocol::DEADLINE_HEADER;
pub use rpc_protocol::PROTOCOL_VERSION;
pub use rpc_protocol::PROTOCOL_VERSION_HEADER;
pub use rpc_protocol::REPLY_ERROR_MESSAGE_TYPE;
pub use rpc_protocol::REPLY_STATUS_ERROR;
pub use rpc_protocol::REPLY_STATUS_HEADER;
pub use rpc_protocol::REPLY_STATUS_OK;
pub use rpc_protocol::REQUEST_ID_HEADER;
pub use rpc_protocol::RESERVED_HEADER_PREFIX;
pub use rpc_protocol::is_reserved_header;
pub use rpc_protocol::read_deadline;
pub use topology::Binding;
pub use topology::Exchange;
pub use topology::ExchangeKind;
pub use topology::Queue;
pub use topology::RoutingKey;
pub use transport::Transport;
pub use transport_refusal::TransportRefusal;

#[cfg(test)]
mod tests {
    use crate::replied_handler::ResponderOutcome;
    use crate::reply_rejection_kind::ReplyRejectionKind;
    use crate::request_outcome::{RequestOutcome, TransportCause};

    /// Every label rendered by a group of same-typed values must be
    /// non-empty and pairwise distinct.
    fn assert_labels_are_frozen_and_distinct<T: Copy>(
        values: &[T],
        as_str: impl Fn(T) -> &'static str,
        group: &str,
    ) {
        let labels: Vec<&'static str> = values.iter().copied().map(as_str).collect();
        for label in &labels {
            assert!(
                !label.is_empty(),
                "{group}: every value must render a non-empty label"
            );
        }
        let mut unique = labels.clone();
        unique.sort_unstable();
        unique.dedup();
        assert_eq!(
            unique.len(),
            values.len(),
            "{group}: labels must all be distinct, got {labels:?}"
        );
    }

    /// The `as_str` labels are frozen across every
    /// enum this brief introduces: 8 client outcomes, 3 transport causes, 6
    /// reply-rejection kinds, 6 responder outcomes. Each group's labels
    /// must be non-empty and pairwise distinct.
    #[test]
    fn every_as_str_label_vocabulary_is_frozen_and_distinct() {
        assert_labels_are_frozen_and_distinct(
            &[
                RequestOutcome::Succeeded,
                RequestOutcome::TimedOut,
                RequestOutcome::RemoteFailed,
                RequestOutcome::TransportFailed,
                RequestOutcome::Refused,
                RequestOutcome::PublicationUnknown,
                RequestOutcome::InvalidReply,
                RequestOutcome::Cancelled,
            ],
            RequestOutcome::as_str,
            "the eight client outcomes",
        );

        assert_labels_are_frozen_and_distinct(
            &[
                TransportCause::PublicationFailed,
                TransportCause::ReplyChannelLost,
                TransportCause::ReplyInboxReconnecting,
            ],
            TransportCause::as_str,
            "the three transport causes",
        );

        assert_labels_are_frozen_and_distinct(
            &[
                ReplyRejectionKind::Undecodable,
                ReplyRejectionKind::Orphaned,
                ReplyRejectionKind::Unauthenticated,
                ReplyRejectionKind::Invalid,
                ReplyRejectionKind::Duplicate,
                ReplyRejectionKind::Late,
            ],
            ReplyRejectionKind::as_str,
            "the six reply-rejection kinds",
        );

        assert_labels_are_frozen_and_distinct(
            &[
                ResponderOutcome::Replied,
                ResponderOutcome::RepliedWithError,
                ResponderOutcome::Dropped,
                ResponderOutcome::SuppressedAfterDeadline,
                ResponderOutcome::Failed,
                ResponderOutcome::Cancelled,
            ],
            ResponderOutcome::as_str,
            "the six responder outcomes",
        );
    }
}
