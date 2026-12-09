use std::collections::HashMap;
use std::marker::PhantomData;
use std::ops::ControlFlow;
use std::sync::Arc;
use std::time::SystemTime;

use hexeract_core::{HandlerContext, RequestId};
use tracing::Instrument;

use crate::deadline::{DeadlineReading, LocalDeadline};
use crate::remote_error::{RemoteErrorPayload, RemoteErrorType};
use crate::request_context::RequestContext;
use crate::responder_counters::{ResponderCounters, ResponderCountersSnapshot};
use crate::rpc_protocol::{
    PROTOCOL_VERSION, PROTOCOL_VERSION_HEADER, REPLY_ERROR_MESSAGE_TYPE, REPLY_STATUS_ERROR,
    REPLY_STATUS_HEADER, REPLY_STATUS_OK, REQUEST_ID_HEADER, read_deadline, read_protocol_version,
};
use crate::{
    BoxFuture, BusEnvelope, BusError, ErasedHandler, ReplyDestination, ReplyPublisher, Request,
    RequestHandler,
};

/// Adapts a [`RequestHandler<R>`] into an [`ErasedHandler`] that decodes the
/// request, runs the handler, and publishes the reply (or an encoded error)
/// to the request `reply_to`, preserving the inbound correlation id and the
/// inbound request identity (the `x-hexeract-request-id` header the caller's
/// [`RequestRegistry`](crate::RequestRegistry) routes the reply on).
///
/// Replies are published through the injected [`ReplyPublisher`], which
/// targets the AMQP default exchange, never through an application
/// transport: a caller-supplied `reply_to` must never be routed by the
/// responder's own application bindings.
pub struct RepliedHandler<R, H, P> {
    handler: Arc<H>,
    replies: Arc<P>,
    counters: ResponderCounters,
    _phantom: PhantomData<fn() -> R>,
}

impl<R, H, P> RepliedHandler<R, H, P>
where
    R: Request,
    H: RequestHandler<R>,
    P: ReplyPublisher,
{
    /// Wrap a handler and the reply publisher used to publish replies.
    pub fn new(handler: H, replies: Arc<P>) -> Self {
        Self::with_counters(handler, replies, ResponderCounters::default())
    }

    /// Wrap a handler with a shared responder rejection counter handle.
    ///
    /// Retain a clone of `counters` to inspect requests rejected before the
    /// domain handler runs.
    pub fn with_counters(handler: H, replies: Arc<P>, counters: ResponderCounters) -> Self {
        Self {
            handler: Arc::new(handler),
            replies,
            counters,
            _phantom: PhantomData,
        }
    }

    /// Return a point-in-time snapshot of responder-side rejection totals.
    #[must_use]
    pub fn counters(&self) -> ResponderCountersSnapshot {
        self.counters.snapshot()
    }

    /// Parse and validate `envelope.reply_to` against
    /// [`ReplyPublisher::accept_destination`], logging and returning `None`
    /// for either an absent or a rejected destination. Called first, before
    /// any other guard: see [`RepliedHandler::handle`] for why.
    fn validated_reply_to(&self, envelope: &BusEnvelope) -> Option<ReplyDestination> {
        let Some(raw_reply_to) = envelope.reply_to.as_deref() else {
            self.counters.count_invalid_reply_to();
            tracing::warn!(
                message_type = R::MESSAGE_TYPE,
                correlation_id = %envelope.correlation_id,
                "request without reply_to, dropping without running the handler"
            );
            return None;
        };
        match self.replies.accept_destination(raw_reply_to) {
            Ok(reply_to) => Some(reply_to),
            Err(rejection) => {
                self.counters.count_invalid_reply_to();
                tracing::warn!(
                    message_type = R::MESSAGE_TYPE,
                    correlation_id = %envelope.correlation_id,
                    ?rejection,
                    "request carries an unusable reply_to, dropping without running the handler"
                );
                None
            }
        }
    }

    /// Read and judge the inbound deadline header, once `reply_to` and
    /// `request_id` are already known good.
    ///
    /// Returns [`ControlFlow::Continue`] with the anchored deadline to let
    /// dispatch proceed, and [`ControlFlow::Break`] once this guard has
    /// already stopped the request: silently for an elapsed deadline, or
    /// after publishing a categorized error reply for a missing,
    /// unreadable or out-of-range one. See
    /// [`RepliedHandler::handle`] for why this guard runs where it does.
    async fn judge_deadline(
        &self,
        envelope: &BusEnvelope,
        reply_to: &ReplyDestination,
        correlation_id: uuid::Uuid,
        request_id: RequestId,
    ) -> Result<ControlFlow<(), LocalDeadline>, BusError> {
        match read_deadline(envelope, SystemTime::now()) {
            DeadlineReading::Live(deadline) => Ok(ControlFlow::Continue(deadline)),
            DeadlineReading::Expired => {
                self.counters.count_expired_deadline();
                tracing::warn!(
                    message_type = R::MESSAGE_TYPE,
                    %request_id,
                    "request deadline already elapsed, dropping without running the handler"
                );
                Ok(ControlFlow::Break(()))
            }
            DeadlineReading::Invalid(violation) => {
                self.counters.count_invalid_deadline();
                tracing::warn!(
                    message_type = R::MESSAGE_TYPE,
                    %request_id,
                    ?violation,
                    "request carries an unusable deadline, rejecting"
                );
                let reply = error_reply(RemoteErrorType::Malformed, correlation_id, request_id)?;
                self.deliver_reply(reply_to, &reply).await?;
                Ok(ControlFlow::Break(()))
            }
        }
    }

    /// Encode a nominal reply as its OK envelope, or fall back to an opaque
    /// internal error if serialization fails.
    fn encode_ok_reply(
        correlation_id: uuid::Uuid,
        request_id: RequestId,
        reply: &R::Reply,
    ) -> Result<BusEnvelope, BusError> {
        match BusEnvelope::new(correlation_id, reply) {
            Ok(mut env) => {
                env.insert_protocol_header(REPLY_STATUS_HEADER, REPLY_STATUS_OK.to_owned());
                env.insert_protocol_header(REQUEST_ID_HEADER, request_id.to_string());
                env.insert_protocol_header(PROTOCOL_VERSION_HEADER, PROTOCOL_VERSION.to_string());
                Ok(env)
            }
            Err(error) => {
                tracing::error!(
                    %request_id,
                    message_type = R::MESSAGE_TYPE,
                    %error,
                    "reply serialization failed, replying with an opaque category"
                );
                error_reply(RemoteErrorType::Internal, correlation_id, request_id)
            }
        }
    }

    /// Encode a handler failure as its sanitized error envelope.
    fn encode_handler_error_reply(
        correlation_id: uuid::Uuid,
        request_id: RequestId,
        error: H::Error,
    ) -> Result<BusEnvelope, BusError> {
        let error: BusError = error.into();
        let error_type = RemoteErrorType::from_bus_error(&error);
        // Only the category is logged, never the error's text: a handler's
        // error renders whatever it was built from (a connection string, a
        // query, a downstream response body), and the framework cannot tell a
        // harmless message from a secret one. A handler that wants its cause
        // in the logs records it itself, at a call site that knows what it
        // holds.
        tracing::error!(
            %request_id,
            message_type = R::MESSAGE_TYPE,
            ?error_type,
            "request handler failed, replying with an opaque category"
        );
        error_reply(error_type, correlation_id, request_id)
    }

    /// Publish `envelope` to `reply_to`, reporting a reply the broker returned
    /// as unroutable as [`BusError::ReplyUndeliverable`].
    ///
    /// Only [`BusError::Unroutable`] is translated: it is the one failure
    /// mode that means the reply destination itself is gone, and a
    /// server-named reply inbox never comes back once gone, so redelivering
    /// the request cannot help. Every other error (a transport hiccup, a
    /// dropped connection) can still succeed once the publish is retried, so
    /// it is propagated unchanged and keeps its normal retry treatment.
    async fn deliver_reply(
        &self,
        reply_to: &ReplyDestination,
        envelope: &BusEnvelope,
    ) -> Result<(), BusError> {
        self.replies
            .publish_reply(reply_to, envelope)
            .await
            .map_err(|error| match error {
                BusError::Unroutable {
                    routing_key,
                    reply_text,
                    reply_code,
                } => BusError::ReplyUndeliverable {
                    destination: routing_key,
                    reply_text,
                    reply_code,
                },
                other => other,
            })
    }
}

/// Outcome of reading the inbound `x-hexeract-request-id` header.
///
/// Kept as two distinct rejection cases, rather than collapsed into a
/// single `None`, because they call for different diagnoses: a missing
/// header points at a non-conforming client library or version, an
/// unreadable one points at an encoding bug in a peer that otherwise
/// believes it speaks the protocol.
enum RequestIdHeader {
    /// The header parsed into a request identity.
    Present(RequestId),
    /// The envelope carries no `x-hexeract-request-id` header at all.
    Missing,
    /// The header is present but does not parse as a UUID.
    Unreadable,
}

/// Parse the inbound `x-hexeract-request-id` header into a [`RequestIdHeader`].
fn parse_request_id(envelope: &BusEnvelope) -> RequestIdHeader {
    match envelope.header(REQUEST_ID_HEADER) {
        None => RequestIdHeader::Missing,
        Some(raw) => raw
            .parse::<uuid::Uuid>()
            .map_or(RequestIdHeader::Unreadable, |uuid| {
                RequestIdHeader::Present(RequestId::from(uuid))
            }),
    }
}

impl<R, H, P> ErasedHandler for RepliedHandler<R, H, P>
where
    R: Request,
    H: RequestHandler<R>,
    P: ReplyPublisher,
{
    fn message_type(&self) -> &'static str {
        R::MESSAGE_TYPE
    }

    /// Decode the inbound request, run the handler, and publish the reply,
    /// observed end to end by an `rpc.respond` span. The guard order below
    /// is preserved unchanged; this wrapper's only job is opening that span
    /// and mapping the dispatch's outcome, success or failure alike, onto
    /// it.
    fn handle<'a>(
        &'a self,
        envelope: &'a BusEnvelope,
        ctx: &'a HandlerContext,
    ) -> BoxFuture<'a, Result<(), BusError>> {
        let correlation_id = envelope.correlation_id;
        let span = tracing::info_span!(
            "rpc.respond",
            request_type = R::MESSAGE_TYPE,
            request_id = tracing::field::Empty,
            correlation_id = %correlation_id,
            outcome = tracing::field::Empty,
            elapsed_ms = tracing::field::Empty,
        );
        let observation_span = span.clone();
        Box::pin(
            async move {
                let observation = ResponseObservation::start(observation_span);
                match self.dispatch(envelope, ctx, correlation_id).await {
                    Ok(outcome) => {
                        observation.finish(outcome);
                        Ok(())
                    }
                    Err(error) => {
                        observation.finish(ResponderOutcome::Failed);
                        Err(error)
                    }
                }
            }
            .instrument(span),
        )
    }
}

impl<R, H, P> RepliedHandler<R, H, P>
where
    R: Request,
    H: RequestHandler<R>,
    P: ReplyPublisher,
{
    /// The body of one dispatch, run under this call's `rpc.respond` span
    /// through [`Instrument`]: never holds `Span::enter()` across an
    /// `.await`. Returns the [`ResponderOutcome`] reached on every
    /// successful path; [`RepliedHandler::handle`] maps any propagated
    /// [`BusError`] to [`ResponderOutcome::Failed`], since every such error
    /// here originates at a reply publication that failed.
    ///
    /// Five guards run in a fixed order before the handler is ever invoked,
    /// each one stopping the request before the handler runs, rather than
    /// running the handler on incomplete input. Guards 1, 2, and the elapsed
    /// case of guard 4 drop the request silently; guards 3, 5, and the
    /// unusable case of guard 4 answer it with a categorized error reply:
    ///
    /// 1. `reply_to` is parsed and validated against
    ///    [`ReplyPublisher::accept_destination`] FIRST, before any other
    ///    guard. This order was inverted from an earlier revision that ran
    ///    the protocol-version check before the `reply_to` guard: a guard
    ///    placed after an early return can never protect that path, so once
    ///    a later branch publishes an error reply, that publish must not be
    ///    reachable with an unvalidated destination. Otherwise the version
    ///    check is a publication relay: a third party could have a trusted
    ///    responder emit a message to an arbitrary destination without a
    ///    decodable payload and without ever reaching the handler.
    /// 2. The `x-hexeract-request-id` header is parsed into a [`RequestId`]
    ///    second, right after `reply_to`. A request carrying no readable
    ///    identity is dropped here rather than answered: the caller matches
    ///    its replies by this same identifier
    ///    (`RequestClient`'s pending-reply registry), so a reply built
    ///    without one could never be matched to any in-flight call and
    ///    would only be counted orphaned. Placing this guard here, ahead of
    ///    the version and decode checks, also means every later branch that
    ///    builds a reply can carry `request_id` as a plain [`RequestId`]
    ///    rather than an `Option<RequestId>`: there is no "unknown
    ///    identity" case left for it to represent past this point. This is
    ///    also the point the `rpc.respond` span's own `request_id` field is
    ///    recorded, once it is known good.
    /// 3. The protocol version is checked third, once both `reply_to` and
    ///    `request_id` are known good: its own rejection branch is the
    ///    first one in this method that publishes, and it now has both a
    ///    validated destination and a definite identity to publish with.
    /// 4. The deadline is judged fourth, after the version and before the
    ///    payload. After the version, because interpreting a protocol
    ///    header presupposes knowing which protocol is being spoken. Before
    ///    the decode, because deserializing a payload whose work is already
    ///    known to be pointless spends the exact resource the deadline
    ///    exists to protect. An elapsed deadline is dropped silently, like
    ///    guards 1 and 2, since its caller has already failed locally; an
    ///    missing, unreadable or out-of-range one is answered with
    ///    [`RemoteErrorType::Malformed`], like guard 5, not with the
    ///    `Unsupported` category guard 3 uses: it is a defect in this one
    ///    request's deadline, caller-fixable by sending one, correcting a
    ///    clock or shortening a timeout, not in the peer's protocol version, which
    ///    only an upgrade can fix. Sharing a category with guard 3 would
    ///    make that distinction unrecoverable from the wire, since
    ///    [`RemoteErrorPayload`] carries no free-form text.
    /// 5. The payload is decoded fifth, and its own rejection reuses the
    ///    same guarantees.
    ///
    /// A nominal reply the framework fails to serialize is treated the same
    /// as an undecodable request: an opaque internal error is published
    /// instead of leaving the caller to exhaust its timeout in silence.
    ///
    /// The deadline is judged once more, immediately before publication: a
    /// reply whose deadline passed while the handler ran is suppressed
    /// rather than published, since by then it could reach nothing but an
    /// orphaned inbox.
    async fn dispatch(
        &self,
        envelope: &BusEnvelope,
        ctx: &HandlerContext,
        correlation_id: uuid::Uuid,
    ) -> Result<ResponderOutcome, BusError> {
        let Some(reply_to) = self.validated_reply_to(envelope) else {
            return Ok(ResponderOutcome::Dropped);
        };

        let request_id = match parse_request_id(envelope) {
            RequestIdHeader::Present(request_id) => request_id,
            RequestIdHeader::Missing => {
                self.counters.count_invalid_request_id();
                tracing::warn!(
                    message_type = R::MESSAGE_TYPE,
                    %correlation_id,
                    "request without a request id header, dropping without running the handler"
                );
                return Ok(ResponderOutcome::Dropped);
            }
            RequestIdHeader::Unreadable => {
                self.counters.count_invalid_request_id();
                tracing::warn!(
                    message_type = R::MESSAGE_TYPE,
                    %correlation_id,
                    "request with an unparsable request id header, dropping without running the handler"
                );
                return Ok(ResponderOutcome::Dropped);
            }
        };
        tracing::Span::current().record("request_id", request_id.to_string().as_str());

        let protocol_version = match read_protocol_version(envelope) {
            Some(version) if version == PROTOCOL_VERSION => version,
            _ => {
                self.counters.count_unsupported_protocol_version();
                tracing::warn!(
                    message_type = R::MESSAGE_TYPE,
                    "request announces an unsupported protocol version, rejecting"
                );
                let reply = error_reply(RemoteErrorType::Unsupported, correlation_id, request_id)?;
                self.deliver_reply(&reply_to, &reply).await?;
                return Ok(ResponderOutcome::Dropped);
            }
        };

        let deadline = match self
            .judge_deadline(envelope, &reply_to, correlation_id, request_id)
            .await?
        {
            ControlFlow::Break(()) => return Ok(ResponderOutcome::Dropped),
            ControlFlow::Continue(deadline) => deadline,
        };

        let request: R = match envelope.decode() {
            Ok(request) => request,
            Err(error) => {
                tracing::warn!(
                    message_type = R::MESSAGE_TYPE,
                    %error,
                    "undecodable request, replying with an opaque category"
                );
                let reply = error_reply(RemoteErrorType::Malformed, correlation_id, request_id)?;
                self.deliver_reply(&reply_to, &reply).await?;
                return Ok(ResponderOutcome::Dropped);
            }
        };

        let request_context =
            RequestContext::new(request_id, protocol_version, ctx).with_deadline(deadline);
        let (reply_envelope, handled_outcome) =
            match self.handler.handle(request, &request_context).await {
                Ok(reply) => (
                    Self::encode_ok_reply(correlation_id, request_id, &reply)?,
                    ResponderOutcome::Replied,
                ),
                Err(error) => (
                    Self::encode_handler_error_reply(correlation_id, request_id, error)?,
                    ResponderOutcome::RepliedWithError,
                ),
            };
        if deadline.is_expired() {
            self.counters.count_reply_dropped_after_deadline();
            tracing::warn!(
                message_type = R::MESSAGE_TYPE,
                %request_id,
                "deadline passed while handling, suppressing a reply nobody awaits"
            );
            return Ok(ResponderOutcome::SuppressedAfterDeadline);
        }
        self.deliver_reply(&reply_to, &reply_envelope).await?;
        Ok(handled_outcome)
    }
}

/// Build the sanitized error reply for `category`.
///
/// The failure detail is deliberately absent from the wire: it has already
/// been recorded on the responder side, indexed by the request identity.
///
/// `request_id` is guaranteed present by the caller: [`RepliedHandler::handle`]
/// rejects a request with no readable identity before any code path that
/// could reach this function runs, so there is no "no known identity" case
/// left to represent here. That same value feeds both the header and the
/// payload below, so the two can never disagree about which request an
/// error reply is for.
fn error_reply(
    category: RemoteErrorType,
    correlation_id: uuid::Uuid,
    request_id: RequestId,
) -> Result<BusEnvelope, BusError> {
    let payload = RemoteErrorPayload {
        error_type: category,
        request_id: *request_id.as_uuid(),
    };
    let mut envelope = BusEnvelope::restore(
        uuid::Uuid::now_v7(),
        REPLY_ERROR_MESSAGE_TYPE.to_owned(),
        serde_json::to_vec(&payload)?,
        correlation_id,
        None,
        HashMap::default(),
        std::time::SystemTime::now(),
    );
    envelope.insert_protocol_header(REPLY_STATUS_HEADER, REPLY_STATUS_ERROR.to_owned());
    envelope.insert_protocol_header(PROTOCOL_VERSION_HEADER, PROTOCOL_VERSION.to_string());
    envelope.insert_protocol_header(REQUEST_ID_HEADER, request_id.to_string());
    Ok(envelope)
}

/// Closed-set outcome of one responder dispatch, as observed by
/// [`RepliedHandler::handle`].
///
/// Unlike [`crate::request_outcome::RequestOutcome`] on the caller side,
/// this outcome has no terminal event of its own: the
/// existing `warn!`/`error!` calls on the responder's own rejection guards
/// stay the sole record of a non-nominal dispatch, so a span carrying this
/// outcome, `rpc.respond`, is this responder's only new observability
/// surface.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ResponderOutcome {
    /// The handler produced a reply, and it was published.
    Replied,
    /// The handler failed, and its sanitized error reply was published.
    RepliedWithError,
    /// The request was dropped before the handler ran: no readable
    /// `reply_to` or request identity, or an elapsed deadline, or a
    /// pre-dispatch guard answered it with its own categorized error reply.
    Dropped,
    /// Publishing the reply itself failed.
    Failed,
    /// A reply was computed but suppressed because its deadline passed
    /// while the handler ran.
    SuppressedAfterDeadline,
    /// The dispatch future was dropped before an outcome was established.
    Cancelled,
}

impl ResponderOutcome {
    /// Render this outcome as its stable metric-label spelling.
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Replied => "replied",
            Self::RepliedWithError => "replied_with_error",
            Self::Dropped => "dropped",
            Self::Failed => "failed",
            Self::SuppressedAfterDeadline => "suppressed_after_deadline",
            Self::Cancelled => "cancelled",
        }
    }
}

/// One responder dispatch's observation: the `rpc.respond` span it carries
/// and the terminal state a [`Drop`] must not double-count.
///
/// Mirrors [`crate::call_observation::CallObservation`] on the caller side,
/// but carries no counters of its own: [`crate::ResponderCounters`] already
/// covers the pre-dispatch rejections this span does not, per its own doc.
/// A responder's totals would duplicate what a caller already counts, one
/// call at a time, so this side carries a span and nothing more.
struct ResponseObservation {
    span: tracing::Span,
    started_at: tokio::time::Instant,
    is_finished: bool,
}

#[allow(
    clippy::cast_possible_truncation,
    reason = "a responder dispatch running for u64::MAX milliseconds is not a realistic duration"
)]
fn elapsed_ms(started_at: tokio::time::Instant) -> u64 {
    started_at.elapsed().as_millis() as u64
}

impl ResponseObservation {
    /// Open an observation for a dispatch about to run.
    fn start(span: tracing::Span) -> Self {
        Self {
            span,
            started_at: tokio::time::Instant::now(),
            is_finished: false,
        }
    }

    /// Consume this observation with its dispatch's final outcome.
    ///
    /// Records the span's `outcome` and `elapsed_ms` fields. Unlike
    /// [`crate::call_observation::CallObservation`] on the caller side, this
    /// outcome has no terminal event of its own, so there is nothing more
    /// to emit.
    fn finish(mut self, outcome: ResponderOutcome) {
        self.is_finished = true;
        self.span.record("outcome", outcome.as_str());
        self.span.record("elapsed_ms", elapsed_ms(self.started_at));
    }
}

impl Drop for ResponseObservation {
    /// Record this dispatch as cancelled if the future was dropped before
    /// [`Self::finish`] ran; a dispatch that did finish already recorded its
    /// own outcome there.
    fn drop(&mut self) {
        if !self.is_finished {
            self.span
                .record("outcome", ResponderOutcome::Cancelled.as_str());
            self.span.record("elapsed_ms", elapsed_ms(self.started_at));
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex as StdMutex;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::time::{Duration, SystemTime};

    use hexeract_core::{CorrelationId, MessageId, RequestId};
    use serde::{Deserialize, Serialize};
    use uuid::Uuid;

    use super::*;
    use crate::Message;
    use crate::RequestContext;
    use crate::deadline::Deadline;
    use crate::rpc_protocol::DEADLINE_HEADER;
    use crate::span_capture::SpanCapture;
    use crate::{ReplyDestination, ReplyDestinationError, ReplyPublisher};

    #[derive(Debug, Serialize, Deserialize)]
    struct Ping {
        seq: u64,
    }
    impl Message for Ping {
        const MESSAGE_TYPE: &'static str = "tests.ping";
    }
    #[derive(Debug, Serialize, Deserialize, PartialEq)]
    struct Pong {
        seq: u64,
    }
    impl Message for Pong {
        const MESSAGE_TYPE: &'static str = "tests.pong";
    }
    impl Request for Ping {
        type Reply = Pong;
    }

    struct Echo;
    impl RequestHandler<Ping> for Echo {
        type Error = BusError;
        async fn handle(&self, request: Ping, _ctx: &RequestContext<'_>) -> Result<Pong, BusError> {
            Ok(Pong { seq: request.seq })
        }
    }
    struct Boom;
    impl RequestHandler<Ping> for Boom {
        type Error = BusError;
        async fn handle(
            &self,
            _request: Ping,
            _ctx: &RequestContext<'_>,
        ) -> Result<Pong, BusError> {
            Err(BusError::Internal("kaboom".to_owned()))
        }
    }

    /// Shared destination policy for every test double in this module:
    /// accept a server-named reply inbox, refuse anything else.
    fn accept_reply_namespace_destination(
        raw: &str,
    ) -> Result<ReplyDestination, ReplyDestinationError> {
        let destination = ReplyDestination::parse(raw)?;
        if destination.as_str().starts_with("amq.gen-") {
            Ok(destination)
        } else {
            Err(ReplyDestinationError::OutsideReplyNamespace)
        }
    }

    #[derive(Default)]
    struct RecordingReplyPublisher {
        published: StdMutex<Vec<(String, BusEnvelope)>>,
    }

    impl ReplyPublisher for RecordingReplyPublisher {
        fn publish_reply<'a>(
            &'a self,
            destination: &'a ReplyDestination,
            envelope: &'a BusEnvelope,
        ) -> BoxFuture<'a, Result<(), BusError>> {
            self.published
                .lock()
                .unwrap()
                .push((destination.as_str().to_owned(), envelope.clone()));
            Box::pin(async { Ok(()) })
        }

        fn accept_destination(&self, raw: &str) -> Result<ReplyDestination, ReplyDestinationError> {
            accept_reply_namespace_destination(raw)
        }
    }

    /// Accepts the same destinations as `RecordingReplyPublisher`, then
    /// refuses every publication with the error it was built with.
    ///
    /// `attempts` exists to distinguish a publication that was tried and
    /// failed from one that was never tried at all: without it, a code path
    /// that returned before ever calling `publish_reply` would look
    /// identical, from the test's viewpoint, to one whose publication failed
    /// and correctly propagated that failure.
    struct FailingReplyPublisher {
        error: fn() -> BusError,
        attempts: AtomicUsize,
    }

    impl FailingReplyPublisher {
        fn new(error: fn() -> BusError) -> Self {
            Self {
                error,
                attempts: AtomicUsize::new(0),
            }
        }
    }

    impl ReplyPublisher for FailingReplyPublisher {
        fn publish_reply<'a>(
            &'a self,
            _destination: &'a ReplyDestination,
            _envelope: &'a BusEnvelope,
        ) -> BoxFuture<'a, Result<(), BusError>> {
            self.attempts.fetch_add(1, Ordering::SeqCst);
            let error = (self.error)();
            Box::pin(async move { Err(error) })
        }

        fn accept_destination(&self, raw: &str) -> Result<ReplyDestination, ReplyDestinationError> {
            accept_reply_namespace_destination(raw)
        }
    }

    /// The reply-publication failure every `FailingReplyPublisher` test in
    /// this module injects: a mandatory publish the broker returned as
    /// unroutable, the real failure mode a vanished reply inbox produces.
    fn unroutable_reply_publication_error() -> BusError {
        BusError::Unroutable {
            routing_key: "amq.gen-inbox".to_owned(),
            reply_text: "NO_ROUTE".to_owned(),
            reply_code: 312,
        }
    }

    impl RecordingReplyPublisher {
        fn last_published(&self) -> Option<BusEnvelope> {
            self.published
                .lock()
                .unwrap()
                .last()
                .map(|(_, envelope)| envelope.clone())
        }
    }

    fn request_envelope(reply_to: Option<&str>) -> BusEnvelope {
        let mut env = BusEnvelope::new(Uuid::now_v7(), &Ping { seq: 8 }).unwrap();
        env.reply_to = reply_to.map(str::to_owned);
        env.insert_protocol_header(REQUEST_ID_HEADER, RequestId::new().to_string());
        env.insert_protocol_header(PROTOCOL_VERSION_HEADER, PROTOCOL_VERSION.to_string());
        env.insert_protocol_header(
            DEADLINE_HEADER,
            Deadline::after(Duration::from_secs(60)).to_string(),
        );
        env
    }
    fn ctx() -> HandlerContext {
        HandlerContext::new(MessageId::new(), CorrelationId::new())
    }

    #[tokio::test]
    async fn ok_reply_is_published_with_status_ok() {
        let publisher = Arc::new(RecordingReplyPublisher::default());
        let erased = RepliedHandler::new(Echo, Arc::clone(&publisher));
        let request = request_envelope(Some("amq.gen-inbox"));
        erased.handle(&request, &ctx()).await.unwrap();

        let recorded = publisher.published.lock().unwrap();
        assert_eq!(recorded.len(), 1);
        let (rk, env) = &recorded[0];
        assert_eq!(rk, "amq.gen-inbox");
        assert_eq!(env.correlation_id, request.correlation_id);
        assert_eq!(env.header("x-hexeract-reply-status"), Some("ok"));
        assert_eq!(
            env.header(REQUEST_ID_HEADER),
            request.header(REQUEST_ID_HEADER),
            "reply must carry the exact inbound request id"
        );
        assert_eq!(
            env.header(PROTOCOL_VERSION_HEADER),
            Some(PROTOCOL_VERSION.to_string()).as_deref()
        );
        let pong: Pong = env.decode().unwrap();
        assert_eq!(pong, Pong { seq: 8 });
    }

    #[tokio::test]
    async fn handler_error_is_published_with_status_error() {
        let publisher = Arc::new(RecordingReplyPublisher::default());
        let erased = RepliedHandler::new(Boom, Arc::clone(&publisher));
        let request = request_envelope(Some("amq.gen-inbox"));
        erased.handle(&request, &ctx()).await.unwrap();

        let recorded = publisher.published.lock().unwrap();
        let (_, env) = &recorded[0];
        assert_eq!(env.header("x-hexeract-reply-status"), Some("error"));
        assert_eq!(env.message_type, REPLY_ERROR_MESSAGE_TYPE);
        assert_eq!(
            env.header(REQUEST_ID_HEADER),
            request.header(REQUEST_ID_HEADER),
            "an error reply must still carry the exact inbound request id"
        );
        assert_eq!(
            env.header(PROTOCOL_VERSION_HEADER),
            Some(PROTOCOL_VERSION.to_string()).as_deref()
        );
        let payload: RemoteErrorPayload = serde_json::from_slice(&env.payload).unwrap();
        assert_eq!(payload.error_type, RemoteErrorType::Internal);
        assert!(
            !String::from_utf8_lossy(&env.payload).contains("kaboom"),
            "the handler's failure message must never reach the wire"
        );
    }

    /// The producer invariant: the identity of a failed call is written
    /// twice, in the header and in the payload, and both writes must carry
    /// the inbound request identity. Each location is asserted against the
    /// known value, not against the other, so a mutation that nils either
    /// one is caught on its own.
    #[tokio::test]
    async fn a_failing_handler_publishes_the_inbound_identity_in_header_and_payload() {
        let publisher = Arc::new(RecordingReplyPublisher::default());
        let erased = RepliedHandler::new(Boom, Arc::clone(&publisher));
        let request_id = RequestId::new();
        let request = request_envelope_with_id(Some("amq.gen-inbox"), request_id);

        erased.handle(&request, &ctx()).await.unwrap();

        let reply = publisher.last_published().expect("an error reply");
        let header_identity = reply
            .header(REQUEST_ID_HEADER)
            .expect("the error reply must carry the identity header");
        assert_eq!(header_identity, request_id.to_string());
        assert_ne!(header_identity, Uuid::nil().to_string());

        let payload: RemoteErrorPayload = serde_json::from_slice(&reply.payload).unwrap();
        assert_eq!(payload.request_id, *request_id.as_uuid());
        assert_ne!(payload.request_id, Uuid::nil());
    }

    /// Both identity locations of an error reply are read back as the same
    /// value, so no producer path can publish a reply the acceptance gate
    /// would refuse as an identity mismatch.
    #[tokio::test]
    async fn the_header_and_payload_identities_of_an_error_reply_agree() {
        let publisher = Arc::new(RecordingReplyPublisher::default());
        let erased = RepliedHandler::new(Boom, Arc::clone(&publisher));
        let request = request_envelope_with_id(Some("amq.gen-inbox"), RequestId::new());

        erased.handle(&request, &ctx()).await.unwrap();

        let reply = publisher.last_published().expect("an error reply");
        let header_identity: Uuid = reply
            .header(REQUEST_ID_HEADER)
            .expect("the error reply must carry the identity header")
            .parse()
            .expect("the header identity must be a uuid");
        let payload: RemoteErrorPayload = serde_json::from_slice(&reply.payload).unwrap();
        assert_eq!(payload.request_id, header_identity);
    }

    /// Security assertion, not a serialization test: no fragment of an
    /// internal failure message may cross the boundary, on any channel of
    /// the envelope, headers and `message_type` included, not only the
    /// payload. This test must fail loudly if a `to_string()` is ever
    /// reintroduced on the error path, wherever it lands on the wire.
    #[tokio::test]
    async fn an_internal_failure_message_never_reaches_the_wire() {
        const SECRET: &str = "connection to 10.0.0.7:5432 refused for user vault_admin";

        struct FailingHandler;
        impl RequestHandler<Ping> for FailingHandler {
            type Error = BusError;
            async fn handle(
                &self,
                _request: Ping,
                _ctx: &RequestContext<'_>,
            ) -> Result<Pong, BusError> {
                Err(BusError::Internal(SECRET.to_owned()))
            }
        }

        let publisher = Arc::new(RecordingReplyPublisher::default());
        let handler = RepliedHandler::new(FailingHandler, Arc::clone(&publisher));
        let mut request = BusEnvelope::with_reply_to(
            Uuid::now_v7(),
            "amq.gen-inbox".to_owned(),
            &Ping { seq: 1 },
        )
        .expect("ping must serialize");
        request.insert_protocol_header(REQUEST_ID_HEADER, RequestId::new().to_string());
        request.insert_protocol_header(PROTOCOL_VERSION_HEADER, PROTOCOL_VERSION.to_string());
        request.insert_protocol_header(
            DEADLINE_HEADER,
            Deadline::after(Duration::from_secs(60)).to_string(),
        );

        let ctx = HandlerContext::new(MessageId::new(), CorrelationId::new());
        handler
            .handle(&request, &ctx)
            .await
            .expect("reply must publish");

        let recorded = publisher.last_published().expect("a reply was published");
        // Scan every channel the envelope exposes on the wire, not only the
        // payload: a header or a dynamically built message_type travel the
        // same fabric and could leak just as easily.
        let mut wire = String::new();
        wire.push_str(&recorded.message_type);
        for (key, value) in &recorded.headers {
            wire.push_str(key);
            wire.push_str(value);
        }
        wire.push_str(&String::from_utf8_lossy(&recorded.payload));
        for fragment in ["10.0.0.7", "5432", "vault_admin", "refused"] {
            assert!(
                !wire.contains(fragment),
                "internal detail {fragment} leaked on the wire: {wire}"
            );
        }
        let payload: RemoteErrorPayload =
            serde_json::from_slice(&recorded.payload).expect("payload must decode");
        assert_eq!(payload.error_type, RemoteErrorType::Internal);
    }

    /// The text of a handler's error reaches no span and no event either.
    ///
    /// The responder used to log it at `error` level with `%error`, so a
    /// `BusError::Internal` built from a connection string printed that
    /// string. Only the category is logged now.
    #[tokio::test]
    async fn an_internal_failure_message_never_reaches_a_span_or_an_event() {
        const SECRET: &str = "connection to 10.0.0.7:5432 refused for user vault_admin";

        struct FailingHandler;
        impl RequestHandler<Ping> for FailingHandler {
            type Error = BusError;
            async fn handle(
                &self,
                _request: Ping,
                _ctx: &RequestContext<'_>,
            ) -> Result<Pong, BusError> {
                Err(BusError::Internal(SECRET.to_owned()))
            }
        }

        let (capture, _guard) = SpanCapture::install();
        let publisher = Arc::new(RecordingReplyPublisher::default());
        let handler = RepliedHandler::new(FailingHandler, Arc::clone(&publisher));
        let request = request_envelope_with_id(Some("amq.gen-inbox"), RequestId::new());

        handler
            .handle(&request, &ctx())
            .await
            .expect("the error reply must publish");

        let failure_events: Vec<_> = capture
            .events()
            .into_iter()
            .filter(|event| event.level == tracing::Level::ERROR)
            .collect();
        assert_eq!(
            failure_events.len(),
            1,
            "the handler failure must still be logged once, got {failure_events:?}"
        );
        assert_eq!(
            failure_events[0]
                .fields
                .get("error_type")
                .map(String::as_str),
            Some("Internal"),
            "the log must name the category the caller receives"
        );
        for value in capture.every_field_value() {
            for fragment in ["10.0.0.7", "5432", "vault_admin", "refused"] {
                assert!(
                    !value.contains(fragment),
                    "internal detail {fragment} leaked into an observability field: {value}"
                );
            }
        }
    }

    struct RecordingHandler {
        ran: Arc<std::sync::atomic::AtomicBool>,
    }

    impl RequestHandler<Ping> for RecordingHandler {
        type Error = BusError;
        async fn handle(
            &self,
            _request: Ping,
            _ctx: &RequestContext<'_>,
        ) -> Result<Pong, BusError> {
            self.ran.store(true, std::sync::atomic::Ordering::SeqCst);
            Ok(Pong { seq: 1 })
        }
    }

    #[tokio::test]
    async fn an_unsupported_version_is_rejected_without_running_the_handler() {
        let publisher = Arc::new(RecordingReplyPublisher::default());
        let ran = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let handler = RepliedHandler::new(
            RecordingHandler {
                ran: Arc::clone(&ran),
            },
            Arc::clone(&publisher),
        );
        let mut request = BusEnvelope::with_reply_to(
            Uuid::now_v7(),
            "amq.gen-inbox".to_owned(),
            &Ping { seq: 1 },
        )
        .expect("ping must serialize");
        request.insert_protocol_header(REQUEST_ID_HEADER, RequestId::new().to_string());
        request.insert_protocol_header(PROTOCOL_VERSION_HEADER, "99".to_owned());

        let ctx = HandlerContext::new(MessageId::new(), CorrelationId::new());
        handler
            .handle(&request, &ctx)
            .await
            .expect("reply must publish");

        assert!(
            !ran.load(std::sync::atomic::Ordering::SeqCst),
            "handler ran"
        );
        let recorded = publisher.last_published().expect("a reply was published");
        let payload: RemoteErrorPayload =
            serde_json::from_slice(&recorded.payload).expect("payload must decode");
        assert_eq!(payload.error_type, RemoteErrorType::Unsupported);
    }

    /// A request with no `reply_to` is dropped at the very first guard,
    /// before the version check ever runs: there is no validated
    /// destination to report the rejection to, and D5 already forbids
    /// running the handler without one.
    #[tokio::test]
    async fn an_unsupported_version_without_reply_to_is_dropped_without_running_the_handler() {
        let publisher = Arc::new(RecordingReplyPublisher::default());
        let ran = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let handler = RepliedHandler::new(
            RecordingHandler {
                ran: Arc::clone(&ran),
            },
            Arc::clone(&publisher),
        );
        let mut request =
            BusEnvelope::new(Uuid::now_v7(), &Ping { seq: 1 }).expect("ping must serialize");
        request.insert_protocol_header(PROTOCOL_VERSION_HEADER, "99".to_owned());
        // Deliberately no reply_to.

        let ctx = HandlerContext::new(MessageId::new(), CorrelationId::new());
        handler
            .handle(&request, &ctx)
            .await
            .expect("dropping must not surface as a framework error");

        assert!(
            !ran.load(std::sync::atomic::Ordering::SeqCst),
            "handler ran despite the missing reply_to"
        );
        assert!(
            publisher.published.lock().unwrap().is_empty(),
            "nothing can be published without a reply_to"
        );
    }

    #[tokio::test]
    async fn an_undecodable_request_replies_malformed_without_running_the_handler() {
        let publisher = Arc::new(RecordingReplyPublisher::default());
        let ran = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let handler = RepliedHandler::new(
            RecordingHandler {
                ran: Arc::clone(&ran),
            },
            Arc::clone(&publisher),
        );
        let mut request = BusEnvelope::with_reply_to(
            Uuid::now_v7(),
            "amq.gen-inbox".to_owned(),
            &Ping { seq: 1 },
        )
        .expect("ping must serialize");
        request.payload = b"{ not json".to_vec();
        request.insert_protocol_header(REQUEST_ID_HEADER, RequestId::new().to_string());
        request.insert_protocol_header(PROTOCOL_VERSION_HEADER, PROTOCOL_VERSION.to_string());
        request.insert_protocol_header(
            DEADLINE_HEADER,
            Deadline::after(Duration::from_secs(60)).to_string(),
        );

        let ctx = HandlerContext::new(MessageId::new(), CorrelationId::new());
        handler
            .handle(&request, &ctx)
            .await
            .expect("reply must publish");

        assert!(
            !ran.load(std::sync::atomic::Ordering::SeqCst),
            "handler ran"
        );
        let recorded = publisher.last_published().expect("a reply was published");
        let payload: RemoteErrorPayload =
            serde_json::from_slice(&recorded.payload).expect("payload must decode");
        assert_eq!(payload.error_type, RemoteErrorType::Malformed);
    }

    /// A reply type whose `Serialize` implementation always fails, so tests
    /// can force `BusEnvelope::new` to reject a nominal reply.
    struct UnserializableReply;
    impl Message for UnserializableReply {
        const MESSAGE_TYPE: &'static str = "tests.unserializable_reply";
    }
    impl Serialize for UnserializableReply {
        fn serialize<S>(&self, _serializer: S) -> Result<S::Ok, S::Error>
        where
            S: serde::Serializer,
        {
            Err(serde::ser::Error::custom(
                "reply intentionally refuses to serialize",
            ))
        }
    }
    impl<'de> Deserialize<'de> for UnserializableReply {
        fn deserialize<D>(_deserializer: D) -> Result<Self, D::Error>
        where
            D: serde::Deserializer<'de>,
        {
            Ok(UnserializableReply)
        }
    }

    #[derive(Debug, Serialize, Deserialize)]
    struct WeirdPing {
        seq: u64,
    }
    impl Message for WeirdPing {
        const MESSAGE_TYPE: &'static str = "tests.weird_ping";
    }
    impl Request for WeirdPing {
        type Reply = UnserializableReply;
    }

    struct BrokenReplyHandler;
    impl RequestHandler<WeirdPing> for BrokenReplyHandler {
        type Error = BusError;
        async fn handle(
            &self,
            _request: WeirdPing,
            _ctx: &RequestContext<'_>,
        ) -> Result<UnserializableReply, BusError> {
            Ok(UnserializableReply)
        }
    }

    /// The same asymmetry already fixed for an undecodable request must not
    /// reappear on the reply side: a nominal reply the framework fails to
    /// serialize must still publish an opaque error rather than leave the
    /// caller to exhaust its timeout in silence.
    #[tokio::test]
    async fn an_unserializable_nominal_reply_publishes_an_internal_error_instead_of_silence() {
        let publisher = Arc::new(RecordingReplyPublisher::default());
        let handler = RepliedHandler::new(BrokenReplyHandler, Arc::clone(&publisher));
        let mut request = BusEnvelope::with_reply_to(
            Uuid::now_v7(),
            "amq.gen-inbox".to_owned(),
            &WeirdPing { seq: 1 },
        )
        .expect("weird ping must serialize");
        request.insert_protocol_header(REQUEST_ID_HEADER, RequestId::new().to_string());
        request.insert_protocol_header(PROTOCOL_VERSION_HEADER, PROTOCOL_VERSION.to_string());
        request.insert_protocol_header(
            DEADLINE_HEADER,
            Deadline::after(Duration::from_secs(60)).to_string(),
        );

        let ctx = HandlerContext::new(MessageId::new(), CorrelationId::new());
        handler
            .handle(&request, &ctx)
            .await
            .expect("the serialization failure must not surface as a framework error");

        let recorded = publisher
            .last_published()
            .expect("a reply must still be published despite the serialization failure");
        assert_eq!(recorded.header(REPLY_STATUS_HEADER), Some("error"));
        assert_eq!(recorded.message_type, REPLY_ERROR_MESSAGE_TYPE);
        let payload: RemoteErrorPayload =
            serde_json::from_slice(&recorded.payload).expect("payload must decode");
        assert_eq!(payload.error_type, RemoteErrorType::Internal);
    }

    /// Resolution 3: `request_id` is obligatory. An inbound
    /// `x-hexeract-request-id` header that does not parse as a UUID carries
    /// no readable identity, so the request is dropped before the handler
    /// runs, exactly like the neighboring `reply_to` guards (resolution 4).
    /// This reuses the `"not-a-uuid"` value the previous revision of this
    /// test already documented, updated from its old outcome (a published
    /// reply with a nil payload id) to the new one (a silent drop): a
    /// response keyed on an identity the client never sent could not be
    /// matched to any pending call and would only be counted orphaned.
    #[tokio::test]
    async fn an_unreadable_request_id_header_is_dropped_without_running_the_handler() {
        let publisher = Arc::new(RecordingReplyPublisher::default());
        let ran = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let handler = RepliedHandler::new(
            RecordingHandler {
                ran: Arc::clone(&ran),
            },
            Arc::clone(&publisher),
        );
        let mut request = BusEnvelope::with_reply_to(
            Uuid::now_v7(),
            "amq.gen-inbox".to_owned(),
            &Ping { seq: 1 },
        )
        .expect("ping must serialize");
        request.insert_protocol_header(REQUEST_ID_HEADER, "not-a-uuid".to_owned());
        request.insert_protocol_header(PROTOCOL_VERSION_HEADER, PROTOCOL_VERSION.to_string());

        let ctx = HandlerContext::new(MessageId::new(), CorrelationId::new());
        handler
            .handle(&request, &ctx)
            .await
            .expect("dropping must not surface as a framework error");

        assert!(
            !ran.load(std::sync::atomic::Ordering::SeqCst),
            "the handler must not run without a readable request id"
        );
        assert!(
            publisher.published.lock().unwrap().is_empty(),
            "nothing may be published for a request with no readable identity"
        );
    }

    /// Symmetric to the unreadable-header case above: an absent
    /// `x-hexeract-request-id` header carries no identity at all, and is
    /// dropped the same way, before the handler ever runs.
    #[tokio::test]
    async fn a_request_without_a_request_id_header_is_dropped_without_running_the_handler() {
        let publisher = Arc::new(RecordingReplyPublisher::default());
        let ran = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let handler = RepliedHandler::new(
            RecordingHandler {
                ran: Arc::clone(&ran),
            },
            Arc::clone(&publisher),
        );
        let mut request = BusEnvelope::with_reply_to(
            Uuid::now_v7(),
            "amq.gen-inbox".to_owned(),
            &Ping { seq: 1 },
        )
        .expect("ping must serialize");
        // Deliberately no REQUEST_ID_HEADER.
        request.insert_protocol_header(PROTOCOL_VERSION_HEADER, PROTOCOL_VERSION.to_string());

        let ctx = HandlerContext::new(MessageId::new(), CorrelationId::new());
        handler
            .handle(&request, &ctx)
            .await
            .expect("dropping must not surface as a framework error");

        assert!(
            !ran.load(std::sync::atomic::Ordering::SeqCst),
            "the handler must not run without a request id header"
        );
        assert!(
            publisher.published.lock().unwrap().is_empty(),
            "nothing may be published for a request with no request id header"
        );
    }

    /// Combination that the identity guard's placement before the version
    /// check is meant to close off: a request with neither a readable
    /// identity nor a supported version must still be dropped silently by
    /// the identity guard, never answered by the version guard's
    /// `RemoteErrorType::Unsupported` reply. Pins the guard order so that a
    /// future refactor making `error_reply` tolerant of a missing identity
    /// would surface here rather than only in production.
    #[tokio::test]
    async fn a_request_with_no_identity_and_an_unsupported_version_is_dropped_by_identity_first() {
        let publisher = Arc::new(RecordingReplyPublisher::default());
        let ran = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let handler = RepliedHandler::new(
            RecordingHandler {
                ran: Arc::clone(&ran),
            },
            Arc::clone(&publisher),
        );
        let mut request = BusEnvelope::with_reply_to(
            Uuid::now_v7(),
            "amq.gen-inbox".to_owned(),
            &Ping { seq: 1 },
        )
        .expect("ping must serialize");
        request.insert_protocol_header(PROTOCOL_VERSION_HEADER, "99".to_owned());
        // Deliberately no REQUEST_ID_HEADER, combined with an unsupported version.

        let ctx = HandlerContext::new(MessageId::new(), CorrelationId::new());
        handler
            .handle(&request, &ctx)
            .await
            .expect("dropping must not surface as a framework error");

        assert!(
            !ran.load(std::sync::atomic::Ordering::SeqCst),
            "the handler must not run when neither identity nor version is usable"
        );
        assert!(
            publisher.published.lock().unwrap().is_empty(),
            "the identity guard must drop the request before the version guard could reply"
        );
    }

    /// Handler that records the [`RequestContext`] it was invoked with, so
    /// tests can inspect exactly what the framework threads through to a
    /// responder.
    struct CapturingHandler {
        captured: Arc<StdMutex<Option<(RequestId, u32, CorrelationId)>>>,
    }
    impl RequestHandler<Ping> for CapturingHandler {
        type Error = BusError;
        async fn handle(&self, request: Ping, ctx: &RequestContext<'_>) -> Result<Pong, BusError> {
            *self.captured.lock().unwrap() = Some((
                ctx.request_id,
                ctx.protocol_version,
                ctx.handler.correlation_id,
            ));
            Ok(Pong { seq: request.seq })
        }
    }

    /// Build a request envelope carrying exactly `request_id` as its
    /// `x-hexeract-request-id` header, overriding the one [`request_envelope`]
    /// mints on its own, so a test can assert on the precise value a handler
    /// observes.
    fn request_envelope_with_id(reply_to: Option<&str>, request_id: RequestId) -> BusEnvelope {
        let mut env = request_envelope(reply_to);
        env.insert_protocol_header(REQUEST_ID_HEADER, request_id.to_string());
        env
    }

    #[tokio::test]
    async fn the_handler_receives_the_exact_inbound_request_id() {
        let publisher = Arc::new(RecordingReplyPublisher::default());
        let captured = Arc::new(StdMutex::new(None));
        let handler = RepliedHandler::new(
            CapturingHandler {
                captured: Arc::clone(&captured),
            },
            Arc::clone(&publisher),
        );
        let request_id = RequestId::new();
        let request = request_envelope_with_id(Some("amq.gen-inbox"), request_id);

        handler
            .handle(&request, &ctx())
            .await
            .expect("reply must publish");

        let (seen_request_id, _, _) = captured.lock().unwrap().expect("handler must have run");
        assert_eq!(seen_request_id, request_id);
    }

    #[tokio::test]
    async fn the_handler_receives_the_negotiated_protocol_version() {
        let publisher = Arc::new(RecordingReplyPublisher::default());
        let captured = Arc::new(StdMutex::new(None));
        let handler = RepliedHandler::new(
            CapturingHandler {
                captured: Arc::clone(&captured),
            },
            Arc::clone(&publisher),
        );
        let request = request_envelope_with_id(Some("amq.gen-inbox"), RequestId::new());

        handler
            .handle(&request, &ctx())
            .await
            .expect("reply must publish");

        let (_, seen_version, _) = captured.lock().unwrap().expect("handler must have run");
        assert_eq!(seen_version, PROTOCOL_VERSION);
    }

    #[tokio::test]
    async fn the_correlation_id_stays_reachable_through_ctx_handler_and_matches_the_causal_chain() {
        let publisher = Arc::new(RecordingReplyPublisher::default());
        let captured = Arc::new(StdMutex::new(None));
        let handler = RepliedHandler::new(
            CapturingHandler {
                captured: Arc::clone(&captured),
            },
            Arc::clone(&publisher),
        );
        let request = request_envelope_with_id(Some("amq.gen-inbox"), RequestId::new());
        let handler_ctx = HandlerContext::new(MessageId::new(), CorrelationId::new());

        handler
            .handle(&request, &handler_ctx)
            .await
            .expect("reply must publish");

        let (_, _, seen_correlation_id) = captured.lock().unwrap().expect("handler must have run");
        assert_eq!(seen_correlation_id, handler_ctx.correlation_id);
    }

    /// The most important of the four positive tests: it stops a future
    /// refactor from collapsing the per-call request identity into the
    /// causal correlation identity, which would break every caller relying
    /// on `RequestId` to key exactly one in-flight call.
    #[tokio::test]
    async fn request_id_and_correlation_id_are_distinct_values_for_the_same_call() {
        let publisher = Arc::new(RecordingReplyPublisher::default());
        let captured = Arc::new(StdMutex::new(None));
        let handler = RepliedHandler::new(
            CapturingHandler {
                captured: Arc::clone(&captured),
            },
            Arc::clone(&publisher),
        );
        let request_id = RequestId::new();
        let request = request_envelope_with_id(Some("amq.gen-inbox"), request_id);
        let handler_ctx = HandlerContext::new(MessageId::new(), CorrelationId::new());

        handler
            .handle(&request, &handler_ctx)
            .await
            .expect("reply must publish");

        let (seen_request_id, _, seen_correlation_id) =
            captured.lock().unwrap().expect("handler must have run");
        assert_eq!(seen_request_id, request_id);
        assert_eq!(seen_correlation_id, handler_ctx.correlation_id);
        assert_ne!(
            seen_request_id.as_uuid(),
            seen_correlation_id.as_uuid(),
            "request_id and correlation_id must never collapse into the same identity"
        );
    }

    #[tokio::test]
    async fn a_request_without_reply_to_does_not_run_the_handler() {
        let publisher = Arc::new(RecordingReplyPublisher::default());
        let ran = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let handler = RepliedHandler::new(
            RecordingHandler {
                ran: Arc::clone(&ran),
            },
            Arc::clone(&publisher),
        );
        handler
            .handle(&request_envelope(None), &ctx())
            .await
            .expect("dropping must not surface as a framework error");
        assert!(
            !ran.load(std::sync::atomic::Ordering::SeqCst),
            "the handler must not run"
        );
        assert!(publisher.published.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_request_with_an_application_queue_as_reply_to_is_refused() {
        let publisher = Arc::new(RecordingReplyPublisher::default());
        let ran = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let handler = RepliedHandler::new(
            RecordingHandler {
                ran: Arc::clone(&ran),
            },
            Arc::clone(&publisher),
        );
        // An application queue name is not a server-named reply inbox.
        handler
            .handle(&request_envelope(Some("orders.inbox")), &ctx())
            .await
            .expect("refusing must not surface as a framework error");
        assert!(
            !ran.load(std::sync::atomic::Ordering::SeqCst),
            "the handler must not run"
        );
        assert!(
            publisher.published.lock().unwrap().is_empty(),
            "nothing may be published towards an unvalidated destination"
        );
    }

    #[tokio::test]
    async fn an_unsupported_version_never_publishes_to_an_unvalidated_destination() {
        let publisher = Arc::new(RecordingReplyPublisher::default());
        let ran = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let handler = RepliedHandler::new(
            RecordingHandler {
                ran: Arc::clone(&ran),
            },
            Arc::clone(&publisher),
        );
        let mut request = request_envelope(Some("orders.inbox"));
        request.insert_protocol_header(PROTOCOL_VERSION_HEADER, "99".to_owned());
        handler
            .handle(&request, &ctx())
            .await
            .expect("must not surface as a framework error");
        assert!(
            !ran.load(std::sync::atomic::Ordering::SeqCst),
            "the handler must not run"
        );
        assert!(
            publisher.published.lock().unwrap().is_empty(),
            "the version path must not be usable as a publication relay: reply_to was invalid"
        );
    }

    #[tokio::test]
    async fn responder_counters_categorize_every_pre_dispatch_rejection() {
        let publisher = Arc::new(RecordingReplyPublisher::default());
        let counters = ResponderCounters::default();
        let handler = RepliedHandler::with_counters(Echo, Arc::clone(&publisher), counters.clone());

        let missing_reply_to = request_envelope(None);
        handler.handle(&missing_reply_to, &ctx()).await.unwrap();

        let rejected_reply_to = request_envelope(Some("orders.inbox"));
        handler.handle(&rejected_reply_to, &ctx()).await.unwrap();

        let mut missing_request_id = request_envelope(Some("amq.gen-inbox"));
        missing_request_id.remove_protocol_header(REQUEST_ID_HEADER);
        handler.handle(&missing_request_id, &ctx()).await.unwrap();

        let mut unreadable_request_id = request_envelope(Some("amq.gen-inbox"));
        unreadable_request_id.insert_protocol_header(REQUEST_ID_HEADER, "not-a-uuid".to_owned());
        handler
            .handle(&unreadable_request_id, &ctx())
            .await
            .unwrap();

        let mut unsupported_version = request_envelope(Some("amq.gen-inbox"));
        unsupported_version.insert_protocol_header(PROTOCOL_VERSION_HEADER, "99".to_owned());
        handler.handle(&unsupported_version, &ctx()).await.unwrap();

        let expected = ResponderCountersSnapshot {
            invalid_reply_to: 2,
            invalid_request_id: 2,
            unsupported_protocol_version: 1,
            expired_deadline: 0,
            invalid_deadline: 0,
            reply_dropped_after_deadline: 0,
        };
        assert_eq!(handler.counters(), expected);
        assert_eq!(counters.snapshot(), expected);
    }

    /// The complement of
    /// `responder_counters_categorize_every_pre_dispatch_rejection`: a
    /// monotonic counter is worthless as a rate signal if it also moves on
    /// requests the responder accepted, so the accepting paths are asserted
    /// to leave it alone. The undecodable request is the one rejection that
    /// is deliberately out of scope (see [`ResponderCounters`]): it is
    /// answered with `Malformed` and must not be folded into any of the
    /// three envelope-contract totals.
    #[tokio::test]
    async fn accepted_and_undecodable_requests_leave_the_counters_untouched() {
        let publisher = Arc::new(RecordingReplyPublisher::default());
        let counters = ResponderCounters::default();
        let handler = RepliedHandler::with_counters(Echo, Arc::clone(&publisher), counters.clone());

        let accepted = request_envelope(Some("amq.gen-inbox"));
        handler.handle(&accepted, &ctx()).await.unwrap();

        let mut undecodable = request_envelope(Some("amq.gen-inbox"));
        undecodable.payload = b"{ not json".to_vec();
        handler.handle(&undecodable, &ctx()).await.unwrap();

        assert_eq!(
            publisher.published.lock().unwrap().len(),
            2,
            "both requests must have been answered, so neither was dropped by a guard"
        );
        assert_eq!(
            counters.snapshot(),
            ResponderCountersSnapshot {
                invalid_reply_to: 0,
                invalid_request_id: 0,
                unsupported_protocol_version: 0,
                expired_deadline: 0,
                invalid_deadline: 0,
                reply_dropped_after_deadline: 0,
            },
            "a rejection counter must not move on a request the responder accepted"
        );
    }

    /// Builds a deadline that expired sixty seconds ago, for tests exercising
    /// the pre-dispatch expiry guard.
    fn a_deadline_that_passed() -> Deadline {
        Deadline::from_wall_clock(SystemTime::now() - Duration::from_secs(60), Duration::ZERO)
    }

    /// A handler whose work takes `work` to complete, so a test running under
    /// `start_paused` can let a deadline elapse mid-handler without waiting
    /// in real time.
    struct SlowHandler {
        work: Duration,
    }

    impl RequestHandler<Ping> for SlowHandler {
        type Error = BusError;

        async fn handle(&self, request: Ping, _ctx: &RequestContext<'_>) -> Result<Pong, BusError> {
            tokio::time::sleep(self.work).await;
            Ok(Pong { seq: request.seq })
        }
    }

    /// A handler that records the time left on [`RequestContext::remaining`]
    /// at the moment it runs, so a test can inspect exactly what a handler
    /// observed.
    struct DeadlineCapturingHandler {
        remaining: Arc<StdMutex<Option<Duration>>>,
    }

    impl RequestHandler<Ping> for DeadlineCapturingHandler {
        type Error = BusError;

        async fn handle(&self, request: Ping, ctx: &RequestContext<'_>) -> Result<Pong, BusError> {
            *self.remaining.lock().unwrap() = ctx.remaining();
            Ok(Pong { seq: request.seq })
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_request_expired_before_dispatch_never_reaches_the_handler() {
        let ran = Arc::new(AtomicBool::new(false));
        let publisher = Arc::new(RecordingReplyPublisher::default());
        let counters = ResponderCounters::default();
        let erased = RepliedHandler::with_counters(
            RecordingHandler {
                ran: Arc::clone(&ran),
            },
            Arc::clone(&publisher),
            counters.clone(),
        );
        let mut request = request_envelope(Some("amq.gen-inbox"));
        request.insert_protocol_header(DEADLINE_HEADER, a_deadline_that_passed().to_string());

        erased.handle(&request, &ctx()).await.unwrap();

        assert!(!ran.load(Ordering::Relaxed), "the handler must not run");
        assert!(
            publisher.published.lock().unwrap().is_empty(),
            "an expired request is dropped, never answered"
        );
        assert_eq!(counters.snapshot().expired_deadline, 1);
    }

    #[tokio::test(start_paused = true)]
    async fn an_unreadable_deadline_is_answered_with_a_protocol_error() {
        let ran = Arc::new(AtomicBool::new(false));
        let publisher = Arc::new(RecordingReplyPublisher::default());
        let counters = ResponderCounters::default();
        let erased = RepliedHandler::with_counters(
            RecordingHandler {
                ran: Arc::clone(&ran),
            },
            Arc::clone(&publisher),
            counters.clone(),
        );
        let mut request = request_envelope(Some("amq.gen-inbox"));
        request.insert_protocol_header(DEADLINE_HEADER, "soon".to_owned());

        erased.handle(&request, &ctx()).await.unwrap();

        assert!(!ran.load(Ordering::Relaxed), "the handler must not run");
        let recorded = publisher.last_published().expect("an error reply");
        assert_eq!(recorded.message_type, REPLY_ERROR_MESSAGE_TYPE);
        let payload: RemoteErrorPayload =
            serde_json::from_slice(&recorded.payload).expect("payload must decode");
        assert_eq!(
            payload.error_type,
            RemoteErrorType::Malformed,
            "an invalid deadline is caller-fixable, unlike an unsupported version, and must not \
             share its category"
        );
        assert_eq!(counters.snapshot().invalid_deadline, 1);
    }

    /// A deadline further ahead than the accepted horizon is unusable for the
    /// same reason an unreadable one is: it is answered with a protocol
    /// error, never dropped silently. Without this test, a bug that routed
    /// `DeadlineViolation::BeyondHorizon` into the silent-drop path (the one
    /// `DeadlineReading::Expired` uses) would pass unnoticed, since only the
    /// unreadable-string case of `Invalid` was otherwise exercised here.
    #[tokio::test(start_paused = true)]
    async fn a_deadline_beyond_the_horizon_is_answered_with_a_protocol_error() {
        let ran = Arc::new(AtomicBool::new(false));
        let publisher = Arc::new(RecordingReplyPublisher::default());
        let counters = ResponderCounters::default();
        let erased = RepliedHandler::with_counters(
            RecordingHandler {
                ran: Arc::clone(&ran),
            },
            Arc::clone(&publisher),
            counters.clone(),
        );
        let mut request = request_envelope(Some("amq.gen-inbox"));
        request.insert_protocol_header(
            DEADLINE_HEADER,
            Deadline::from_wall_clock(SystemTime::now(), Duration::from_secs(3_601)).to_string(),
        );

        erased.handle(&request, &ctx()).await.unwrap();

        assert!(!ran.load(Ordering::Relaxed), "the handler must not run");
        let recorded = publisher.last_published().expect("an error reply");
        let payload: RemoteErrorPayload =
            serde_json::from_slice(&recorded.payload).expect("payload must decode");
        assert_eq!(payload.error_type, RemoteErrorType::Malformed);
        assert_eq!(counters.snapshot().invalid_deadline, 1);
    }

    #[tokio::test(start_paused = true)]
    async fn a_request_without_a_deadline_is_answered_malformed_and_never_runs_the_handler() {
        let ran = Arc::new(AtomicBool::new(false));
        let publisher = Arc::new(RecordingReplyPublisher::default());
        let counters = ResponderCounters::default();
        let erased = RepliedHandler::with_counters(
            RecordingHandler {
                ran: Arc::clone(&ran),
            },
            Arc::clone(&publisher),
            counters.clone(),
        );
        let mut request = request_envelope(Some("amq.gen-inbox"));
        request.remove_protocol_header(DEADLINE_HEADER);

        erased.handle(&request, &ctx()).await.unwrap();

        assert!(!ran.load(Ordering::Relaxed), "the handler must not run");
        let recorded = publisher.last_published().expect("an error reply");
        assert_eq!(recorded.message_type, REPLY_ERROR_MESSAGE_TYPE);
        let payload: RemoteErrorPayload =
            serde_json::from_slice(&recorded.payload).expect("payload must decode");
        assert_eq!(payload.error_type, RemoteErrorType::Malformed);
        assert_eq!(counters.snapshot().invalid_deadline, 1);
    }

    #[tokio::test(start_paused = true)]
    async fn a_request_without_a_deadline_is_refused_rather_than_served() {
        let publisher = Arc::new(RecordingReplyPublisher::default());
        let counters = ResponderCounters::default();
        let erased = RepliedHandler::with_counters(Echo, Arc::clone(&publisher), counters.clone());
        let mut request = request_envelope(Some("amq.gen-inbox"));
        request.remove_protocol_header(DEADLINE_HEADER);

        erased.handle(&request, &ctx()).await.unwrap();

        let recorded = publisher.last_published().expect("a reply");
        assert_eq!(
            recorded.header(REPLY_STATUS_HEADER),
            Some(REPLY_STATUS_ERROR)
        );
        assert_eq!(counters.snapshot().expired_deadline, 0);
        assert_eq!(counters.snapshot().invalid_deadline, 1);
    }

    /// Pins the live path, which no other deadline test in this module
    /// covers: two assert nothing is published, one is refused before
    /// dispatch, and the remaining-time test only inspects
    /// `RequestContext::remaining`, never publication. Changing the
    /// pre-publication recheck from "the deadline has expired" to merely
    /// "a deadline was set" (`deadline.is_some()`) would leave every one of
    /// those tests green while silently dropping the reply to every request
    /// that carries a live deadline, which is now every request the caller
    /// sends.
    #[tokio::test(start_paused = true)]
    async fn a_live_deadline_publishes_its_reply_normally() {
        let ran = Arc::new(AtomicBool::new(false));
        let publisher = Arc::new(RecordingReplyPublisher::default());
        let erased = RepliedHandler::new(
            RecordingHandler {
                ran: Arc::clone(&ran),
            },
            Arc::clone(&publisher),
        );
        let mut request = request_envelope(Some("amq.gen-inbox"));
        request.insert_protocol_header(
            DEADLINE_HEADER,
            Deadline::from_wall_clock(SystemTime::now(), Duration::from_secs(30)).to_string(),
        );

        erased.handle(&request, &ctx()).await.unwrap();

        assert!(
            ran.load(Ordering::Relaxed),
            "the handler must run for a comfortably live deadline"
        );
        let recorded = publisher
            .last_published()
            .expect("a reply must be published for a live deadline");
        assert_eq!(recorded.header(REPLY_STATUS_HEADER), Some(REPLY_STATUS_OK));
    }

    #[tokio::test(start_paused = true)]
    async fn the_handler_sees_the_time_left_before_the_caller_deadline() {
        let remaining = Arc::new(StdMutex::new(None));
        let publisher = Arc::new(RecordingReplyPublisher::default());
        let erased = RepliedHandler::new(
            DeadlineCapturingHandler {
                remaining: Arc::clone(&remaining),
            },
            Arc::clone(&publisher),
        );
        let mut request = request_envelope(Some("amq.gen-inbox"));
        request.insert_protocol_header(
            DEADLINE_HEADER,
            Deadline::from_wall_clock(SystemTime::now(), Duration::from_secs(30)).to_string(),
        );

        erased.handle(&request, &ctx()).await.unwrap();

        let seen = remaining
            .lock()
            .unwrap()
            .expect("the handler must see a deadline");
        assert!(
            seen > Duration::from_secs(25),
            "roughly thirty seconds must still be left, saw {seen:?}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_reply_is_not_published_when_the_deadline_passed_while_handling() {
        let publisher = Arc::new(RecordingReplyPublisher::default());
        let counters = ResponderCounters::default();
        let erased = RepliedHandler::with_counters(
            SlowHandler {
                work: Duration::from_secs(30),
            },
            Arc::clone(&publisher),
            counters.clone(),
        );
        let mut request = request_envelope(Some("amq.gen-inbox"));
        request.insert_protocol_header(
            DEADLINE_HEADER,
            Deadline::from_wall_clock(SystemTime::now(), Duration::from_secs(5)).to_string(),
        );

        erased.handle(&request, &ctx()).await.unwrap();

        assert!(
            publisher.published.lock().unwrap().is_empty(),
            "a reply nobody awaits must not be published"
        );
        assert_eq!(counters.snapshot().reply_dropped_after_deadline, 1);
    }

    /// Pins the deadline guard above the payload decode. Every other
    /// deadline test in this module carries a decodable payload, so none of
    /// them would notice the guard sliding below `envelope.decode()`. Were
    /// that to happen, this request's undecodable payload would be reached
    /// first and answered with `RemoteErrorType::Malformed`, instead of the
    /// deadline guard dropping it silently before decoding ever runs.
    #[tokio::test(start_paused = true)]
    async fn a_request_with_an_expired_deadline_and_an_undecodable_payload_is_dropped_by_the_deadline_first()
     {
        let ran = Arc::new(AtomicBool::new(false));
        let publisher = Arc::new(RecordingReplyPublisher::default());
        let counters = ResponderCounters::default();
        let erased = RepliedHandler::with_counters(
            RecordingHandler {
                ran: Arc::clone(&ran),
            },
            Arc::clone(&publisher),
            counters.clone(),
        );
        let mut request = request_envelope(Some("amq.gen-inbox"));
        request.insert_protocol_header(DEADLINE_HEADER, a_deadline_that_passed().to_string());
        request.payload = b"{ not json".to_vec();

        erased.handle(&request, &ctx()).await.unwrap();

        assert!(!ran.load(Ordering::Relaxed), "the handler must not run");
        assert!(
            publisher.published.lock().unwrap().is_empty(),
            "the deadline guard must drop the request before the payload is ever decoded"
        );
        assert_eq!(counters.snapshot().expired_deadline, 1);
    }

    /// Pins the deadline guard below the version check. Were it ever moved
    /// ahead of guard 3, this expired deadline would be dropped silently by
    /// the deadline guard before the version guard ever saw the request,
    /// instead of the version guard answering first with its own
    /// `RemoteErrorType::Unsupported` reply.
    #[tokio::test(start_paused = true)]
    async fn a_request_with_an_expired_deadline_and_an_unsupported_version_is_rejected_by_the_version_first()
     {
        let ran = Arc::new(AtomicBool::new(false));
        let publisher = Arc::new(RecordingReplyPublisher::default());
        let counters = ResponderCounters::default();
        let erased = RepliedHandler::with_counters(
            RecordingHandler {
                ran: Arc::clone(&ran),
            },
            Arc::clone(&publisher),
            counters.clone(),
        );
        let mut request = request_envelope(Some("amq.gen-inbox"));
        request.insert_protocol_header(PROTOCOL_VERSION_HEADER, "99".to_owned());
        request.insert_protocol_header(DEADLINE_HEADER, a_deadline_that_passed().to_string());

        erased.handle(&request, &ctx()).await.unwrap();

        assert!(!ran.load(Ordering::Relaxed), "the handler must not run");
        let recorded = publisher
            .last_published()
            .expect("the version guard must still answer ahead of the deadline guard");
        let payload: RemoteErrorPayload =
            serde_json::from_slice(&recorded.payload).expect("payload must decode");
        assert_eq!(payload.error_type, RemoteErrorType::Unsupported);
        assert_eq!(
            counters.snapshot().expired_deadline,
            0,
            "the deadline guard must never run once the version guard already rejected"
        );
    }

    /// The nominal reply is the last of the four publication sites: when it
    /// fails, `handle` must propagate the failure rather than swallow it:
    /// an `Ok` here would let the worker acknowledge a request whose reply
    /// was never delivered.
    #[tokio::test]
    async fn a_failed_nominal_reply_publication_fails_the_request() {
        let publisher = Arc::new(FailingReplyPublisher::new(
            unroutable_reply_publication_error,
        ));
        let handler = RepliedHandler::new(Echo, Arc::clone(&publisher));
        let request = request_envelope(Some("amq.gen-inbox"));

        let result = handler.handle(&request, &ctx()).await;

        assert!(
            matches!(result, Err(BusError::ReplyUndeliverable { .. })),
            "a failed nominal reply publication must fail the request, got {result:?}"
        );
        assert_eq!(publisher.attempts.load(Ordering::SeqCst), 1);
    }

    /// `handle` does not return before the reply publication returns.
    ///
    /// Under `AckMode::Manual` the worker acks the request only once `handle`
    /// returns `Ok`, and the RabbitMQ reply publisher returns only once the
    /// broker has confirmed the reply. This test pins the half this crate
    /// owns: while the publication is still pending, as it is while waiting
    /// for a confirm, `handle` stays pending too, so nothing upstream can
    /// settle the request ahead of the confirm.
    #[tokio::test]
    async fn handle_stays_pending_until_the_reply_publication_returns() {
        struct ConfirmGatedReplyPublisher {
            started: tokio::sync::Notify,
            confirm: tokio::sync::Notify,
        }

        impl ReplyPublisher for ConfirmGatedReplyPublisher {
            fn publish_reply<'a>(
                &'a self,
                _destination: &'a ReplyDestination,
                _envelope: &'a BusEnvelope,
            ) -> BoxFuture<'a, Result<(), BusError>> {
                Box::pin(async move {
                    self.started.notify_one();
                    self.confirm.notified().await;
                    Ok(())
                })
            }

            fn accept_destination(
                &self,
                raw: &str,
            ) -> Result<ReplyDestination, ReplyDestinationError> {
                accept_reply_namespace_destination(raw)
            }
        }

        let publisher = Arc::new(ConfirmGatedReplyPublisher {
            started: tokio::sync::Notify::new(),
            confirm: tokio::sync::Notify::new(),
        });
        let handler = RepliedHandler::new(Echo, Arc::clone(&publisher));
        let request = request_envelope(Some("amq.gen-inbox"));
        let handler_ctx = ctx();

        let mut handling = Box::pin(handler.handle(&request, &handler_ctx));
        tokio::select! {
            () = publisher.started.notified() => {}
            result = &mut handling => panic!("handle returned before publishing its reply: {result:?}"),
        }
        tokio::task::yield_now().await;
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        assert!(
            std::future::Future::poll(handling.as_mut(), &mut cx).is_pending(),
            "handle must not return while the reply publication awaits its confirm"
        );

        publisher.confirm.notify_one();
        handling
            .await
            .expect("handle must return Ok once the reply publication is confirmed");
    }

    /// The handler-error reply shares the same publication site as the
    /// nominal reply, and must fail the request the same way.
    #[tokio::test]
    async fn a_failed_handler_error_reply_publication_fails_the_request() {
        let publisher = Arc::new(FailingReplyPublisher::new(
            unroutable_reply_publication_error,
        ));
        let handler = RepliedHandler::new(Boom, Arc::clone(&publisher));
        let request = request_envelope(Some("amq.gen-inbox"));

        let result = handler.handle(&request, &ctx()).await;

        assert!(
            matches!(result, Err(BusError::ReplyUndeliverable { .. })),
            "a failed handler-error reply publication must fail the request, got {result:?}"
        );
        assert_eq!(publisher.attempts.load(Ordering::SeqCst), 1);
    }

    /// The unsupported-version guard publishes its own error reply before
    /// the handler ever runs; a failure on that publication must fail the
    /// request without having run the handler.
    #[tokio::test]
    async fn a_failed_unsupported_version_reply_publication_fails_the_request() {
        let publisher = Arc::new(FailingReplyPublisher::new(
            unroutable_reply_publication_error,
        ));
        let ran = Arc::new(AtomicBool::new(false));
        let handler = RepliedHandler::new(
            RecordingHandler {
                ran: Arc::clone(&ran),
            },
            Arc::clone(&publisher),
        );
        let mut request = request_envelope(Some("amq.gen-inbox"));
        request.insert_protocol_header(PROTOCOL_VERSION_HEADER, "99".to_owned());

        let result = handler.handle(&request, &ctx()).await;

        assert!(
            matches!(result, Err(BusError::ReplyUndeliverable { .. })),
            "a failed unsupported-version reply publication must fail the request, got {result:?}"
        );
        assert_eq!(publisher.attempts.load(Ordering::SeqCst), 1);
        assert!(
            !ran.load(Ordering::SeqCst),
            "the handler must not run when the version reply itself fails to publish"
        );
    }

    /// The malformed-payload guard publishes its own error reply before the
    /// handler ever runs; a failure on that publication must fail the
    /// request without having run the handler.
    #[tokio::test]
    async fn a_failed_malformed_reply_publication_fails_the_request() {
        let publisher = Arc::new(FailingReplyPublisher::new(
            unroutable_reply_publication_error,
        ));
        let ran = Arc::new(AtomicBool::new(false));
        let handler = RepliedHandler::new(
            RecordingHandler {
                ran: Arc::clone(&ran),
            },
            Arc::clone(&publisher),
        );
        let mut request = request_envelope(Some("amq.gen-inbox"));
        request.payload = b"{ not json".to_vec();

        let result = handler.handle(&request, &ctx()).await;

        assert!(
            matches!(result, Err(BusError::ReplyUndeliverable { .. })),
            "a failed malformed-reply publication must fail the request, got {result:?}"
        );
        assert_eq!(publisher.attempts.load(Ordering::SeqCst), 1);
        assert!(
            !ran.load(Ordering::SeqCst),
            "the handler must not run when the malformed-request reply fails to publish"
        );
    }

    /// The invalid-deadline guard publishes its own error reply before the
    /// handler ever runs; a failure on that publication must fail the
    /// request without having run the handler.
    #[tokio::test(start_paused = true)]
    async fn a_failed_invalid_deadline_reply_publication_fails_the_request() {
        let publisher = Arc::new(FailingReplyPublisher::new(
            unroutable_reply_publication_error,
        ));
        let ran = Arc::new(AtomicBool::new(false));
        let handler = RepliedHandler::new(
            RecordingHandler {
                ran: Arc::clone(&ran),
            },
            Arc::clone(&publisher),
        );
        let mut request = request_envelope(Some("amq.gen-inbox"));
        request.insert_protocol_header(DEADLINE_HEADER, "soon".to_owned());

        let result = handler.handle(&request, &ctx()).await;

        assert!(
            matches!(result, Err(BusError::ReplyUndeliverable { .. })),
            "a failed invalid-deadline reply publication must fail the request, got {result:?}"
        );
        assert_eq!(publisher.attempts.load(Ordering::SeqCst), 1);
        assert!(
            !ran.load(Ordering::SeqCst),
            "the handler must not run when the invalid-deadline reply fails to publish"
        );
    }

    /// `deliver_reply` must translate a broker-reported `Unroutable` failure
    /// into `BusError::ReplyUndeliverable`, carrying the destination the
    /// publication targeted and the broker's own reply code, so a worker can
    /// classify it as a permanent delivery failure instead of retrying it.
    #[tokio::test]
    async fn an_unroutable_reply_publication_is_reported_as_undeliverable() {
        let publisher = Arc::new(FailingReplyPublisher::new(
            unroutable_reply_publication_error,
        ));
        let handler = RepliedHandler::new(Echo, Arc::clone(&publisher));
        let request = request_envelope(Some("amq.gen-inbox"));

        let result = handler.handle(&request, &ctx()).await;

        let Err(BusError::ReplyUndeliverable {
            destination,
            reply_code,
            ..
        }) = result
        else {
            panic!("expected ReplyUndeliverable, got {result:?}");
        };
        assert_eq!(destination, "amq.gen-inbox");
        assert_eq!(reply_code, 312);
        assert_eq!(publisher.attempts.load(Ordering::SeqCst), 1);
    }

    /// A transient reply-publication failure is out of scope for this lot: it
    /// keeps the reprise it already had, so `deliver_reply` must leave it
    /// untranslated rather than folding it into `ReplyUndeliverable`.
    #[tokio::test]
    async fn a_transient_reply_publication_failure_keeps_its_error() {
        let publisher = Arc::new(FailingReplyPublisher::new(|| {
            BusError::Transport(Box::new(std::io::Error::other("channel closed")))
        }));
        let handler = RepliedHandler::new(Echo, Arc::clone(&publisher));
        let request = request_envelope(Some("amq.gen-inbox"));

        let result = handler.handle(&request, &ctx()).await;

        assert!(
            matches!(result, Err(BusError::Transport(_))),
            "a transient reply publication failure must keep its own error, got {result:?}"
        );
    }

    /// A nominal reply must open an `rpc.respond` span
    /// carrying `request_type`, `request_id`, `correlation_id` and
    /// `outcome = replied`.
    #[tokio::test]
    async fn a_nominal_reply_opens_an_rpc_respond_span_with_its_identity_and_outcome() {
        let (capture, _guard) = SpanCapture::install();
        let publisher = Arc::new(RecordingReplyPublisher::default());
        let handler = RepliedHandler::new(Echo, Arc::clone(&publisher));
        let request_id = RequestId::new();
        let request = request_envelope_with_id(Some("amq.gen-inbox"), request_id);
        let handler_ctx = ctx();

        handler.handle(&request, &handler_ctx).await.unwrap();

        let spans = capture.spans_named("rpc.respond");
        assert_eq!(
            spans.len(),
            1,
            "handling a nominal request must open exactly one rpc.respond span, got {spans:?}"
        );
        let span = &spans[0];
        assert_eq!(
            span.fields.get("request_type").map(String::as_str),
            Some(Ping::MESSAGE_TYPE)
        );
        assert_eq!(
            span.fields.get("request_id").map(String::as_str),
            Some(request_id.to_string()).as_deref()
        );
        // The span's correlation_id is read from the envelope, not from
        // `handler_ctx`: `handle`'s own logic builds every reply from
        // `envelope.correlation_id`, the value that actually travels back on
        // the wire. The two agree only through the RabbitMQ worker's own
        // wiring, not through any guarantee `handle` itself makes, so a
        // transport that called `handle` directly could hand it a
        // `HandlerContext` carrying an unrelated correlation id.
        assert_eq!(
            span.fields.get("correlation_id").map(String::as_str),
            Some(request.correlation_id.to_string()).as_deref()
        );
        assert_eq!(
            span.fields.get("outcome").map(String::as_str),
            Some("replied")
        );
    }

    /// A request with no readable
    /// `x-hexeract-request-id` must still be observed, with
    /// `outcome = dropped` and no `request_id` field, since guard 2 stops
    /// the request before any identity is known good.
    #[tokio::test]
    async fn a_request_without_a_readable_request_id_is_observed_as_dropped_with_no_request_id_field()
     {
        let (capture, _guard) = SpanCapture::install();
        let publisher = Arc::new(RecordingReplyPublisher::default());
        let handler = RepliedHandler::new(Echo, Arc::clone(&publisher));
        let mut request = request_envelope(Some("amq.gen-inbox"));
        request.remove_protocol_header(REQUEST_ID_HEADER);

        handler.handle(&request, &ctx()).await.unwrap();

        let spans = capture.spans_named("rpc.respond");
        assert_eq!(
            spans.len(),
            1,
            "a request with no readable request id must still open an rpc.respond span, got {spans:?}"
        );
        let span = &spans[0];
        assert_eq!(
            span.fields.get("outcome").map(String::as_str),
            Some("dropped")
        );
        assert!(
            !span.fields.contains_key("request_id"),
            "no request_id field may be recorded before guard 2 has validated one"
        );
    }

    /// A handler failure must be observed as
    /// `outcome = replied_with_error`.
    #[tokio::test]
    async fn a_handler_failure_is_observed_as_replied_with_error() {
        let (capture, _guard) = SpanCapture::install();
        let publisher = Arc::new(RecordingReplyPublisher::default());
        let handler = RepliedHandler::new(Boom, Arc::clone(&publisher));
        let request = request_envelope(Some("amq.gen-inbox"));

        handler.handle(&request, &ctx()).await.unwrap();

        let spans = capture.spans_named("rpc.respond");
        assert_eq!(spans.len(), 1, "got {spans:?}");
        assert_eq!(
            spans[0].fields.get("outcome").map(String::as_str),
            Some("replied_with_error")
        );
    }

    /// A reply publication that fails must be
    /// observed as `outcome = failed`.
    #[tokio::test]
    async fn a_failed_reply_publication_is_observed_as_failed() {
        let (capture, _guard) = SpanCapture::install();
        let publisher = Arc::new(FailingReplyPublisher::new(
            unroutable_reply_publication_error,
        ));
        let handler = RepliedHandler::new(Echo, Arc::clone(&publisher));
        let request = request_envelope(Some("amq.gen-inbox"));

        let _ = handler.handle(&request, &ctx()).await;

        let spans = capture.spans_named("rpc.respond");
        assert_eq!(spans.len(), 1, "got {spans:?}");
        assert_eq!(
            spans[0].fields.get("outcome").map(String::as_str),
            Some("failed")
        );
    }
}
