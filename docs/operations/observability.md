# Observability

Hexeract emits `tracing` events on every poll cycle, dispatch, retry and ack. This page documents the events you can hook into and the metrics you should layer on top.

## Tracing events

| Event | Crate | Level | Fields | Triggered when |
| --- | --- | --- | --- | --- |
| `outbox handler dispatch failed` | `hexeract-outbox` | `warn` | `event_id`, `event_type`, `error` | Handler returned `Err` in a poll cycle |
| `outbox worker poll cycle failed, sleeping before retry` | `hexeract-outbox` | `error` | `error` | The store returned an error during the poll cycle; the worker sleeps one poll interval and retries |
| `dispatching outbox envelope` | `hexeract-outbox` | `debug` | `event_id`, `event_type` | About to invoke the handler |
| `rabbitmq connect failed` | `hexeract-bus-rabbitmq` | `warn` | `attempt`, `retryable`, `failure`, `uri` (credentials redacted) | A connection attempt failed |
| `rabbitmq consumer stream error` | `hexeract-bus-rabbitmq` | `warn` | `error` | The lapin consumer stream surfaced an error |
| `rabbitmq delivery failed to decode before dispatch` | `hexeract-bus-rabbitmq` | `warn` | `delivery_tag`, `error`, `dead_letter`, `sanitized_metadata` | The delivery could not be decoded (or its metadata was refused) before any handler ran; it is `basic_nack`-ed without requeue, with a dead-letter copy when a routing key is configured (`dead_letter`), republished with an empty field table when `sanitized_metadata` is true |
| `handler failed under AckMode::AckOnReceive, delivery already acked` | `hexeract-bus-rabbitmq` | `warn` | `message_type`, `error` | Handler returned `Err` under `AckMode::AckOnReceive` (delivery acked before the handler ran) |
| `handler failed under AckMode::Unacknowledged (no_ack), message already gone` | `hexeract-bus-rabbitmq` | `warn` | `message_type`, `error` | Handler returned `Err` under `AckMode::Unacknowledged` (broker removed the message on delivery) |
| `handler failed` | `hexeract-bus-rabbitmq` | `warn` | `message_type`, `attempt`, `max_attempts`, `error` | Handler returned `Err` in `AckMode::Manual`, before the nack/DLR decision |
| `delivery dropped after exhausting retry budget` | `hexeract-bus-rabbitmq` | `warn` | `message_type`, `message_id`, `attempts` | `max_attempts` reached with no DLR configured |
| `rabbitmq worker cancelled` | `hexeract-bus-rabbitmq` | `info` | `queue` | The `CancellationToken` fired and the consume loop is exiting |
| `swept schedules whose attempt budget was exhausted by a crashed worker` | `hexeract-scheduler` | `error` | `count` | `dead_letter_exhausted` found at least one row left `Pending` with its attempt budget exhausted and no active lease, at the start of a poll cycle |
| `scheduler claimed due occurrences` | `hexeract-scheduler` | `debug` | `claimed` | A poll cycle claimed at least one due occurrence |
| `lease already expired before dispatch, skipping` | `hexeract-scheduler` | `warn` | `schedule_id` | The claimed occurrence's lease had already elapsed by the time the worker was about to dispatch it; the worker skips it and lets it expire back to claimable |
| `scheduled occurrence dispatched` | `hexeract-scheduler` | `debug` | `schedule_id`, `trigger`, `lag_ms` | The sink returned `Ok` for an occurrence |
| `scheduled occurrence rescheduled` | `hexeract-scheduler` | `debug` | `schedule_id`, `trigger` | A cron schedule was advanced to its next occurrence after a successful dispatch |
| `scheduled occurrence retried` | `hexeract-scheduler` | `warn` | `schedule_id`, `attempts`, `error` | A dispatch failed and the attempt budget is not yet exhausted |
| `scheduled occurrence dead-lettered` | `hexeract-scheduler` | `error` | `schedule_id`, `attempts`, `error` | A dispatch failed and the attempt budget is exhausted |
| `lease lost; occurrence settled by another worker` | `hexeract-scheduler` | `warn` | `schedule_id` | An acknowledgement (`mark_delivered`, `reschedule`, `mark_failed` or `mark_dead_lettered`) found the occurrence's lease no longer matched, meaning another worker already reclaimed and settled it |
| `rpc request finished` | `hexeract-bus` | `warn` for `timed_out`, `transport_failed` and `invalid_reply`, `debug` otherwise | `outcome`, `elapsed_ms`, `cause` | A request-reply call ended, inside its `rpc.request` span |
| `request without reply_to, dropping without running the handler` | `hexeract-bus` | `warn` | `message_type`, `correlation_id` | A request reached a responder with no `reply_to` |
| `request carries an unusable reply_to, dropping without running the handler` | `hexeract-bus` | `warn` | `message_type`, `correlation_id`, `rejection` | The reply publisher refused the request's `reply_to` (outside `amq.gen-` on RabbitMQ) |
| `request without a request id header, dropping without running the handler` | `hexeract-bus` | `warn` | `message_type`, `correlation_id` | `x-hexeract-request-id` absent |
| `request with an unparsable request id header, dropping without running the handler` | `hexeract-bus` | `warn` | `message_type`, `correlation_id` | `x-hexeract-request-id` is not a UUID |
| `request announces an unsupported protocol version, rejecting` | `hexeract-bus` | `warn` | `message_type` | Protocol version missing or unsupported; answered with `Unsupported` |
| `request deadline already elapsed, dropping without running the handler` | `hexeract-bus` | `warn` | `message_type`, `request_id` | The caller's deadline passed before dispatch |
| `request carries an unusable deadline, rejecting` | `hexeract-bus` | `warn` | `message_type`, `request_id`, `violation` | `x-hexeract-deadline` missing, unreadable or beyond the one hour horizon; answered with `Malformed` |
| `undecodable request, replying with an opaque category` | `hexeract-bus` | `warn` | `message_type`, `error` | The request payload did not decode; answered with `Malformed`. `error` is the generic serialization message, never the payload |
| `request handler failed, replying with an opaque category` | `hexeract-bus` | `error` | `request_id`, `message_type`, `error_type` | The handler returned `Err`. Only the category the caller receives is logged, never the error's text: log the cause yourself in the handler if you need it |
| `reply serialization failed, replying with an opaque category` | `hexeract-bus` | `error` | `request_id`, `message_type`, `error` | The handler's reply did not serialize; answered with `Internal` |
| `deadline passed while handling, suppressing a reply nobody awaits` | `hexeract-bus` | `warn` | `message_type`, `request_id` | The handler finished after the caller's deadline; no reply is published |
| `rpc reply inbox reconnect failed` | `hexeract-bus-rabbitmq` | `warn` | `phase` (`connect`, `channel`, `inbox`), plus `retryable` or `error` | One attempt to rebuild a request client's reply inbox failed; the supervisor retries |
| `failed reply inbox connection abandoned before its close completed` | `hexeract-bus-rabbitmq` | `warn` | `timeout` | Cleanup of a failed reply inbox setup was cut short by cancellation or its deadline |

Request-reply emits two spans, one per end of a call:

- `rpc.request`, opened by `RequestClient` for each call. Fields: `destination`, `request_type`, `request_id`, `correlation_id`, and, once the call ends, `outcome`, `elapsed_ms`, `cause` and `remote_error_type`. `outcome` is one of `succeeded`, `timed_out`, `remote_failed`, `transport_failed`, `refused`, `publication_unknown`, `invalid_reply` or `cancelled`, the same taxonomy as `RequestClientCountersSnapshot`. `cause` is set only on `transport_failed`: `publication_failed`, `reply_channel_lost` or `reply_inbox_reconnecting`. `remote_error_type` is set only on `remote_failed` and names the category the responder sent (`Internal`, `Malformed`, `Unavailable`, `Unsupported`, `Expired`).
- `rpc.respond`, opened by the responder for each request it handles. Fields: `request_type`, `correlation_id`, `request_id` (once the header has been read), `outcome` and `elapsed_ms`. `outcome` is one of `replied`, `replied_with_error`, `dropped`, `failed`, `suppressed_after_deadline` or `cancelled`.

No span field carries a payload, a header value or an error's text.

The scheduler also emits two spans: `scheduler.tick` (one per poll cycle, carries the `claimed` field) and `scheduler.dispatch` (one per settled occurrence, carries `schedule_id`, `trigger`, `attempt` and `lag_ms`). The `lag_ms` field measures the duration between the occurrence's `scheduled_for` time and the moment the worker picks it up. A replayed dead letter keeps its original `scheduled_for`, so it reports its full age as a one-off spike. Sustained growth of `lag_ms` is the primary signal that the worker is falling behind the dispatch rate.

## Recommended subscriber

```rust
use tracing_subscriber::EnvFilter;

tracing_subscriber::fmt()
    .with_env_filter(EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")))
    .json()
    .init();
```

Override at runtime with `RUST_LOG=hexeract_bus_rabbitmq=debug,hexeract_outbox=debug,info` to inspect a specific feature without flooding the rest of the application.

## Metrics to derive

Hexeract does not export Prometheus metrics natively (planned for a future release). Until then, instrument the call sites where Hexeract hands control back to your code.

| Metric | Where to measure | Useful labels |
| --- | --- | --- |
| `outbox.publish.duration_seconds` | Around `OutboxPublisher::publish_in_tx` | `event_type` |
| `outbox.dispatch.duration_seconds` | Inside the handler `handle` body | `event_type`, `outcome` (`ok` / `err`) |
| `outbox.pending.gauge` | Periodic `SELECT count(*) FROM <table> WHERE delivered_at IS NULL` | `table` |
| `bus.publish.duration_seconds` | Around `Transport::publish_*` | `routing_key` |
| `bus.dispatch.duration_seconds` | Inside the handler `handle` body | `message_type`, `outcome` |
| `bus.retry.counter` | Increment on `tracing::warn` parsing or via a custom field visitor | `message_type` |
| `bus.dlr.counter` | Increment when the worker publishes to the dead-letter routing key | `message_type` |

### Counters Hexeract exposes directly

Request-reply is the exception to the section above: both ends of a call keep
in-process counters, so the failures each end cannot see from the other need no
instrumentation of your own, only a periodic read.

| Snapshot field | Read from | Counts |
| --- | --- | --- |
| `RequestClientCountersSnapshot.in_flight` | `RequestClient::counters()` | Calls admitted and not yet finished |
| `RequestClientCountersSnapshot.started` | idem | Every call attempted, admitted or refused. At rest it equals the sum of the eight outcome fields below |
| `RequestClientCountersSnapshot.succeeded`, `.timed_out`, `.remote_failed`, `.transport_failed`, `.refused`, `.publication_unknown`, `.invalid_reply`, `.cancelled` | idem | Calls by outcome, the same values as the `outcome` field of the `rpc.request` span |
| `ReplyCountersSnapshot.undecodable` | `RequestClient::counters().replies` | Deliveries on the reply inbox from which no envelope could be reconstructed, an oversized one included |
| `ReplyCountersSnapshot.unauthenticated` | idem | Replies refused by envelope verification before any verdict on their content |
| `ReplyCountersSnapshot.invalid` | idem | Replies whose request identity was known but which failed validation before the registry consumed the pending slot |
| `ReplyCountersSnapshot.duplicate` | idem | Replies for a call already resolved by a valid reply, typically a redelivery |
| `ReplyCountersSnapshot.late` | idem | Replies for a call its caller had already abandoned (timed out, cancelled or drained) |
| `ReplyCountersSnapshot.orphaned` | idem | Replies with an absent, unparsable or never-seen identity, and duplicate or late replies older than the registry's memory of the last `max_in_flight` retirements |
| `ResponderCountersSnapshot.invalid_reply_to` | a retained `ResponderCounters` handle | Requests refused for an absent or policy-rejected reply destination |
| `ResponderCountersSnapshot.invalid_request_id` | idem | Requests with an absent or unparsable `x-hexeract-request-id` |
| `ResponderCountersSnapshot.unsupported_protocol_version` | idem | Requests announcing a missing or unsupported protocol version |
| `ResponderCountersSnapshot.expired_deadline` | idem | Requests dropped before dispatch because the caller's deadline had already elapsed |
| `ResponderCountersSnapshot.invalid_deadline` | idem | Requests answered with a protocol error because their `x-hexeract-deadline` was missing, unreadable or beyond the one hour horizon |
| `ResponderCountersSnapshot.reply_dropped_after_deadline` | idem | Replies not published because the deadline passed while the handler ran, the work having already been done |

The caller-side snapshot comes from the client itself, through
`RequestClient::counters()`, whose `replies` field carries the registry's
totals. The responder-side handle is supplied at registration instead, because the worker
erases the handler it wraps, so keep a clone of it:

```rust
let counters = ResponderCounters::default();
let worker = RabbitMqWorkerBuilder::new(connection)
    .queue("orders.requests")
    .register_request_handler_with_counters::<PlaceOrder, _>(
        handler,
        Arc::clone(&transport),
        counters.clone(),
    )
    .build()?;

// from your metrics loop, on the clone you kept
let snapshot = counters.snapshot();
report_counter("rpc.responder.invalid_reply_to", snapshot.invalid_reply_to);
report_counter("rpc.responder.expired_deadline", snapshot.expired_deadline);
```

Read them as rates rather than as totals. They are monotonic for the life of
the process, and they count rejections rather than distinct requests: a
delivery the transport redelivers is counted again. They also merge
sub-reasons that share one remedy, so when you need to tell a missing header
from an unreadable one, the `warn` event on the same path names the sub-reason
and the message type.

The three deadline counters answer different questions, and only the first two
are refusals. A rising `expired_deadline` means requests arrive already dead,
for one of four reasons: the responder is saturated and its queue drains
slower than callers are willing to wait; the two clocks have drifted past the
one second tolerance; a redelivered request has aged past its original
deadline, because a reply publication failure nacks the delivery and the
transport redelivers the request with the same, now-elapsed, absolute
deadline still attached, so a flapping broker inflates this counter with no
clock problem and no saturation, correlating with transport errors rather
than with queue depth; or one caller's clock is grossly wrong, far in the
past rather than merely drifted, in which case every one of its requests is
dropped silently and this counter is the only trace. Note the asymmetry: the
mirror case, a caller clock far in the future, is answered with the protocol
error `invalid_deadline` instead, because a deadline long past is
indistinguishable from a request that legitimately sat in a queue during an
incident, and dropping that one silently is correct, whereas a deadline far
beyond the horizon can only be a defect worth naming. These causes are
largely indistinguishable in this counter alone, so compare it against queue
depth and recent transport errors before suspecting a clock. A rising
`invalid_deadline` is not a load signal at all: it names one peer publishing
a deadline this responder cannot use, and the remedy belongs to that caller.

`reply_dropped_after_deadline` is the odd one out, and the most expensive
thing this table can report. It counts work that ran to completion and was
then discarded, because the caller stopped waiting while the handler was still
running. Nothing was refused and nothing was saved: the responder paid the
full cost of the request and published nothing. A sustained rate here means
callers' timeouts are shorter than this handler's real latency, so raise the
timeout or make the handler faster. No setting on the deadline path will fix
it.

These are the drops nothing else reports. A request refused on its envelope
never reaches a handler and never produces a reply, so the caller observes
nothing but a timeout, and a reply refused on arrival resolves no call at all.

## Correlation across services

`OutboxEnvelope.event_id`, `BusEnvelope.message_id` and `BusEnvelope.correlation_id` are UUIDv7 by construction (lexically sortable by mint timestamp). Log every one of them at every hop:

```rust
tracing::info!(
    %message_id,
    correlation_id = %ctx.correlation_id,
    "consuming"
);
```

A single grep across log streams reconstructs the chain. For automated propagation, see [correlation ID](../concepts/correlation-id.md).

## OpenTelemetry

Hexeract's spans are plain `tracing` spans, so `tracing-opentelemetry` exports them like any other: the `rpc.request` and `rpc.respond` spans of request-reply, and the `scheduler.tick` and `scheduler.dispatch` spans of the scheduler, need nothing more than the layer.

Two things are not covered yet:

1. The outbox and the plain bus publish, consume and dispatch paths open no span of their own. Wrap your handler bodies in one: `let _span = tracing::info_span!("handle", message_type, ...).entered();`.
2. No trace context crosses the broker. `rpc.request` and `rpc.respond` are two separate traces, joined only by their shared `request_id` and `correlation_id` fields. To link them, propagate the W3C `traceparent` through the bus headers yourself (set on `publish_with_headers`, read on the consumer side before entering the span).
