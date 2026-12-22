# Worker lifecycle

Hexeract ships three workers: [`OutboxWorker`](../reference/hexeract-outbox.md) for the database-backed outbox, [`RabbitMqWorker`](../reference/hexeract-bus-rabbitmq.md) for the AMQP bus and [`SchedulerWorker`](../reference/hexeract-scheduler.md) for due schedule occurrences. They are intentionally symmetric: same fluent builder shape, same `run(cancel)` entry point, same handler dispatch via `ErasedHandler`.

## Generic shape

```mermaid
flowchart LR
    builder["WorkerBuilder<br/>register_handler::<M, _>(handler)<br/>tuning knobs<br/>build()"]
    worker["Worker"]
    run["run(cancel: CancellationToken)"]
    handlers["HashMap<&'static str, Arc<dyn ErasedHandler>>"]
    loop["Polling / consume loop"]

    builder --> worker
    worker --> run
    worker --> handlers
    run --> loop
    loop --"per envelope"--> dispatch["ErasedHandler::handle"]
    dispatch --> typed["TypedHandler<M, H>"]
    typed --"decode payload"--> handler["Handler<M>::handle"]
```

## Spawn pattern

```rust
let cancel = CancellationToken::new();
let join = tokio::spawn(worker.run(cancel.clone()));

// ... business code emits events / messages ...

cancel.cancel();
join.await??;
```

All three workers honour the `CancellationToken`: `OutboxWorker` and `SchedulerWorker` check between poll cycles and between two messages of a claimed batch, `RabbitMqWorker` selects on `consumer.next()` and the cancel signal. A cancelled worker drains the in-flight envelope (if any) and returns `Ok(())`.

## Outbox-specific timing

`OutboxWorker` is a poll loop. Two knobs drive its rhythm:

- `poll_interval` (default `100 ms`): sleep duration when a poll returned no rows.
- `batch_size` (default `10`): maximum rows fetched per poll.

A non-empty poll runs back-to-back without sleeping, so a backlog drains as fast as the handler can process. An empty poll sleeps `poll_interval` and tries again.

## Bus-specific timing

`RabbitMqWorker` is push-based: it calls `basic_consume` and reacts to deliveries the broker pushes. Three knobs:

- `prefetch` (default `16`): how many unacknowledged deliveries the broker may have in flight at once.
- `max_attempts` (default `5`): retry budget per `message_id` before the delivery is parked or dropped (see [retry policy](retry-policy.md)).
- `max_payload_bytes` (default `1 MiB`): cap on the size of a consumed payload, enforced before the payload is copied or deserialized. Broker bytes cross a trust boundary, so an oversize delivery follows the poison path: parked in the dead-letter queue when one is configured, dropped with a warning otherwise (see [retry policy](retry-policy.md)). The broker has already buffered the frame when the worker sees it, so the cap bounds the consumer's work, not the network: pair it with the broker-side `max_message_size` to bound ingress. Worst-case consumer buffering is roughly `prefetch x max_payload_bytes`.

## Scheduler-specific timing

`SchedulerWorker` is a poll loop over a `ScheduleStore`, similar in shape to `OutboxWorker` but with two extra knobs for claim safety and dispatch bounding. See [`hexeract-scheduler`](../reference/hexeract-scheduler.md) for the full `SchedulerBuilder` surface.

- `poll_interval` (default `100 ms`): sleep duration after a cycle that claimed nothing, or that failed outright.
- `batch_size` (default `10`): maximum number of due occurrences claimed per cycle.
- `min_cycle_delay` (default `5 ms`): floor delay between consecutive non-empty cycles, so a backlog still drains quickly without spinning in a tight busy loop.
- `dispatch_timeout` (default `30 s`): hard deadline for a single dispatch to the sink; a sink slower than this is treated as a failed attempt and follows the retry path.

A non-empty cycle waits only `min_cycle_delay` before the next one, so a backlog drains close to as fast as the sink can absorb it. An empty or failed cycle waits the full `poll_interval` before retrying.

Each cycle claims occurrences under a `lease` (default `300 s`): the window in which the claiming worker must dispatch and settle the occurrence before another worker is allowed to reclaim it. A claimed batch is dispatched one occurrence after the other, so the lease has to cover the whole batch: `SchedulerBuilder::build()` refuses a configuration where `lease < batch_size x dispatch_timeout` with `SchedulerError::InvalidConfiguration`, and also refuses a zero `batch_size`, `poll_interval`, `lease` or `retry_base_delay`, and a `retry_max_delay` below `retry_base_delay`. With the defaults (batch of 10, dispatch timeout of 30 s), the minimum lease is exactly 300 s; lowering `lease` therefore means lowering `batch_size` or `dispatch_timeout` with it. The invariant is what lets a slow sink hit its own timeout and be retried by the same worker instead of the lease expiring first and letting a second worker claim and dispatch the same occurrence concurrently.

## ErasedHandler and TypedHandler

The worker keeps handlers in a `HashMap<&'static str, Arc<dyn ErasedHandler>>` keyed by `MESSAGE_TYPE` / `EVENT_TYPE`. The user-facing trait is the typed `Handler<M>`; `TypedHandler<M, H>` is the adapter that translates from the dyn-safe `ErasedHandler::handle(&envelope, &ctx) -> BoxFuture<Result<(), BusError>>` to the typed `H::handle(message, &ctx) -> Result<(), H::Error>`.

The decoding step (`envelope.decode::<M>()`) lives in `TypedHandler`, so the worker's dispatch loop never needs to know the concrete message type. If the inbound envelope carries a `message_type` no handler registered for, the dispatch returns `BusError::MissingHandler { message_type }`, which the worker logs and (in `AckMode::Manual`) treats as a handler failure subject to the retry policy.

## Idempotency expectations

| Worker | Delivery semantics | Idempotency requirement |
| --- | --- | --- |
| `OutboxWorker` | At-least-once; a crashed worker leaves its claimed envelopes under a soft lease, and another worker picks them up once it expires. | Required. Same `event_id` may invoke the handler more than once. |
| `RabbitMqWorker` | At-least-once; redeliveries on failure, and broker reconnects can replay messages. | Required. Same `message_id` may invoke the handler more than once. |

Idempotency is not optional. The recommended pattern is to write the side effect plus a `processed_message_id` row in the same database transaction, then short-circuit on the second delivery when the `processed_message_id` is already present.

## Graceful shutdown

All three workers honour cooperative cancellation:

1. Caller flips the `CancellationToken`.
2. `OutboxWorker` and `SchedulerWorker` settle the message in flight, give the rest of the claimed batch back and exit the loop. The wait is bounded by one `dispatch_timeout`, not by the whole batch.
3. `RabbitMqWorker` stops consuming. A handler dispatched inline (an acknowledged mode, or `no_ack` without `max_buffered`) resolves through the handler, the worker sends the ack or nack, then exits the consume loop. The `no_ack` handlers it spawned (bounded by `max_buffered`) are drained for at most the shutdown grace period, 30 seconds by default, tunable with `shutdown_grace`.
4. `run` returns `Ok(())` when every handler finished in time, and the `JoinHandle` resolves. Handlers still running when the grace period expires are aborted and `run` returns `BusError::ShutdownDrainTimedOut`.

The messages an `OutboxWorker` or a `SchedulerWorker` leaves undispatched are given back to the store in one call: they are claimable at once and the attempt counted by the claim is returned. The call is bounded to 5 seconds, which adds to the shutdown time above, and is never retried. If it fails, times out, or the store does not implement `release`, those messages stay under their lease (300 seconds for a full batch with the defaults) and keep the attempt, so one claimed for its last attempt is moved to the dead-letter state by a later sweep.

Every delivery receives a child of the worker's token as `ctx.cancellation`, so a handler that selects on it sees the shutdown and can give up its work inside the grace period. Under `AckMode::Manual`, a handler that returns an error because it was cancelled follows the retry path, so the delivery is not lost. `AckMode::Unacknowledged` stays at-most-once even with a managed shutdown: the message an aborted handler was working on is already gone from the broker.

A worker parked on a full `max_buffered` bound stops waiting for a slot as soon as the token fires and moves on to the drain.

A panic does not behave the same in every worker. `RabbitMqWorker` catches a panicking handler and treats it as a delivery failure (`BusError::Internal`, "handler panicked"), so it follows the retry path and the worker keeps running. `OutboxWorker` does the same and records a failed attempt (`OutboxError::HandlerPanicked`). `SchedulerWorker` does not catch it: the panic bubbles to the `JoinHandle`. In every case, prefer mapping failures to `Result::Err` rather than panicking.

## Connection loss and supervised recovery

`RabbitMqWorker` never reconnects on its own. The contract of `run` makes the two exit paths unambiguous:

- `Ok(())` is returned for a cooperative cancellation where every in-flight handler finished within the grace period, and nothing else.
- `BusError::Connection` is returned when the consumer stream ends while the token has not fired: the connection or channel is gone and the worker cannot recover it. The in-flight `no_ack` handlers are still drained for the grace period first, without being cancelled, and the connection error is returned afterwards.
- `BusError::ShutdownDrainTimedOut` is returned when handlers were still running once the grace period expired; they were aborted. It is not a connection failure: a supervisor whose token is cancelled should stop instead of restarting, as the loop below does.

Recovery belongs to the caller, because a supervisor that rebuilds everything from scratch has no partial state to reconcile. Each iteration of the loop below reconnects with backoff, re-applies the application topology, and re-creates the worker, which re-declares the wait and dead-letter queues, re-enables publisher confirms and re-subscribes the consumer:

```rust
loop {
    let config = RabbitMqConnectionConfig::default()
        .with_retry_attempts(5)
        .with_retry_base_delay(Duration::from_millis(500));
    let connection = RabbitMqConnection::connect_with_config(&uri, &config).await?;
    ensure_topology(&connection, &exchanges, &queues, &bindings).await?;
    let worker = RabbitMqWorkerBuilder::new(connection)
        .queue("orders.received")
        .dead_letter_routing_key("orders.parked")
        .register_handler::<OrderPlaced, _>(MyHandler)
        .build()?;
    match worker.run(cancel.clone()).await {
        Ok(()) => break,
        Err(err) => {
            tracing::error!(error = %err, "bus worker stopped, restarting");
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    }
}
```

Redeliveries across reconnects are covered by the at-least-once semantics above: unacked deliveries return to the queue when the connection drops and the retry budget keeps travelling in the `x-hexeract-retry-attempt` header (with `x-death` as a fallback), so a restarted worker resumes the count instead of starting over.

On the publish side, `RabbitMqTransport` recovers rather than failing fast: the connection enables lapin auto-recovery, so it transparently reconnects on a broker blip and replays the topology on the new connection. A publish issued during the reconnect window is retried once across the recovered channel, so a transient outage does not surface as a publish failure. A publish still surfaces `BusError::Connection` or `BusError::Transport` when the broker is durably unreachable or the recovery times out. Wrap publishes with the outbox layer when the application needs an at-least-once guarantee that survives a process crash, not just a broker blip.
