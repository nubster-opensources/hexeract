# Outbox flow

This document explains how the Hexeract Outbox is structured, what guarantees it provides and where the trade-offs live. Read [outbox-quick-start.md](../getting-started/outbox-quick-start.md) first if you have not yet wired the outbox into a service.

## Concepts

| Type | Crate | Role |
|---|---|---|
| `Event` | `hexeract-outbox` | Marker trait carried by every domain event flowing through the outbox. Each implementor declares a stable `EVENT_TYPE` string used for routing. |
| `OutboxEnvelope` | `hexeract-outbox` | Row representation of a persisted event. Holds `event_id`, `event_type`, JSON payload, optional `subject_id`, retry bookkeeping (`attempts`, `last_error`, `next_retry_at`) and `delivered_at`. |
| `OutboxError` | `hexeract-outbox` | Unified error type with variants for `Serialization`, `Database`, `MissingHandler`, `TypeMismatch`, `PoolTimeout`, `DispatchTimeout` and `Internal`. (`MaxRetries` exists in the enum but is reserved and not constructed by the current worker.) |
| `Handler<E>` | `hexeract-outbox` | Asynchronous handler dispatched for each event of type `E`. Returns `Result<(), Self::Error>` where `Self::Error: Into<OutboxError>`. |
| `OutboxPublisher` | `hexeract-outbox` | Backend-agnostic trait for inserting events into the outbox storage. The associated `Tx<'tx>` GAT lets backends expose lifetime-bound transaction handles. |
| `OutboxStore` | `hexeract-outbox` | Backend-agnostic trait for the storage operations the worker needs: `acquire`, `begin`, `poll`, `claim`, `mark_delivered`, `mark_failed`, `mark_dead_lettered`, `commit`. |
| `ErasedHandler` + `TypedHandler<E, H>` | `hexeract-outbox` | Adapter pair that lifts a typed `Handler<E>` into a dyn-safe handler the worker keys by `event_type` at runtime. |
| `OutboxWorker<S>` | `hexeract-outbox` | Generic worker that polls the store and dispatches envelopes to handlers. `run(cancel)` returns a boxed `Send` future the caller spawns. |
| `PgOutboxPublisher` | `hexeract-outbox-sql` | PostgreSQL implementation of `OutboxPublisher` backed by `sqlx::PgPool`. MySQL and SQLite ship the same surface (`MySqlOutboxPublisher`, `SqliteOutboxPublisher`). |
| `PgOutboxStore` | `hexeract-outbox-sql` | PostgreSQL implementation of `OutboxStore`. |
| `PgOutboxWorkerBuilder` | `hexeract-outbox-sql` | Ergonomic builder that wires a pool, a typed handler registry and tuning knobs into an `OutboxWorker<PgOutboxStore>`. |

## End-to-end flow

### Publish side: enrol the event in the business transaction

```mermaid
sequenceDiagram
    autonumber
    participant App as Business code
    participant Pub as PgOutboxPublisher
    participant DB as PostgreSQL

    App->>DB: BEGIN (business tx)
    App->>Pub: publish_in_tx(&mut tx, &event)
    Pub->>Pub: event_id = Uuid::now_v7()
    Pub->>Pub: payload = serde_json::to_vec(&event)
    Pub->>DB: INSERT INTO outbox (event_id, event_type, payload, ...)
    Pub-->>App: Ok(event_id)
    App->>DB: COMMIT
    Note over App,DB: If the business tx rolls back<br/>the outbox row is gone too
```

### Worker side: claim, dispatch, settle

```mermaid
sequenceDiagram
    autonumber
    participant Worker as OutboxWorker
    participant Store as PgOutboxStore
    participant DB as PostgreSQL
    participant Handler as Handler<E>

    loop Every poll_interval
        Note over Worker,DB: Phase 1: claim (short transaction, no handler I/O)
        Worker->>Store: acquire() + begin()
        Store->>DB: BEGIN
        Worker->>Store: poll(batch_size, max_attempts)
        Store->>DB: SELECT ... WHERE delivered_at IS NULL<br/>AND attempts < max_attempts<br/>AND (next_retry_at IS NULL OR next_retry_at <= NOW())<br/>FOR UPDATE SKIP LOCKED<br/>LIMIT batch_size
        DB-->>Store: Vec<OutboxEnvelope>
        Worker->>Store: claim([(event_id, attempts)], lease_for)
        Store->>DB: UPDATE ... SET attempts = attempts + 1,<br/>next_retry_at = NOW() + lease<br/>WHERE attempts = the value polled
        Store-->>Worker: the event_ids actually claimed
        Worker->>Store: commit()
        Store->>DB: COMMIT (row locks released)
        Note over Worker,DB: Phase 2: dispatch and settle, one transaction per envelope
        loop For each claimed envelope
            Worker->>Handler: handle(decoded, ctx), bounded by dispatch_timeout
            alt Ok
                Handler-->>Worker: Ok(())
                Worker->>Store: mark_delivered(event_id, claimed_attempt)
                Store->>DB: UPDATE ... SET delivered_at = NOW()<br/>WHERE attempts = claimed_attempt
            else Err
                Handler-->>Worker: Err(_)
                Worker->>Store: mark_failed(event_id, error, retry_in, claimed_attempt)
                Store->>DB: UPDATE ... SET last_error = ?,<br/>next_retry_at = NOW() + retry_in<br/>WHERE attempts = claimed_attempt
                opt Retry budget exhausted
                    Worker->>Store: mark_dead_lettered(event_id, error, claimed_attempt)
                end
            end
            Worker->>Store: commit()
        end
    end
```

The claim, not the settlement, advances `attempts` and takes the soft lease (`dispatch_timeout x batch length`, so the lease outlasts the sequential dispatch of the whole batch). Each settlement is fenced on the `claimed_attempt` its claim wrote: when a lease expired and a newer worker owns the envelope, the settlement returns `false`, the worker logs it and leaves the newer outcome untouched.

## Guarantees

| Guarantee | Level |
|---|---|
| Atomic publication | Strict: `publish_in_tx` enrols the insert in the caller's transaction. If the business tx rolls back, the event is gone. |
| Dispatch | At-least-once. Handlers MUST be idempotent. |
| Partial ordering by subject | Events sharing a `subject_id` are polled in `id` order; the partial index `idx_<table>_subject` keeps the lookup cheap. |
| Multi-worker safety | `SELECT ... FOR UPDATE SKIP LOCKED` (PostgreSQL, MySQL), together with a claim and settlements fenced on `attempts`, prevents double dispatch across an arbitrary number of concurrent workers. SQLite relies on the fence alone: correct, but single-writer. |
| Retry | Bounded exponential backoff with full jitter: `min(retry_max_delay, retry_base_delay x 2^n)`; defaults `retry_base_delay = 1 s`, `retry_max_delay = 300 s`. |
| Backpressure | The worker reads at most `batch_size` rows per poll and sleeps `poll_interval` between empty polls. Sustained throughput scales horizontally by adding workers. |

## Performance

Targets validated on a developer laptop against a local PostgreSQL 16 container:

| Metric | Target | Note |
|---|---|---|
| `publish_in_tx` p99 | < 5 ms | Single `INSERT INTO outbox` inside the caller's transaction. |
| Dispatch p99 (publish → handler call) | < 200 ms | Default `poll_interval = 100 ms`. Lower the interval (e.g. `50 ms`) to halve the upper bound at the cost of CPU. |
| Sustained throughput | 100 events/s with default tuning | Linear with the number of workers. |

The numbers in the table above are design targets pending re-measurement against `hexeract-outbox-sql`; the `criterion` benchmark that validated them was retired with `hexeract-outbox-postgres` and has not yet been ported. Do not treat them as validated measurements.

## Tuning knobs

`OutboxWorkerConfig` exposes:

- `poll_interval` (default `100 ms`): sleep between empty polls.
- `batch_size` (default `10`): rows per poll.
- `max_attempts` (default `5`): excludes a row from polling once it reaches this value. Failed rows past max are observable via SQL, or moved to the dead-letter table when one is configured.
- `retry_base_delay` (default `1 s`) and `retry_max_delay` (default `300 s`): exponential backoff between attempts on a failed row, `min(retry_max_delay, retry_base_delay × 2^n)` with full jitter.

For low-latency workloads, drop `poll_interval` to `20-50 ms` and bump `batch_size` to `25-50`. For high-volume backfills, scale horizontally with more workers, each on its own pool.

Dead-lettering is opt-in: call `dead_letter_table("name")` on the SQL worker builders (PostgreSQL, MySQL, SQLite) to move rows past `max_attempts` into a dedicated table instead of leaving them in the outbox.

## What the outbox does NOT do

- **No cross-DB transaction**. The publisher commits in the caller's DB only. Handlers can talk to a different database (or any other backend) but the cross-system delivery is at-least-once.
- **No scheduled dispatch**. Time-based delivery is the job of the scheduler: see [Scheduler flow](scheduler-flow.md).
- **No polyglot bus brokers**. NATS, Kafka and SQS land in v0.9; RabbitMQ is available today through `hexeract-bus-rabbitmq`.

## Failure modes

- **Database unreachable during `publish_in_tx`**: the call returns `OutboxError::Database`, the business transaction can be rolled back as usual.
- **Database unreachable during a poll cycle**: the worker logs an `error` and sleeps `poll_interval` before retrying. The loop never exits on transient store errors.
- **Handler panics**: the worker catches the panic and records it as a failed attempt (`OutboxError::HandlerPanicked`), retried or dead-lettered like any other failure; the rest of the batch is still dispatched. Nothing is caught when the binary is built with `panic = "abort"`.
- **Undecodable row** (schema drift, corrupt payload): the SQL stores log an `error`, record the decode error in `last_error`, consume one attempt and defer the row by 30 seconds, so it does not block the rows behind it. After `max_attempts` it is moved to the dead-letter table when one is configured, and otherwise stays in the outbox without being polled.
- **Worker cancelled mid-batch**: the envelope in flight is settled, then the others are given back with one `release` call, which clears their lease and returns their attempt. The call is bounded to 5 seconds and never retried; if it does not succeed, those envelopes behave as after a crash.
- **Worker crashes mid-cycle**: the claim transaction is already committed before any handler runs, so a crash during dispatch leaves the envelope under its soft lease, with its attempt already counted. Once the lease expires, any worker can claim and dispatch it again; a poison envelope therefore still reaches the dead-letter threshold instead of being redelivered forever. The handler may run more than once, so it must be idempotent.
