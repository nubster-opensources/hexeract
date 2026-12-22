# `hexeract-outbox` API reference

Backend-agnostic core of the outbox feature. Pair with [`hexeract-outbox-sql`](hexeract-outbox-sql.md) for the PostgreSQL, MySQL and SQLite backends. (`hexeract-outbox-postgres` was deprecated in 0.4.0 and removed in 0.5.0.)

The full rustdoc lives at <https://docs.rs/hexeract-outbox>.

## Public surface

### Marker trait

| Item | Role |
| --- | --- |
| `Event` | Marker for any domain event flowing through the outbox. Implementors define a stable `EVENT_TYPE: &'static str` used for routing. |

### Envelope and error

| Item | Role |
| --- | --- |
| `OutboxEnvelope` | Row representation of a persisted event. Holds `event_id`, `event_type`, JSON `payload`, optional `subject_id`, retry bookkeeping (`attempts`, `last_error`, `next_retry_at`) and `delivered_at`. `Debug` masks the payload bytes and withholds the text of `last_error`, reporting its presence and byte length alone. |
| `OutboxEnvelope::new(event_id, &E)` | Builds a fresh envelope without `subject_id`. |
| `OutboxEnvelope::with_subject(event_id, subject_id, &E)` | Builds a fresh envelope tagged with a subject for partial ordering. |
| `OutboxEnvelope::restore(...)` | Backend hook to rebuild an envelope from a database row. |
| `OutboxEnvelope::decode::<E>()` | Deserialises the payload and validates `event_type` matches `E::EVENT_TYPE`. |
| `OutboxError` | Non-exhaustive error enum: `Serialization`, `Database(Box<...>)`, `MissingHandler { event_type }`, `TypeMismatch { expected, actual }`, `PoolTimeout`, `DispatchTimeout { event_id, event_type, timeout }`, `Internal(String)`. (`MaxRetries { event_id, attempts }` is declared but reserved; the current worker never constructs it.) |

### Publisher contract

```rust
#[trait_variant::make(Send)]
pub trait OutboxPublisher: Send + Sync + 'static {
    type Tx<'tx>: Send;

    async fn publish_in_tx<E: Event>(
        &self,
        tx: &mut Self::Tx<'_>,
        event: &E,
    ) -> Result<Uuid, OutboxError>;

    async fn publish_in_tx_with_subject<E: Event>(
        &self,
        tx: &mut Self::Tx<'_>,
        subject_id: Uuid,
        event: &E,
    ) -> Result<Uuid, OutboxError>;

    async fn publish<E: Event>(&self, event: &E) -> Result<Uuid, OutboxError>;
}
```

`Tx<'tx>` is a generic associated type so each backend can expose its own lifetime-bound transaction handle (e.g. `deadpool_postgres::Transaction<'tx>`).

### Store contract

```rust
#[async_trait::async_trait]
pub trait OutboxStore: Send + Sync + 'static {
    type Client: Send;
    type Tx<'tx>: Send where Self: 'tx;

    async fn acquire(&self) -> Result<Self::Client, OutboxError>;
    async fn begin<'a>(&self, client: &'a mut Self::Client) -> Result<Self::Tx<'a>, OutboxError>;
    async fn poll<'a>(&self, tx: &mut Self::Tx<'a>, batch_size: usize, max_attempts: u32) -> Result<Vec<OutboxEnvelope>, OutboxError>;
    async fn mark_delivered<'a>(&self, tx: &mut Self::Tx<'a>, event_id: Uuid, claimed_attempt: u32) -> Result<bool, OutboxError>;
    async fn mark_failed<'a>(&self, tx: &mut Self::Tx<'a>, event_id: Uuid, error: &str, retry_in: Duration, claimed_attempt: u32) -> Result<bool, OutboxError>;
    async fn commit<'a>(&self, tx: Self::Tx<'a>) -> Result<(), OutboxError>;

    // Default implementations; the SQL backends override them.
    async fn mark_dead_lettered<'a>(&self, tx: &mut Self::Tx<'a>, event_id: Uuid, error: &str, claimed_attempt: u32) -> Result<bool, OutboxError> { Ok(true) }
    async fn claim<'a>(&self, tx: &mut Self::Tx<'a>, claims: &[(Uuid, u32)], lease_for: Duration) -> Result<Vec<Uuid>, OutboxError> { /* every candidate */ }
    async fn release<'a>(&self, tx: &mut Self::Tx<'a>, claims: &[(Uuid, u32)]) -> Result<u64, OutboxError> { Ok(0) }
}
```

Settling an envelope is fenced on the attempt number its claim wrote (new in 0.7.0). `claim` advances `attempts` by one and takes a soft lease; `claims` pairs each candidate `event_id` with the `attempts` value `poll` read, and the update applies only while the stored value still equals it. `claim` returns the identifiers it actually claimed, and the worker dispatches only those. The three settlement methods take that `claimed_attempt` and return a boolean: `true` means the write applied, `false` means a newer owner holds the envelope (the lease was lost), which is not an error and leaves the newer outcome untouched. A backend that does not override `claim` takes no lease and has no fence: the default `claim` returns every candidate and the settlements ignore `claimed_attempt` and return `true`. The default `mark_dead_lettered` returns `true` as well, which for a backend that does override `claim` still does not excuse it from checking the fence on its own writes.

`mark_failed` receives `retry_in: Duration`, a relative duration from now that the backend adds to the database clock when scheduling the next attempt. It does not advance the attempt counter; `claim` does. `mark_dead_lettered` is called by the worker only after `mark_failed` returned `true`, within the same transaction.

`release` gives back claimed envelopes that were never dispatched, when the worker is cancelled in the middle of a batch: they become claimable at once and `attempts` goes back to its value before the claim. `claims` pairs each `event_id` with its `claimed_attempt`, and the fence applies as for a settlement. The next claim writes the same `claimed_attempt` again, so a caller must release only envelopes it never dispatched, must not settle them afterwards, and must not repeat a release that failed or timed out. The default implementation releases nothing, and the envelopes then wait for their lease.

Implemented through `async_trait` (boxed futures) to work around `rust-lang/rust#100013` until GAT inference for HRTB lands.

### Idempotent enqueue

```rust
#[trait_variant::make(Send)]
pub trait IdempotentOutboxEnqueue: Send + Sync + 'static {
    async fn enqueue_idempotent(
        &self,
        event_id: Uuid,
        event_type: &str,
        payload: &[u8],
    ) -> Result<bool, OutboxError>;
}
```

Inserts a pre-serialized event under a caller-supplied `event_id`, keyed on that identifier. `Ok(true)` means a new row was inserted, `Ok(false)` means a row with that `event_id` already existed and the insert was skipped. A producer that may replay the same logical event (the scheduler redelivering a due occurrence after a crash, for example) derives a stable identifier so the retries collapse onto one row. A caller-chosen identifier that is not a UUIDv7 loses the insertion-order property: the rows are still delivered, only their relative poll order is unspecified. The SQL backends implement it on their publishers.

### Handler contract

```rust
#[trait_variant::make(Send)]
pub trait Handler<E: Event>: Send + Sync + 'static {
    type Error: Into<OutboxError> + Send + Sync + 'static;
    async fn handle(&self, event: E, ctx: &HandlerContext) -> Result<(), Self::Error>;
}
```

Symmetric with `hexeract_bus::Handler<M>`.

### Worker

| Item | Role |
| --- | --- |
| `OutboxWorker::new(store, handlers, config)` | Build a generic worker over any `OutboxStore` impl. |
| `OutboxWorker::run(cancel)` | Boxed `Send` future the caller spawns. Honours `CancellationToken`. |
| `OutboxWorkerConfig` | `poll_interval` (100 ms), `batch_size` (10), `max_attempts` (5), `retry_base_delay` (1 s), `retry_max_delay` (300 s / 5 min), `jitter` (true), `dispatch_timeout` (30 s), `min_cycle_delay` (5 ms). Retries use bounded exponential backoff with full jitter: `min(retry_max_delay, retry_base_delay x 2^attempts)`. |
| `ErasedHandler` + `TypedHandler<E, H>` | Adapter pair lifting a typed handler into the dyn-safe form. |
| `BoxFuture<'a, T>` | Pinned, boxed, Send future returned by trait-object methods. |

## Where to read next

- [Outbox quick start](../getting-started/outbox-quick-start.md)
- [Outbox flow architecture](../architecture/outbox-flow.md)
- [Outbox pattern concept](../concepts/outbox-pattern.md)
- [Worker concept](../concepts/worker.md)
