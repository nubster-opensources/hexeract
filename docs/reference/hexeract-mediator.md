# `hexeract-mediator` API reference

Stable surface of the `hexeract-mediator` crate. Re-exported through `hexeract::mediator` when the `mediator` feature is enabled on the umbrella crate.

## `MediatorBuilder`

```rust
pub struct MediatorBuilder { /* ... */ }

impl MediatorBuilder {
    pub fn new() -> Self;
    pub fn register_command_handler<C, H>(self, handler: H) -> Self
    where C: Command, H: CommandHandler<C>;
    pub fn register_query_handler<Q, H>(self, handler: H) -> Self
    where Q: Query, H: QueryHandler<Q>;
    pub fn register_notification_handler<N, H>(self, handler: H) -> Self
    where N: Notification, H: NotificationHandler<N>;
    pub fn with_middleware<M: Middleware>(self, middleware: M) -> Self;
    pub fn verify_handlers(&self) -> Result<(), HandlersVerificationError>;
    pub fn build(self) -> Result<Mediator, MediatorBuildError>;
}
```

Fluent builder; every `register_*` and `with_middleware` returns `Self` by value. Calls accumulate; nothing is consumed until `build`.

**Duplicate detection.** Calling `register_command_handler` or `register_query_handler` twice for the same message type accumulates a `MediatorBuildError::DuplicateHandler`. The first error is surfaced by `build`; fix it and call `build` again to see the next.

**Notification multiplicity.** `register_notification_handler` can be called any number of times for the same `N`; every call appends to the fan-out list.

**Middleware order.** `with_middleware` calls register the middleware at the **outermost** position of the onion. The first one added wraps every subsequent one and the handler itself.

## `Mediator`

```rust
#[derive(Clone)]
pub struct Mediator { /* ... */ }

impl Mediator {
    pub async fn send<C: Command>(&self, command: C) -> Result<C::Output, HexeractError>;
    pub async fn send_with_correlation_id<C: Command>(&self, command: C, correlation_id: CorrelationId) -> Result<C::Output, HexeractError>;
    pub async fn query<Q: Query>(&self, query: Q) -> Result<Q::Output, HexeractError>;
    pub async fn query_with_correlation_id<Q: Query>(&self, query: Q, correlation_id: CorrelationId) -> Result<Q::Output, HexeractError>;
    pub fn has_notification_handler<N: Notification>(&self) -> bool;
    pub async fn publish<N: Notification>(&self, notification: N) -> Result<(), HexeractError>;
    pub async fn publish_with_correlation_id<N: Notification>(&self, notification: N, correlation_id: CorrelationId) -> Result<(), HexeractError>;
}
```

`Clone` is `O(1)` (shared `Arc<MediatorInner>`); pass clones to spawned tasks freely.

**`send` errors.** Returns `HexeractError::HandlerNotFound { message_type }` if no handler is registered for `C`. Returns the handler's own error wrapped through `Into<HexeractError>` if the handler fails.

**`query` errors.** Same shape as `send` against the query registry.

**`publish` errors.** Returns `Ok(())` if no handler is registered or the handler list is empty. Otherwise, handlers run concurrently and every handler runs regardless of its siblings; failures are aggregated into `HexeractError::PublishFailed { notification_type, total, failures }`, where each `NotificationFailure { handler, error }` retains the failing handler's typed error and `source` chain in registration order. Its `Display` renders `"publish: N of M handlers failed: ..."`. A notification handler that panics is isolated like any other failure: the panic is caught, the sibling handlers still run, and the failure is reported as a `NotificationFailure` carrying `HexeractError::HandlerPanicked { payload }`. Panics are caught for notification handlers only; a panicking command or query handler is not isolated by `send` or `query`.

The `*_with_correlation_id` variants behave identically but dispatch under the caller-supplied `CorrelationId` instead of minting one (see [correlation ID](../concepts/correlation-id.md)).

## `MediatorBuildError`

```rust
#[non_exhaustive]
#[derive(Debug, thiserror::Error)]
pub enum MediatorBuildError {
    #[error("duplicate handler registered for {type_name}")]
    DuplicateHandler { type_name: &'static str },
}
```

The enum is `#[non_exhaustive]`, so external `match` expressions must include a wildcard arm to remain forward-compatible as new variants are added.

## `HandlersVerificationError`

```rust
#[non_exhaustive]
#[derive(Debug, thiserror::Error)]
pub enum HandlersVerificationError {
    #[error("{} handler(s) declared via #[handler] are missing from the registry", missing.len())]
    Missing { missing: Vec<MissingHandler> },
}

#[derive(Debug, Clone)]
pub struct MissingHandler {
    pub kind: HandlerKind,
    pub message_type_name: &'static str,
    pub handler_type_name: &'static str,
}
```

Returned by `MediatorBuilder::verify_handlers`. The enum is `#[non_exhaustive]`; match on it with a wildcard arm. The `missing` list iterates in `inventory` collection order (effectively link order, which is stable per platform but not portable).

## Type relationships

```text
MediatorBuilder
    ── register_*       → command_handlers / query_handlers / notification_handlers
    ── with_middleware  → middlewares
    ── build            → Mediator { inner: Arc<MediatorInner> }
                              └─ Mediator::send / query / publish

#[handler] from hexeract-macros
    ── inventory::submit!(HandlerRegistration)
                              └─ MediatorBuilder::verify_handlers
```

## Stability

The public types and methods listed above follow the [SemVer policy](../SEMVER_POLICY.md).

- **`HexeractError::HandlerNotFound { message_type }`**. Renamed from `command_type` in 0.4.0; the field is populated for commands, queries and notifications alike.
