# Mediator: design decisions

This document records the decisions that shape `hexeract-mediator`, the in-process dispatcher for commands, queries and notifications. For a full description of the mechanics, see [Mediator architecture](../architecture/mediator-flow.md). This page explains why the mediator is built the way it is, and what was left out on purpose.

The audience is anyone who wants to change the mediator, or who wants to know whether its guarantees fit their service before adopting it.

## Problem

A service built on a hexagonal architecture routes each use case through an application layer. Without a dispatcher, every adapter (HTTP route, bus consumer, scheduled job) has to know the concrete service that handles each operation. Cross-cutting concerns such as tracing or timeouts then get re-implemented at every call site.

The mediator decouples the call site from the handler. The caller names a message type, and the mediator finds the single handler for it, or all of them for a notification. Every dispatch goes through the same middleware chain.

## Requirements

1. **Type-safe dispatch.** `send::<C>` returns `C::Output`, with no casting at the call site and no stringly-typed routing key.
2. **No reflection, no runtime code generation.** Handlers are plain trait implementations. Dispatch is a `TypeId` lookup.
3. **CQRS split enforced by the API.** Commands and queries have exactly one handler. Notifications have zero or more.
4. **Wiring errors fail at startup.** A wiring mistake must surface when the mediator is built, not on the first request that reaches it in production.
5. **Fail-safe fan-out.** When one notification handler fails, the other handlers of that notification must still run. No failure hides another.
6. **Runtime-agnostic.** The crate must not depend on a specific async executor.
7. **Causal tracing.** Every dispatch carries a `MessageId` and a `CorrelationId`. A handler can forward its correlation id to follow-up dispatches.

## Decisions

### Three channels, one trait pair each

`Command`, `Query` and `Notification` are separate marker traits in `hexeract-core`, each with its own handler trait. A single generic `Request` trait was rejected. The channel decides the cardinality rule and the dispatch semantics, and encoding it in the trait makes a misuse a compile error rather than a runtime surprise. The contracts are detailed in [Mediator CQRS semantics](../concepts/mediator-cqrs.md).

`Query` does not enforce read-only behaviour at the type level. Rust has no way to express that cheaply, so it stays a convention.

### Type erasure behind a `TypeId` registry

Handler traits are generic over the message type, and a trait object cannot carry such a generic. The registry therefore stores `Typed*Handler<M, H>` adapters behind `Erased*Handler` trait objects, keyed by `TypeId::of::<M>()`. The adapter downcasts the payload in and boxes the output out.

The cost is one downcast in each direction per dispatch, which is negligible next to any real handler. In return, the public API stays fully generic, and adding a message type requires nothing beyond its trait implementations.

### Duplicate registration is a build error, not a panic

Registering a second handler for a command or a query records a `MediatorBuildError::DuplicateHandler` inside the builder. The fluent chain stays infallible, and `build()` returns the first recorded error. A panic was rejected because it would abort a test binary or a service at startup with no way to recover or report. An overwrite policy (last one wins) was rejected too: it turns a refactoring mistake into a silent behaviour change.

`MediatorBuildError` is `#[non_exhaustive]`, so new configuration checks can be added in minor versions.

### Explicit registration, with an opt-in cross-check

Handlers are registered by hand on `MediatorBuilder`. The `#[handler]` macro from `hexeract-macros` does not construct handlers. It only records a `HandlerRegistration` through `inventory`, which `MediatorBuilder::verify_handlers` compares with what was actually registered.

Fully automatic discovery was rejected because real handlers carry state (a database pool, a configuration, a client) that cannot be built from metadata collected at link time. The cross-check catches the common mistake, a handler that is declared but never wired, and adds no global construction mechanism. Its limits (matching on `type_name`, a process-global inventory) are documented on the method and in [The `#[handler]` macro](../concepts/handler-macro.md).

### An immutable, cheaply cloned mediator

`build()` consumes the builder and moves the registry into an `Arc`. A `Mediator` cannot be modified after construction, and cloning one costs a reference-count increment. Handlers cannot be registered or removed at runtime. A registry that can change while it is being read would need locking on the hot path, and it would make the startup checks above meaningless.

### Middleware as an onion assembled per dispatch

Middlewares implement `Middleware` from `hexeract-core` and wrap the dispatch in registration order: the first one registered is the outermost layer. A `Next` is assembled per dispatch around a terminal that owns the typed payload. The middleware list itself is shared through `Arc`, so assembling a `Next` costs a few pointer copies and one allocation.

Assembling the chain once at build time was rejected. Each dispatch needs its own terminal holding its own payload, and a per-dispatch chain keeps dispatches from sharing state with one another. If a middleware calls `next.run` twice, the terminal returns an error instead of dispatching again, because the payload has already been taken.

The mediator ships with no middleware by default. `TracingMiddleware` and `TimeoutMiddleware` live in `hexeract-middleware`, so a service that does not use them does not depend on them. See [Middleware pipeline](../concepts/middleware-pipeline.md).

### Concurrent, fail-safe notification fan-out

`publish` builds one future per handler and drives them all with `join_all` on the caller's task. It spawns nothing, which keeps the crate independent of any executor (requirement 6). Sequential dispatch was rejected because one slow handler would delay all the handlers after it. Spawning a task per handler was rejected because it would tie the crate to an executor and require `'static` payloads.

Every handler runs whatever happens to its siblings. Failures are collected into `HexeractError::PublishFailed`, one `NotificationFailure` per failing handler, in registration order. Each entry keeps the handler's typed error and its `source` chain. Execution order between handlers is unspecified. Only the order of the collected failures is deterministic.

A panic in a notification handler, or in a middleware wrapping it, is caught with `catch_unwind` and reported as `HexeractError::HandlerPanicked`, alongside the other failures. Without this, a single panicking handler would unwind through `join_all` and cancel all its siblings, which would break requirement 5. The guarantee does not hold under `panic = "abort"`, and it relies on an `AssertUnwindSafe` assertion. Both limits are documented on `Mediator::publish`.

The notification payload is wrapped once in an `Arc` and shared across handlers, so notification types do not need to implement `Clone`.

### Commands and queries propagate panics

`send` and `query` do not catch panics. With a single handler, there is no sibling to protect, and the caller is in the best position to decide what a panic means. A future executed by the caller's runtime unwinds the way the caller expects, as with any other `async fn`.

### One correlation id per causal chain

Each dispatch receives a fresh `MessageId`. The plain `send`, `query` and `publish` methods mint a new `CorrelationId`. The `*_with_correlation_id` variants take the one the caller already holds, typically `ctx.correlation_id` inside a handler. Inside a fan-out, all handlers share the publish's correlation id, and each one has its own message id. This makes it possible to trace a whole fan-out back to its origin while still telling the handlers apart. See [Correlation ID propagation](../concepts/correlation-id.md).

## Out of scope

- **Cross-process dispatch.** The mediator is in-process only. Messages that cross a process boundary go through the bus (`hexeract-bus`), and replies through request/reply. A bus consumer can hand a decoded message to the mediator, as the `04_bus_mediator` example shows.
- **Durability.** A dispatch that fails is not retried or persisted. Retry with persistence is the role of the outbox and the scheduler.
- **Ordering between notification handlers.** Handlers that depend on each other's side effects should be one handler, or should chain through a command.
- **Streaming responses.** A query returns one `Output`. Streaming is not part of the contract.
- **Runtime registration.** See above: the registry is fixed at build time.
