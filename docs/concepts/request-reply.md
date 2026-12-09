# Request-reply

Hexeract's request-reply pattern layers a synchronous-over-async RPC call on top of the fire-and-forget bus: a caller publishes a typed request and awaits a typed reply, correlated back to it by a freshly minted identifier. This page covers the request registry and its drop-guard, the wire contract two independent processes agree on for a reply envelope, the ways a request can fail, the delivery guarantees, the security model, and the lifecycle of the exclusive reply inbox. For a runnable walk-through of the nominal round trip, the causal chain, a timeout and a remote error between two services, run `cargo run --example 07_request_reply -p hexeract-examples` ([source](../../crates/hexeract-examples/examples/07_request_reply.rs)); it starts RabbitMQ through testcontainers, so it needs a running Docker daemon.

## The pattern

A `Request` is a `Message` that names its own reply type via the associated `Reply: Message`. `RequestClient::request` publishes the request envelope with a fresh correlation id and a `reply_to` inbox name, then awaits the matching reply; `RequestClient::request_with` accepts a `RequestOptions` to override the timeout, the destination, or to join an existing causal chain instead of opening a fresh one for that one call (see [Correlation ID propagation](correlation-id.md#correlation-identity-versus-request-identity)). On the responder side, `RequestHandler<R>` is the typed counterpart to `Handler<M>` (see [Message and envelope](message-envelope.md)): instead of producing a side effect, it returns `R::Reply`. `RepliedHandler` adapts a `RequestHandler<R>` into an `ErasedHandler` a worker can dispatch: it decodes the request, runs the handler, and publishes the typed reply (or an encoded error) back to the caller's `reply_to`, preserving the inbound correlation id. `RabbitMqWorkerBuilder::register_request_handler` wires a `RequestHandler<R>` into a worker exactly the way `register_handler` wires a plain `Handler<M>`.

```mermaid
sequenceDiagram
    autonumber
    participant Client as RequestClient
    participant Reg as RequestRegistry
    participant Broker as RabbitMQ
    participant Worker as RabbitMqWorker
    participant Handler as RequestHandler<R>

    Client->>Client: rid = RequestId::new()
    Client->>Reg: register(rid, expectation) -> PendingReply
    Client->>Broker: publish(reply_to = inbox, x-hexeract-request-id = rid)
    Broker->>Worker: Delivery
    Worker->>Handler: handle(request, ctx)
    Handler-->>Worker: Ok(reply) or Err(error)
    Worker->>Broker: publish(reply_to, status header, x-hexeract-request-id = rid)
    Broker->>Reg: Delivery on inbox
    Reg->>Client: resolve(rid) wakes PendingReply
```

## Request registry and the drop-guard

`RequestRegistry` is the rendezvous point between a waiting caller and an inbound reply. The caller mints the identity, not the registry: `RequestClient` calls `RequestId::new()` and hands the result to `register(request_id, expectation)`, which opens a `tokio::sync::oneshot` channel and returns a `PendingReply`, an RAII guard over that channel. A caller therefore holds the identity before it registers, and the registry refuses an identity it already holds rather than minting a second one. The inbox consumer calls `resolve(envelope, authentication)` to route a delivered reply to its waiting slot by request identity, read from the reserved `x-hexeract-request-id` header; a delivery the registry refuses is logged at `debug` and counted, never raised as an error, and the first *valid* reply for a slot wins. A delivery that fails validation leaves the slot pending, so a flood of forged replies against a known identity cannot retire a call the legitimate responder has not answered yet.

Refused deliveries are observable without reading logs, which is what an operator instruments. `ReplyCountersSnapshot` carries six monotonic totals, reachable from `RequestClientCountersSnapshot::replies`: `undecodable` (no envelope could be reconstructed from the delivery), `orphaned` (absent, unparsable or never-seen identity), `unauthenticated` (the transport refused the delivery before reaching any verdict on its content), `invalid` (identity known, delivery refused by `accepts`), `duplicate` (identity already resolved by a valid reply) and `late` (identity abandoned before the delivery arrived). These paths log at `debug` by design rather than by omission: every one of them is reachable by anyone able to publish into a reply inbox, so a log line per hostile delivery would hand that publisher log amplification. The counters aggregate instead, and `RequestError::Timeout` carries the call's last refusal in its `last_rejection` field, so a caller that timed out because every delivery bearing its identity was refused learns it from the error it already has.

The drop-guard is what makes the registry leak-free. `PendingReply`'s `Drop` implementation removes its slot from the registry on every exit path, whatever gets the caller out: a successful `wait()`, a timeout racing the `wait()` future, a cancellation, or a panic unwinding through the caller. A slot is never left behind for a reply that never arrives, and `RequestRegistry::drain()` (used on connection loss) closes every outstanding channel at once so every waiting caller observes a closed channel immediately instead of waiting out its timeout.

## Wire contract

Requester and responder agree on the reply shape purely through envelope conventions, with no shared connection state:

- The request envelope carries `reply_to` (the inbox queue name), the header `x-hexeract-request-id` (the fresh request identity the caller registered, used to route the reply; mandatory, see [RPC protocol: version rules and coexistence](../architecture/rpc-protocol.md#version-rules-and-coexistence) for what happens when it is absent or unreadable) and `correlation_id` (the causal-chain identifier, unrelated to routing).
- The reply envelope stamps the header `x-hexeract-reply-status` to either `ok` or `error`, and carries the same `correlation_id` as the request.
- On success, the reply payload decodes as `R::Reply` like any other message.
- On failure, the reply's `message_type` is stamped with the sentinel `hexeract.rpc.error` and the payload decodes as `RemoteErrorPayload`, a protocol type deliberately not a `Message`: a remote fault is not a domain message. See [RPC protocol: error payload and categories](../architecture/rpc-protocol.md#error-payload-and-categories) for the payload shape and the closed set of categories.

Both the request and the reply carry the header `x-hexeract-protocol-version`. An unsupported or undecodable version is rejected before decoding, with a categorized error rather than a silent drop. See [RPC protocol: version rules and coexistence](../architecture/rpc-protocol.md#version-rules-and-coexistence) for the exact rules.

A request that reaches `RepliedHandler` without a usable `reply_to` (bypassing `RequestClient`, for example a hand-crafted envelope) is dropped before the handler runs. That covers both an absent `reply_to` and one the reply publisher refuses, the RabbitMQ backend accepting only a server-named `amq.gen-` inbox. Since the handler never runs, there is no handler `Result` to drive the delivery, and this guard publishes nothing at all: `RepliedHandler::handle` logs a warning carrying the request's `correlation_id` and counts the rejection under `ResponderCountersSnapshot::invalid_reply_to` (see [Counters Hexeract exposes directly](../operations/observability.md#counters-hexeract-exposes-directly)), the only traces of the incident anywhere in the system, and returns `Ok(())`. Under the default `AckMode::Manual` the delivery is therefore acked exactly as a successfully answered request would be, and the worker's nack, retry and dead-letter policy is never reached (see [Retry policy](retry-policy.md) and [Ack modes](ack-modes.md)). A real `RequestClient` always stamps `reply_to`, so this path is only reachable from a non-conforming producer. It is not a way to use a `Request` fire-and-forget: a handler reached that way never runs at all. For work that produces a side effect and returns nothing, use a plain `Handler<M>` (see [Message and envelope](message-envelope.md)).

## Deadlines

A caller's effective timeout travels with the request, as an absolute deadline carried on the wire (see [RPC protocol: headers](../architecture/rpc-protocol.md#headers) for the exact wire format). Every request carries one: a responder refuses a request without a deadline, or whose deadline lies beyond the one-hour horizon (`MAX_DEADLINE_HORIZON`), and refuses work whose deadline has already passed rather than running it. A caller whose effective timeout, per-call or default, exceeds the horizon is refused before anything is registered or published, with `RequestError::TimeoutBeyondHorizon`. This keeps the replay window of a captured request bounded, since replay is not detected.

A deadline is **not** remote cancellation. A handler already running when its deadline passes is never interrupted from the outside. The guard acts at two points instead: it stops a request from being dispatched in the first place when its deadline has already passed on arrival, and, separately, it suppresses the reply of a request whose deadline passed while the handler was still running rather than publishing it. In that second case the handler has already done its work and the request is acked as usual; only the reply, which nothing is left waiting for, is dropped. The counter `reply_dropped_after_deadline` (see [Counters Hexeract exposes directly](../operations/observability.md#counters-hexeract-exposes-directly)) is the only trace of that case anywhere in the system. A handler doing long or segmented work is expected to consult its own remaining time, through `RequestContext::remaining`, and stop early when it chooses to.

An expired request is dropped silently, with no reply published: its caller has already failed locally on its own timeout, so there is nothing to gain from answering it, and no reply could reach a caller no longer waiting.

Caller and responder clocks are expected to be synchronized within one second; that tolerance is what absorbs ordinary drift between two independent machines. Sustained drift beyond it shows up in the responder's `expired_deadline` counter (see [Counters Hexeract exposes directly](../operations/observability.md#counters-hexeract-exposes-directly)), which is the operational signal to fix the clocks rather than to widen the tolerance.

That same one-second tolerance is why `RequestContext::remaining` is optimistic by up to one second: the tolerance is applied once, when the deadline is anchored on arrival, and is therefore already baked into the value every later read of `remaining` returns for the life of the call. A handler that must not overrun its caller's real deadline should keep its own margin rather than treat `remaining` as exact.

## Business rejection versus protocol failure

An expected domain outcome, an unknown account, a frozen one, an empty search result, is not a failure of the request-reply protocol: it is a value the responder always knows how to produce and the caller always knows how to handle. It belongs in `Request::Reply`, encoded as an ordinary successful reply, never on the protocol's error channel.

```rust
#[derive(Debug, Serialize, Deserialize)]
enum GetBalanceReply {
    Found { cents: u64 },
    UnknownAccount { account_id: Uuid },
    Frozen { since: String },
}

impl Request for GetBalance {
    type Reply = GetBalanceReply;
}
```

The rule: a business rejection is a return value, carried like any other reply. The protocol's error channel is reserved for a fault the caller cannot resolve by matching on a value: the handler failed, the request could not be decoded, or the announced protocol version is unsupported. See [RPC protocol](../architecture/rpc-protocol.md) for the full contract, including the error payload shape and the version rules.

## Declaring the responder queue

`RabbitMqTransport::publish_envelope` publishes every request `mandatory` and awaits the publisher confirm, so a request published to a routing key with no bound queue is returned by the broker as NO_ROUTE and surfaces immediately as `RequestError::Transport(BusError::Unroutable)`, never as a hang: a misconfigured responder fails the caller's very first request outright instead of leaving it to wait out its timeout.

For that fast failure to be useful, the responder side must declare and bind, out-of-band, a queue named exactly the request's `Request::DESTINATION` (which defaults to `MESSAGE_TYPE`): `RequestClient` publishes to that routing key, and the default exchange routes a message to the queue of the same name. See [RPC protocol: addressing a request](../architecture/rpc-protocol.md#addressing-a-request) for when to override `DESTINATION`. `RabbitMqWorkerBuilder` does not auto-declare the queue it consumes from by default, no more than it does for a plain `Handler<M>`: at startup the worker declares only its own retry (`<queue>.retry`) and dead-letter queues, never the queue passed to `.queue(...)`. The request queue's topology, like any other queue the worker consumes from, is declared out-of-band before the worker starts (see [Worker](worker.md)).

A deployment that wants the worker to own its queue can opt in with `RabbitMqWorkerBuilder::declare_queue()`, which declares the consumed queue (durable, not exclusive, not auto-delete) at startup, before consuming. Nothing changes without that call, and the rule above stays the default. The opt-in imposes those arguments: a queue that already exists with others (a TTL, a quorum type) makes `run` fail with the broker's `PRECONDITION_FAILED`, surfaced as a `BusError`, so an operator who chose the arguments should keep declaring the queue and leave `declare_queue()` off.

This is a deliberate asymmetry with the reply inbox described below: the inbox is exclusive to one connection, so only the client that owns that connection can declare it, and it does so on every reconnect. The request queue, by contrast, is shared: any number of client processes publish to it and any number of worker instances may consume from it, so it is owned by whoever operates the responder, not minted by the framework.

## Failure modes

`RequestError` has ten variants, all reachable from `RequestClient::request` and `RequestClient::request_with`. It is `#[non_exhaustive]`, so a `match` written outside this crate needs a catch-all arm and the compiler will not point out a variant added later: the first three below are local to the caller's own client and are the ones most easily mistaken for one another.

- **`Timeout { elapsed, last_rejection, rejected_deliveries }`**: publication and reply waiting did not both complete within one end-to-end local deadline. Time spent acquiring a transport resource, publishing and awaiting broker confirmation reduces the budget left for the reply; publication never receives a separate unbounded phase. The `PendingReply` is dropped with the timed-out request future, so the slot is cleaned up immediately rather than lingering until a reply eventually shows up. An expiry racing broker acceptance is necessarily ambiguous: cancelling the transport future does not prove the broker rejected the request, so the responder may still act and an automatic retry can duplicate execution. The variant is a struct with those three fields and is not itself `#[non_exhaustive]`, so a pattern that destructures it names all three or ends in `..`.
- **`TimeoutBeyondHorizon { timeout, horizon }`**: the call's timeout exceeds the deadline horizon a responder enforces. Nothing was registered or published, so no responder can have acted; lower the timeout to `MAX_DEADLINE_HORIZON` or less.
- **`AtCapacity`**: the client already holds `max_in_flight` calls, and this one was refused outright rather than queued behind a free slot. Back-pressure is reported as an immediate failure precisely so it stays distinguishable from a slow responder: a saturated client and a slow remote look identical under a timeout, yet they are relieved at opposite ends. Retrying at once cannot succeed, since nothing has been released in the meantime.
- **`Closed`**: `close()` was called on the client, either while this call was pending or before it started. Unlike the two above, this one is not a symptom of load: it says the client will never serve another call, so the right response is to stop issuing them, not to retry.
- **`PublicationUnknown`**: shutdown began after the request had been admitted for publication. The transport reported that it accepted the envelope, but the client closed before any reply could establish the outcome. This is the one variant that resolves to neither success nor failure: the responder may have acted, so an automatic retry can duplicate side effects, and a caller that must not duplicate them has to reconcile on the responder's side instead.
- **`Remote { error_type, request_id }`**: the responder's `RequestHandler` returned an error, decoded from a `RemoteErrorPayload` reply. The category is deliberately coarse and carries no detail; the full trace lives on the responder side, indexed by `request_id`.
- **`Protocol(ProtocolViolation)`**: the call cannot be carried out within the protocol's rules. There are five causes. Three concern the reply: a required header is missing or unparsable (`MissingHeader`), the announced protocol version is not implemented by this crate (`UnsupportedVersion`), or the reply's `message_type` does not match what was expected for this call (`UnexpectedReplyType`). One concerns the request instead: `IdentityCollision` means the identity minted for this call was already registered, so registration failed and nothing was published at all. It is the one cause of this error that is safe to retry, and the only one that says the responder never saw the call. The fifth, `IdentityMismatch`, says an error payload names an identity other than the one on the validated header. It is unreachable through the registry, which refuses such a delivery at its acceptance gate and leaves the slot pending; it exists because decoding revalidates the protocol version and the reply status the gate has already checked, and accepting an envelope known to be inconsistent would contradict that defence in depth. A `match` on this enum still has to account for it.
- **`Encode(BusError)`**: the outbound request could not be serialized. This is guaranteed to happen before `Transport::publish_envelope` is called: nothing was published and the responder cannot have acted on the request. The source chain preserves the serialization error, while the top-level message does not expose its details.
- **`Transport(BusError)`**: the request could not be published, or the reply channel was lost, most notably when the reply inbox's connection drops and the supervisor drains the registry so every in-flight `PendingReply` fails fast instead of waiting out its timeout.
- **`Decode(BusError)`**: a received reply's payload could not be decoded into `R::Reply` (or `RemoteErrorPayload` for an error reply). The request was necessarily published before that reply could exist, so the responder may already have acted; an automatic retry must account for duplicate execution.

## Delivery guarantees

Request-reply is a distributed call, not a local function call, and it keeps
the bus's at-least-once contract on the responder side. The full list is in
[RPC protocol: guarantees](../architecture/rpc-protocol.md#guarantees); what
an application must design around is this:

- **The request is acked only after its reply is confirmed.** Under the default
  `AckMode::Manual`, the worker acks a request once the reply publish has been
  confirmed by the broker. A crash in between redelivers the request, so the
  handler runs again. Under `AckMode::AckOnReceive` the request is acked before
  the handler runs and a crash loses it instead.
- **Handlers must be idempotent.** The same logical call can reach a
  `RequestHandler` more than once: after such a redelivery, or when a caller
  retries a call that ended in `Timeout`, `PublicationUnknown`, `Remote`,
  `Decode`, or `Transport` once the request was published (the reply channel
  was lost while the call waited). The framework does not deduplicate.
- **No exactly-once, no persistent deduplication.** v0.7 does not remember which
  requests it has already served. Persistent consumer-side deduplication and
  replay resistance belong to the Inbox planned for v0.8.0
  ([#447](https://github.com/nubster-opensources/hexeract/issues/447)); until
  then, a handler keyed on `ctx.request_id` or on a business key is the only
  dedup there is.
- **The first valid reply wins.** Duplicates and late replies are counted and
  dropped, never raised. A delivery that fails validation leaves the slot open
  for the legitimate reply.
- **No remote cancellation.** A caller that gives up only frees its own slot;
  the handler runs to completion and its reply is dropped and counted (as
  `late`, or `orphaned` once the identity has left the bounded memory of
  retired calls).

## Security and trust boundaries

Request-reply crosses a broker, so it inherits every party that can touch the
broker. The controls below are layered: each one closes a different gap, and
none replaces another.

| Threat | Control | Where it is configured |
| --- | --- | --- |
| Eavesdropping or tampering on the network | TLS. A cleartext `amqp://` URI to a host outside loopback is refused before any socket opens. | `amqps://` URI; [migration guide](../operations/migration-v0.6-v0.7.md#rabbitmq-plaintext-transport) |
| An unknown process connecting to the broker | Broker credentials, optionally a client certificate (mTLS) against a private CA. | `RabbitMqConnectionConfig`; [TLS with a private CA or mTLS](../reference/hexeract-bus-rabbitmq.md#tls-with-a-private-ca-or-mtls) |
| A legitimate broker user reaching another service's queues | Least-privilege permissions and one vhost per trust boundary. | Broker ACLs; [least-privilege topology](../architecture/rpc-protocol.md#least-privilege-topology) |
| A forged request, or a forged reply racing the real one | Envelope signatures on both legs. A verifying consumer refuses an envelope whose issuer key is unknown, whose signature does not match, whose audience it does not accept, or whose signed destination differs from the queue it arrived on. The signature covers the payload, the identifiers, the message type, the optional `reply_to`, the timestamp (to the second) and every header, deadline included. | Requests: `RabbitMqRequestClientConfig::with_outbound_envelope_security`, verified by `RabbitMqWorkerBuilder::envelope_security`. Replies: signed with the responder transport's security, verified by `RabbitMqRequestClientConfig::with_envelope_security`. See [Envelope security](envelope-security.md) and [envelope signing and verification](../reference/hexeract-bus-rabbitmq.md#envelope-signing-and-verification). |
| A reply steered to an arbitrary queue | The reply publisher only publishes to the default exchange and only to a server-named `amq.gen-` inbox. | Built in |
| Oversized or hostile metadata | Bounded AMQP metadata and the reserved `x-hexeract-*` namespace. | [Metadata limits](../reference/hexeract-bus-rabbitmq.md#metadata-limits) |

What a verifying side learns is exposed: a responder reads the signer of the
request in `ctx.handler.authentication`, a caller reads the signer of the reply
through `request_authenticated`.

Without envelope security, the request identity is the only thing tying a reply
to its call, and it is **not an authorization boundary**: any principal allowed
to publish through the default exchange can answer a call whose identity it can
observe or guess. Validation stops such a reply from ending a call it does not
match, not from being forged.

What these controls do **not** cover, even all enabled:

- **A malicious or compromised broker** still reads every payload, since
  envelopes are signed, not encrypted. It can also drop, delay, duplicate or
  replay messages. It cannot forge or alter a signed envelope, or reroute one
  to another queue, without the verifying side refusing it.
- **Replay of an authentic envelope** is not detected: a captured signed
  request verifies again for as long as its key is trusted, bounded only by its
  deadline. Replay resistance comes with the v0.8 Inbox.
- **A compromised responder** that holds a valid signing key can sign any
  reply. A signature proves which key signed, not that the signer behaved.

## The reply inbox lifecycle

`connect_request_client` assembles a `RequestClient` backed by two independent RabbitMQ connections: an auto-recovering publisher connection for outgoing requests, and a separate, supervised connection dedicated to the reply inbox. The two must stay separate: lapin's native auto-recovery on the publisher side would keep a stale consumer stream alive across a broker drop and mask the outage from the supervisor that owns the inbox's lifecycle.

The inbox itself is exclusive, auto-delete and server-named: it dies with the connection that declared it. On reconnect there is no way to resume consuming the old inbox, so the supervisor mints a fresh name over the new connection and publishes it as `ReplyInboxState`, the public `#[non_exhaustive]` enum `RequestClient` reads on every request: `Ready(name)` while an inbox is consumable, `Reconnecting` while none is. Concretely, on a broker drop:

1. `run_reply_inbox` returns `Err` (a `BusError::Connection`, always retryable).
2. The supervisor marks the inbox `ReplyInboxState::Reconnecting`, **then** calls `RequestRegistry::drain()`. That order is the point, not an implementation detail: marking first is what makes a call registering after the drain observe `Reconnecting` rather than a stale `Ready`, and a call that observed a stale `Ready` would wait out its full timeout against an inbox that no longer exists.
3. Every request already in flight against the dead inbox observes `RequestError::Transport` immediately instead of waiting out its timeout.
4. The supervisor reconnects, declares a fresh exclusive inbox (a new name), and publishes it as `ReplyInboxState::Ready`.
5. `run_reply_inbox` resumes on the new inbox.

A call issued inside that window fails before publishing anything. `RequestClient` reads the inbox state before it builds the envelope, and `Reconnecting` returns `RequestError::Transport` straight away, with its transport cause noted as a reconnecting reply inbox. Nothing reaches the broker, so the responder cannot have seen the call: it is one of the failures that is safe to retry once the inbox is `Ready` again.

## Out of scope

Request-reply is strictly one request, one reply: there is no streaming or multi-reply variant. A responder that needs to send more than one message back to a caller is a different pattern, one `RequestHandler` and `RepliedHandler` do not support.

Also out of scope in this version:

- **Fan-out of replies.** A request reaches one responder queue and the first valid reply settles the call; gathering answers from several responders is not supported.
- **RabbitMQ Direct Reply-To.** The client uses its own exclusive, server-named inbox instead (see [Reply queue design](../reference/hexeract-bus-rabbitmq.md#reply-queue-design)). Direct Reply-To is not available as a default nor as an option.
- **Remote cancellation.** See [Delivery guarantees](#delivery-guarantees).

## Where to read next

- [Correlation ID propagation](correlation-id.md)
- [Message and envelope](message-envelope.md)
- [`hexeract-bus` API reference](../reference/hexeract-bus.md)
- [`hexeract-bus-rabbitmq` API reference](../reference/hexeract-bus-rabbitmq.md)
