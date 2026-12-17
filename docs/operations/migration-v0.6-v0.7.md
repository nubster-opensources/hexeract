# Migration v0.6 to v0.7

This guide starts from the published `0.6.0`. Where the changelog lists a
change on a surface that never shipped in a tagged release, the section says so:
it matters only to code that tracked the development branch.

## Toolchain and dependencies

**MSRV 1.88 to 1.94.** The minimum supported Rust version moved from 1.88
(`0.6.0`) to 1.94. Update `rustc` locally and in CI before bumping the
`hexeract` dependencies, otherwise the build stops at the `rust-version` check.

**`sqlx` 0.8 to 0.9.** The `hexeract-outbox-sql` and `hexeract-scheduler-sql`
crates (and the `outbox-sql-*` and `scheduler-sql-*` features of the `hexeract` facade) take
and expose `sqlx` types: pools, connection options, transactions. An
application that builds those values must depend on `sqlx = "0.9"`; staying on
0.8 makes two copies of the types coexist and the pool you pass no longer
matches. The workspace TLS feature is `tls-rustls-ring-native-roots`
(operating system trust store); see [Scheduler admin commands now enforce
TLS](#scheduler-admin-commands-now-enforce-tls). Also read [MySQL with a
password now requires TLS](#mysql-with-a-password-now-requires-tls).

**`ed25519-dalek` 3.** Envelope signing is new in 0.7 and is built on
`ed25519-dalek` 3 (`0.6.0` had no Ed25519 dependency). There is nothing to
migrate from 0.6; an application that builds a `VerificationKey` from a
`VerifyingKey` (`TryFrom<VerifyingKey>`, which refuses small-order and
mixed-order keys) must use `ed25519-dalek` 3. Signatures are unchanged on the
wire.

**`lapin` 4.13.** See the IPv6 note in the next section.

## Custom `OutboxStore` implementations

This breaks any application that implements `OutboxStore` itself. The built-in
PostgreSQL, MySQL and SQLite stores are already updated. Settling an envelope is
now fenced on the attempt number its claim wrote, so a worker that lost its
lease can no longer overwrite, or dead-letter, an envelope a newer owner holds
or has already delivered.

```rust,ignore
// Before (0.6)
async fn mark_delivered<'a>(
    &self,
    tx: &mut Self::Tx<'a>,
    event_id: Uuid,
) -> Result<(), OutboxError>;

async fn claim<'a>(
    &self,
    _tx: &mut Self::Tx<'a>,
    _event_ids: &[Uuid],
    _lease_for: Duration,
) -> Result<(), OutboxError>;

// After (0.7)
async fn mark_delivered<'a>(
    &self,
    tx: &mut Self::Tx<'a>,
    event_id: Uuid,
    claimed_attempt: u32,
) -> Result<bool, OutboxError>;

async fn claim<'a>(
    &self,
    _tx: &mut Self::Tx<'a>,
    claims: &[(Uuid, u32)],
    _lease_for: Duration,
) -> Result<Vec<Uuid>, OutboxError>;
```

- `mark_delivered`, `mark_failed` and `mark_dead_lettered` take a trailing
  `claimed_attempt: u32` (the `OutboxEnvelope::attempts + 1` that the claim
  wrote) and return `Result<bool, OutboxError>`. `false` means no row matched
  because the lease was lost; it is not an error.
- `claim` receives each candidate paired with the `attempts` value it was polled
  at, and returns the `Vec<Uuid>` it actually obtained.
- `poll`, `acquire`, `begin` and `commit` are unchanged, and so are
  `OutboxPublisher` and the worker's public surface.

A backend that takes no lease ignores `claimed_attempt` and returns `Ok(true)`
(the default `mark_dead_lettered` already does), and keeps the default `claim`,
which returns every candidate. A backend that does take a lease applies each
settlement only while the stored attempt counter still equals `claimed_attempt`
and the envelope is not already delivered, and reports the outcome from the
affected-row count. A caller that invokes the trait directly adds the argument
and reads the returned boolean.

The SQLite store no longer requires a single worker per database: its claim is
conditional on the polled `attempts` value, so the "one worker per SQLite
database" rule is lifted. SQLite remains single-writer.

## `HandlerContext` is `#[non_exhaustive]`

`HandlerContext` gained an `authentication` field (what the handler learns about
the publisher of the message), so a struct literal built outside `hexeract-core`
no longer compiles. This mostly affects unit tests that fabricate a context.

```rust,ignore
// Before (0.6)
let ctx = HandlerContext {
    message_id,
    correlation_id,
    cancellation: CancellationToken::new(),
    span: tracing::Span::none(),
};

// After (0.7)
let ctx = HandlerContext::new(message_id, correlation_id)
    .with_cancellation(CancellationToken::new())
    .with_span(tracing::Span::none());
```

`with_authentication(PublisherAuthentication)` sets the new field, which
`HandlerContext::new` defaults to `NotEnforced`. An exhaustive destructuring
pattern needs a trailing `..`.

## Retry counting header

The RabbitMQ worker now counts retries with a header it owns,
`x-hexeract-retry-attempt` (`worker::RETRY_ATTEMPT_HEADER`), read back as the
larger of that header and the broker `x-death` count. RabbitMQ 4.x no longer
interprets an `x-death` header a client republishes, so without this a handler
that always failed was retried without end. A message replayed from a
dead-letter queue keeps the header; remove it to give the message a fresh retry
budget. No queue changes its arguments or type.

## New in 0.7: request and reply

Request and reply over the bus (`Request`, `RequestClient`, `RequestHandler`,
`connect_request_client`, `register_request_handler`) is new in 0.7 and absent
from `0.6.0`, so there is nothing to migrate. Read
[Request and reply](../concepts/request-reply.md) and, for the trust model,
[Security and trust boundaries](../concepts/request-reply.md#security-and-trust-boundaries).

One rule is worth knowing before the first deployment: **the deadline is
mandatory.** Every request carries an `x-hexeract-deadline` header, and a
responder refuses one without it (a `Malformed` error reply, handler never run).
The longest deadline a responder accepts is `MAX_DEADLINE_HORIZON` (1 hour):

- a per-call timeout above it fails with `RequestError::TimeoutBeyondHorizon`,
  before anything is registered or published;
- `connect_request_client` refuses a `default_timeout` above it at connection
  time with a permanent `BusError::Connection`, before any socket opens;
- a request without a valid `x-hexeract-request-id` is dropped without running
  the handler and without any reply.

Keep caller and responder clocks synchronized (NTP) within one second: the
deadline travels as a wall-clock instant.

## RabbitMQ plaintext transport

RabbitMQ connections now require `amqps://` outside local development. Plain
`amqp://` remains available without extra configuration only for `localhost`,
`127.0.0.0/8`, and `::1`; the decision does not resolve DNS names.

The host is read with `lapin`'s own URI parser, the one that opens the
connection, so the check always covers the host actually dialled rather than
the raw URI text. Two consequences are worth knowing:

- An empty authority means loopback. `amqp://` and `amqp:///%2f` are valid
  AMQP URIs for `localhost:5672` and stay accepted.
- A bracketed IPv6 literal is dialled as written. `amqp://[::1]:5672` is
  loopback and stays accepted; `amqp://[2001:db8::1]:5672` is a remote host
  and is refused in cleartext. Hexeract requires `lapin` 4.13 or later:
  earlier versions discarded the literal and dialled `localhost` instead.

Change production broker URLs to `amqps://` and use
`RabbitMqConnectionConfig::with_tls_config` when the broker uses a private CA
or mutual TLS.

For a deliberately remote development broker that cannot offer TLS, opt in at
the construction site:

```rust,no_run
use hexeract_bus_rabbitmq::{
    RabbitMqConnectionConfig, RabbitMqTransport, RabbitMqTransportConfig,
};

# async fn connect() -> Result<(), hexeract_bus::BusError> {
let config = RabbitMqTransportConfig::default().with_connection_config(
    RabbitMqConnectionConfig::default().allow_insecure_plaintext_transport(),
);
let transport = RabbitMqTransport::new_with_config("amqp://dev-broker:5672", &config).await?;
# drop(transport);
# Ok(())
# }
```

This opt-in sends credentials and messages in cleartext. Do not use it in
production.

## `hexeract bus` commands

`hexeract bus declare`, `peek` and `purge` follow the same rule: a plain
`amqp://` connection string is refused for any host outside loopback. Each
command takes `--insecure-plaintext` to override the refusal for one
invocation, and prints a warning on stderr when it does.

```shell
hexeract bus peek --conn amqps://broker.internal:5671 --queue orders
hexeract bus peek --conn amqp://broker.internal:5672 --queue orders --insecure-plaintext
```

The flag is deliberately per-invocation rather than an environment variable:
it stays visible in the shell history and in the runbook that carries it.

## Renamed opt-out

`RabbitMqConnectionConfig::allow_plaintext_transport` is now
`allow_insecure_plaintext_transport`. The old name never shipped in a tagged
release, so only code tracking the development branch is affected; the
behaviour is unchanged apart from also covering the loopback restriction.

## Reserved `x-hexeract-*` headers

The whole `x-hexeract-*` prefix is now reserved for framework protocol
metadata, in every ASCII case variant. An application header using it is
refused with `BusError::ReservedHeaderNamespace` rather than published:

```text
before: headers.insert("x-hexeract-tenant".into(), tenant);  // published
after:  headers.insert("x-hexeract-tenant".into(), tenant);  // ReservedHeaderNamespace
```

**What to do:** rename any application header carrying that prefix, for example
to `x-acme-tenant` or a plain `tenant`. Grep your services for `x-hexeract`
before upgrading; the failure is loud at publish time, not silent, but it is a
publish failure.

On the consume side, a reserved key is accepted from the wire only in its
canonical lowercase spelling. A producer sending `X-Hexeract-Request-Id`
now has its delivery refused as invalid metadata instead of having it treated
as a protocol field.

## Bounded AMQP metadata

Metadata is now bounded in both directions, defaulting to 64 headers, 128 key
bytes, 8 KiB per value and 32 KiB in total across application *and* framework
headers. A payload under `max_payload_bytes` could previously carry an
unbounded field table; that gap is closed.

**What to do:** count the headers your deployment actually sends before
upgrading. The defaults leave ample room for trace context, tenancy metadata,
the RPC wire fields and a normal `x-death` history, but a service that
propagates a large baggage header may sit above them. Raise the bound
explicitly where needed:

```rust,ignore
let worker = RabbitMqWorkerBuilder::new(connection)
    .queue("orders.work")
    .metadata_limits(AmqpMetadataLimits {
        max_total_bytes: 64 * 1024,
        ..AmqpMetadataLimits::default()
    })
    .build()?;
```

Set the same value on the publisher and the request client, otherwise the
lowest-configured path is not the one that applies. A delivery above the bound
never reaches a handler: the worker routes it through its existing poison path,
and its dead-letter copy is republished with an empty field table, so any
downstream consumer that routes on a header must tolerate its absence.

## Envelope authenticity on the RabbitMQ transport

Signing and verification are now wired into the transport. Nothing changes for
a deployment that configures neither: publishing stays unsigned, delivery stays
unverified, and the worker keeps minting a fresh `message_id`, `correlation_id`
or `published_at` when a producer omits one.

Enabling it changes three things you must plan for.

**Header budget.** The six signature headers travel on the same AMQP field
table as your own and count against the same bounds, so an application's
header budget drops from 64 to 58 while a signature is attached. Count what
your services actually send before turning signing on, or raise
`AmqpMetadataLimits::max_headers` accordingly.

**Required wire fields.** A signed envelope must carry `message_id`,
`correlation_id` and `timestamp`. The signature covers them, so the worker can
no longer mint a replacement for an absent one: doing so would invalidate every
signature it touched. Under a verifying worker, an absent field is a rejection.
A producer that publishes through this crate always sets all three; a foreign
producer may not.

**Order of rollout.** Verification is what breaks a deployment, not signing.
Roll out in two steps, never one:

```rust,ignore
// Step 1: every publisher signs. Consumers still accept everything.
let transport = RabbitMqTransport::new_with_config(
    "amqps://broker.internal",
    &RabbitMqTransportConfig::default().with_outbound_envelope_security(Arc::clone(&outbound)),
)
.await?;

// Step 2, once every producer is signing: consumers start verifying.
// The configuration names the audience this consumer accepts; it cannot be
// built without one. Add `.with_policy(VerificationPolicy::AllowInsecureUnauthenticatedEnvelopes)`
// for the transition described below.
let keys: Arc<dyn VerificationKeySource> = Arc::new(
    StaticKeySource::builder()
        .with_verification_key(Issuer::new("billing-service")?, KeyId::new("2026-09")?, billing_key)
        .build(),
);
let config = EnvelopeSecurityConfig::new(Audience::new("orders-service")?);
let inbound = Arc::new(InboundEnvelopeSecurity::new(keys, config));

let worker = RabbitMqWorkerBuilder::new(connection)
    .queue("orders.work")
    .envelope_security(Arc::clone(&inbound))
    .max_attempts(1)
    .build()?;
```

Between the two steps, a worker configured with
`VerificationPolicy::AllowInsecureUnauthenticatedEnvelopes` accepts an envelope
carrying **no** signature while still rejecting one whose signature is present
and wrong. That is the migration setting, and it is deliberately not a way to
ignore a bad signature.

**What a rejection does.** A rejected delivery is never requeued. Its
dead-letter copy is republished with an empty field table, so a downstream
consumer that routes on a header must tolerate its absence, and without the
AMQP `user-id` property, which the broker validates against the republishing
connection rather than treating as descriptive metadata.

**What this does not give you.** The payload is not encrypted: a hostile broker
still reads every message. Replaying an authentic, unmodified message is not
prevented. A handler learns who signed the message it received through
`HandlerContext::authentication`, but nothing acts on that identity for it:
envelope security decides what reaches a handler, and authorizing what a given
signer may ask for remains the handler's job.

## Scheduler admin commands now enforce TLS

`hexeract scheduler list`, `inspect`, `dead-letter list` and `dead-letter
replay` used to open their PostgreSQL and MySQL pools through `sqlx` with no
transport policy of their own: an omitted `sslmode`/`ssl-mode`, or an explicit
`prefer`/`require` (`preferred`/`required` for MySQL), let the driver try TLS
and silently fall back to a cleartext session if the server declined it.

Every scheduler admin connection now raises an unspecified, `prefer` or
`require` mode to the strongest verification level the driver offers:
`sslmode=verify-full` on PostgreSQL, `ssl-mode=verify_identity` on MySQL.
Both verify the server
certificate against a trusted authority and check that the certificate
matches the host being dialled; the connection attempt fails outright rather
than downgrading if the server cannot present one.

**The only opt-out is an explicit `disable`.** Set `sslmode=disable`
(PostgreSQL) or `ssl-mode=disabled` (MySQL) in the connection string, or
`PGSSLMODE=disable` in the environment for PostgreSQL, to keep connecting in
cleartext. The CLI logs a warning naming the redacted target whenever this
opt-out is taken. There is no other way to disable the policy: unlike the
previous behaviour, a value merely containing the text `disable` inside a
password or an unrelated parameter is never mistaken for the setting.

**`verify-ca` is respected, not raised.** An explicit `sslmode=verify-ca` or
`ssl-mode=verify_ca` is kept exactly as configured. It already verifies the
certificate chain against a trusted authority; it just does not also check
that the certificate's name matches the host, which is a deliberate choice
for a deployment that reaches its database by IP address or through a tunnel.
Raising it to the `verify-full`/`verify-identity` level would break that
setup for no additional guarantee it asked for.

**The trust store is now the operating system's.** The workspace's `sqlx`
feature moved from `tls-rustls-ring` (a Mozilla certificate bundle baked into
the binary) to `tls-rustls-ring-native-roots`, so the scheduler commands
trust the same certificate authorities as `outbox apply`/`outbox check`
instead of a second, disjoint set. A database certificate issued by an
internal or enterprise CA that is installed in the operating system's trust
store is now accepted, where it previously was not.

The consequence runs the other way too: on a machine whose system trust
store is empty (a minimal container image without a `ca-certificates`
package is the common case), a connection to a database with a public,
well-known certificate now fails where it previously succeeded against the
baked-in bundle. Install `ca-certificates` (or your platform's equivalent) in
any image that runs `hexeract scheduler` commands against a TLS-protected
database.

**What to do if a scheduler command that used to work now fails to
connect.** Either add the database's certificate authority to the machine's
trust store, or, if the connection is genuinely local or already tunnelled,
opt out in full knowledge of the trade-off with `sslmode=disable` /
`ssl-mode=disabled`.

## RabbitMQ public surface settled on one configuration style

Every setting of the `hexeract-bus-rabbitmq` constructors is now a `with_*`
method on a config value, and each type has exactly two constructors: `x(uri)`
with the defaults, and `x_with_config(uri, config)`. The stacked constructors
and the separate `RabbitMqRequestClientConfigBuilder` are gone. Nothing of this
shipped in a tagged release, so only code tracking the development branch is
affected.

| Before | After |
| --- | --- |
| `RabbitMqConnection::connect_with_retry(uri, n, delay)` | `connect_with_config(uri, &RabbitMqConnectionConfig::default().with_retry_attempts(n).with_retry_base_delay(delay))` |
| `RabbitMqConnection::connect_with_retry_with_config(uri, n, delay, &config)` | `connect_with_config(uri, &config.with_retry_attempts(n).with_retry_base_delay(delay))` |
| `connect(uri)` (one attempt) | `connect(uri)` now retries; `with_retry_attempts(1)` keeps a single attempt |
| `RabbitMqTransport::with_exchange(uri, x)` | `new_with_config(uri, &RabbitMqTransportConfig::default().with_exchange(x))` |
| `RabbitMqTransport::with_exchange_with_config(uri, x, &conn)` | `new_with_config(uri, &RabbitMqTransportConfig::default().with_connection_config(conn).with_exchange(x))` |
| `RabbitMqTransport::new_with_config(uri, &conn)` | `new_with_config(uri, &RabbitMqTransportConfig::default().with_connection_config(conn))` |
| `RabbitMqTransport::new_with_transport_config(uri, &config)` | `new_with_config(uri, &config)` |
| `transport.fire_and_forget()` | `RabbitMqTransportConfig::default().fire_and_forget()` |
| `transport.with_metadata_limits(limits)` | `RabbitMqTransportConfig::default().with_metadata_limits(limits)` |
| `transport.with_outbound_envelope_security(security)` | `RabbitMqTransportConfig::default().with_outbound_envelope_security(security)` |
| `RabbitMqTransport::from_connection(connection, size)` | Removed from the public surface; open the transport with `new_with_config` |
| `RabbitMqRequestClientConfigBuilder::new().max_in_flight(n).build()` | `RabbitMqRequestClientConfig::default().with_max_in_flight(n)` |
| `RabbitMqRequestClientConfigBuilder` `.connection_config(..)`, `.metadata_limits(..)`, `.envelope_security(..)`, `.outbound_envelope_security(..)` | The same names prefixed with `with_` on `RabbitMqRequestClientConfig` |
| Reading or assigning `config.max_in_flight`, `config.connection_config`, `config.metadata_limits`, `config.envelope_security` or `config.outbound_envelope_security` on a `RabbitMqRequestClientConfig` | The fields are private and the type is no longer `#[non_exhaustive]`: set them through the matching `with_*` method, and keep the value you set if you need it again, since the config exposes no getter |
| `RabbitMqWorkerConfig` | No longer public; keep setting the same values through `RabbitMqWorkerBuilder` |

**Retry is on by default.** `RabbitMqConnection::connect` used to make one
attempt and now makes up to five, waiting 250 ms, 500 ms, 1 s and 2 s between
them, as `RabbitMqTransport::new` always did. A permanent failure (refused
credentials, a rejected certificate, a cleartext transport that is refused)
still stops at the first attempt. A caller that wants the old behaviour writes
`RabbitMqConnectionConfig::default().with_retry_attempts(1)`.

**Worker queue declaration is opt-in.** `RabbitMqWorkerBuilder::declare_queue()`
makes the worker declare the queue it consumes (durable, not exclusive, not
auto-delete) when it starts. Without that call nothing changes, and the queue
stays the operator's. Against an existing queue declared with other arguments,
`run` fails with a `BusError` carrying the broker's `PRECONDITION_FAILED`.

## Worker shutdown, handler cancellation and timeout grace

Four changes harden the runtime. Each is observable, and each has a one-line migration.

- `max_buffered(0)` is refused. `RabbitMqWorkerBuilder::build` returns `BusError::Internal` when the bound is zero, instead of silently treating it as "no bound". Remove the call to get an unbounded `no_ack` consumer.
- `RabbitMqWorker::run` can return the new `BusError::ShutdownDrainTimedOut { abandoned, grace }`. When the token is cancelled, `run` waits for the in-flight `no_ack` handlers for the grace period (30 seconds by default, `RabbitMqWorkerBuilder::shutdown_grace` to change it), aborts the ones still running, and reports how many it aborted. It used to return `Ok(())` and leave them running. A supervisor that restarts on any error must first test `cancel.is_cancelled()`, as the example in the `run` documentation does. When `run` exits on a lost connection it now drains the in-flight handlers for the same grace period before returning the connection error.
- `ctx.cancellation` inside a worker handler now fires at shutdown. It used to be a fresh token unrelated to the worker's. A handler that selects on it exits earlier, and under `AckMode::Manual` its delivery goes through the retry path.
- `TimeoutMiddleware` cancels the handler, then keeps polling it for a grace period (1 second by default) before dropping it, so a handler that selects on `ctx.cancellation` actually observes the timeout. It returns `HexeractError::Timeout` either way. `TimeoutMiddleware::with_grace(Duration::ZERO)` restores the previous drop timing, with cancellation fired first.

The publish path also frees its pooled channel before it awaits the broker confirm, so concurrent publications now share the channel pool instead of queueing behind one confirm each.

## MySQL with a password now requires TLS

Moving to `sqlx` 0.9 drops the `rsa` crate from the MySQL driver. Hexeract does
not enable `sqlx`'s `mysql-rsa` feature, because `rsa` carries
RUSTSEC-2023-0071 (the Marvin timing attack) and no fixed release exists.

Without it, the driver can no longer encrypt a password with the server's RSA
public key, which is what `caching_sha2_password` (the MySQL 8 default) and
`sha256_password` do on a connection without TLS. Such a connection fails with
a `sqlx` configuration error naming the disabled RSA backend:

- with `sha256_password`, on every connection;
- with `caching_sha2_password`, whenever the server performs full
  authentication, typically the first connection after a server restart or a
  cache flush. A pool can therefore work for a while, then fail.

Over TLS the password travels on the encrypted channel and no RSA step is
needed, so nothing changes. `mysql_native_password` is not affected.

Migration: connect to MySQL over TLS. The CLI already does unless
`ssl-mode=disabled` is set; an application that builds its own pool sets
`ssl-mode=required` or stronger in the connection string, or calls
`MySqlConnectOptions::ssl_mode`.
