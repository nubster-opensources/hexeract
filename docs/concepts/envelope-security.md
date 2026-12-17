# Envelope security

Envelope security lets a consumer establish who published a message, and that nothing covered by the signature changed on the way, instead of trusting whatever metadata the broker hands over. The publisher signs a canonical form of each envelope with an Ed25519 key, the consumer verifies it before any typed decoding, and a handler learns the signer through its context.

TLS protects one connection hop. It does not authenticate an envelope across relays, and it does not help against a broker principal that turned hostile. Envelope security is the end-to-end layer on top: it ties an envelope to an issuer, an audience and a destination. It is available since v0.7.0 and complements, never replaces, TLS and broker permissions (see [Request-reply: security and trust boundaries](request-reply.md#security-and-trust-boundaries)).

## What it establishes

When verification succeeds, the consumer knows:

- **Who published it.** The `issuer` named in the envelope was matched against a public key registered for exactly that issuer and `key_id`. The key source is looked up by `(issuer, key_id)` (`VerificationKeySource::verification_key`), so a key trusted for one issuer does not vouch for another.
- **That the covered fields are unaltered.** The signature is computed over the canonical form described [below](#what-the-signature-covers). Any change to a covered field makes verification fail with `SignatureMismatch`.
- **That it was meant for this consumer.** The `audience` must be one of the audiences the consumer accepts (`AudienceMismatch` otherwise).
- **That it was not rerouted.** The signed `destination` must equal the routing key the delivery actually arrived on. The verifier compares them before any cryptographic work, so a rerouted envelope is reported as `DestinationMismatch` and not as a forgery.

## Public types

All types below are re-exported at the root of `hexeract_bus`. The module itself, `hexeract_bus::envelope_security`, also exposes `canonical`, `error`, `identity`, `key_source`, `policy`, `principal`, `protocol`, `signer` and `verifier`.

| Type | Role |
| --- | --- |
| `Issuer`, `Audience`, `KeyId` | Validated identities: a non-empty run of printable ASCII, at most `MAX_IDENTITY_BYTES` (128) bytes. `new(value)` returns `EnvelopeSecurityError::InvalidIdentity` otherwise. |
| `SignatureAlgorithm` | `#[non_exhaustive]`. The only variant is `Ed25519`, announced on the wire as `ed25519`. |
| `EnvelopeSigner<S>` | Signs on behalf of one issuer: `new(issuer, keys)`, `sign(&envelope, &SigningContext) -> Result<SecurityHeaders, EnvelopeSecurityError>`. `S` is a `SigningKeySource`. |
| `SigningContext<'a>` | What an outbound envelope is signed for: `destination` and `audience`. |
| `SecurityHeaders` | The six headers to publish, iterated with `iter()`. |
| `EnvelopeVerifier<S>` | `new(keys, config)`, `async verify(&envelope, &VerificationContext) -> Result<Option<VerifiedPrincipal>, EnvelopeSecurityError>`. `S` is a `VerificationKeySource`. |
| `VerificationContext<'a>` | Where the envelope was actually delivered: `destination`, the observed routing key. |
| `EnvelopeSecurityConfig` | A consumer's settings. `new(audience)` takes the first accepted audience (there is no `Default`, so a consumer that requires verification but accepts no audience cannot be built), then `with_policy`, `with_accepted_audience`, `with_key_refresh_interval`. |
| `VerificationPolicy` | `#[non_exhaustive]`. `Required` (the default) refuses any envelope without a valid signature. `AllowInsecureUnauthenticatedEnvelopes` accepts unsigned envelopes, for local development or a migration. `allows_unauthenticated_envelopes()` reports which side a policy is on. |
| `VerifiedPrincipal` | The identity a successful verification established: `issuer()`, `audience()`, `key_id()`, `algorithm()`. It has no public constructor, so holding one proves a signature was checked. |
| `VerificationKeySource` | Async trait: `verification_key(issuer, key_id)` and `refresh()`. |
| `SigningKeySource` | Trait: `current_signing_key() -> Result<(KeyId, &SigningKeyHandle), KeySourceError>`. |
| `StaticKeySource` | In-memory key set fixed at construction, built with `StaticKeySource::builder()`: `with_verification_key`, `with_revoked_key`, `with_signing_key`, `build`. Implements both source traits. |
| `VerificationKey` | A public key. Built with `TryFrom<ed25519_dalek::VerifyingKey>`, which refuses small-order and mixed-order points with `InvalidVerificationKey`. |
| `SigningKeyHandle` | Handle to the local signing key, built `From<ed25519_dalek::SigningKey>`. Its `Debug` prints `SigningKeyHandle(redacted)`. |
| `KeySourceError` | `#[non_exhaustive]`: `UnknownKey`, `RevokedKey`, `Unavailable`, `MissingSigningKey`. |
| `EnvelopeSecurityError` | `#[non_exhaustive]` rejection reasons, listed [below](#when-verification-fails). |
| `IdentityKind` | `Issuer`, `Audience` or `KeyId`, carried by `InvalidIdentity`. |
| `DEFAULT_KEY_REFRESH_INTERVAL`, `MIN_KEY_REFRESH_INTERVAL` | 30 s and 1 s. See [key refresh](#key-rotation-and-refresh). |

The RabbitMQ backend wraps the signer and the verifier in two facades that erase the key-source type parameter behind `Arc<dyn ...>`, so one key source can serve several transports and workers:

| Type (`hexeract_bus_rabbitmq`) | Role |
| --- | --- |
| `OutboundEnvelopeSecurity` | `new(issuer, audience, Arc<dyn SigningKeySource>)`. `bind_issuer_to_broker_user()` also publishes the issuer as the AMQP `user-id` property; it is off by default, and RabbitMQ then rejects any publish whose `user-id` differs from the account that authenticated the connection. |
| `InboundEnvelopeSecurity` | `new(Arc<dyn VerificationKeySource>, EnvelopeSecurityConfig)`. |

## The six signature headers

A signed envelope carries six headers, all inside the reserved `x-hexeract-` namespace (`crates/hexeract-bus/src/envelope_security/protocol.rs`). The signer writes them in `EnvelopeSigner::sign`.

| Header | Carries |
| --- | --- |
| `x-hexeract-signature` | The Ed25519 signature over the canonical form, base64url without padding. |
| `x-hexeract-key-id` | The `KeyId` that produced the signature. |
| `x-hexeract-issuer` | The `Issuer`, the authenticated publisher. |
| `x-hexeract-audience` | The `Audience`, the intended recipient. |
| `x-hexeract-algorithm` | The algorithm token, `ed25519`. |
| `x-hexeract-destination` | The routing key the publisher signed the envelope for. |

An application cannot write any of them: the namespace is reserved (see [RPC protocol: reserved namespace](../architecture/rpc-protocol.md#reserved-namespace)).

## What the signature covers

The signed bytes are a deterministic canonical form (`canonical_representation` in `canonical.rs`). Every element is length-prefixed, so moving the boundary between two fields cannot keep a signature valid. In order, it holds:

1. The domain separator `hexeract-envelope-v1`.
2. `message_id`.
3. `message_type`.
4. `correlation_id`.
5. `reply_to`, optional (a one-byte presence flag, then the value).
6. `published_at`, as whole seconds since the Unix epoch. Sub-second precision is not signed.
7. The signed `destination`, the `issuer`, the `audience`, the `key_id` and the algorithm token.
8. Every header, sorted by key bytes then value bytes: the application headers **and** the framework protocol headers (`x-hexeract-deadline`, `x-hexeract-request-id`, `x-hexeract-protocol-version`, `x-hexeract-reply-status` when present). The six security headers are excluded, since the signature cannot cover itself and the fields they carry are already bound in step 7.
9. The SHA-256 digest of the payload.

Because the deadline header is in the signed set, a broker cannot move a request's deadline without invalidating the signature.

What is not covered: AMQP properties and headers that the transport does not map into the envelope (for example the broker's own `x-death` history), and the retry counter `x-hexeract-retry-attempt`, which the worker stamps on its own retry copies and is not part of the envelope headers.

## Enabling it

Both ends opt in explicitly. With nothing configured, no signature is produced and no verification runs (`PublisherAuthentication::NotEnforced`).

**Publisher side.** Build an `OutboundEnvelopeSecurity` and give it to the transport. The envelope is signed once per publish, for the routing key it is actually published to.

```rust
let security = Arc::new(OutboundEnvelopeSecurity::new(issuer, audience, signing_keys));
let transport = RabbitMqTransport::new_with_config(
    url,
    RabbitMqTransportConfig::default().with_outbound_envelope_security(security),
)
.await?;
```

For request-reply, the caller signs its requests with `RabbitMqRequestClientConfig::with_outbound_envelope_security`, and verifies replies with `RabbitMqRequestClientConfig::with_envelope_security` (an `InboundEnvelopeSecurity`). The responder signs its replies with the security of the `RabbitMqTransport` it passes to `RabbitMqWorkerBuilder::register_request_handler`.

**Consumer side.** Build an `InboundEnvelopeSecurity` and give it to the worker builder.

```rust
let config = EnvelopeSecurityConfig::new(Audience::new("ledger-service")?);
let security = Arc::new(InboundEnvelopeSecurity::new(verification_keys, config));
let worker = RabbitMqWorkerBuilder::new(connection)
    .queue("ledger.commands")
    .envelope_security(security)
    .max_attempts(1)
    // ... handlers ...
    .build()?;
```

Under `VerificationPolicy::Required`, an unsigned delivery is also held to the strict decode rule: a missing `message_id`, `correlation_id` or timestamp is rejected instead of minted. A delivery that carries a signature is always held to it, whatever the policy, because minting a replacement for a covered field would make the signature verify against a value the consumer invented (`derive_required_envelope_fields` and `delivery_to_envelope` in `worker.rs`).

## What a handler learns

The worker places the outcome in `HandlerContext::authentication`, a `PublisherAuthentication`:

| Value | Meaning |
| --- | --- |
| `NotEnforced` | The worker has no envelope security configured. Nothing was checked. |
| `WaivedUnsigned` | Security is configured, the policy allows unauthenticated envelopes, and this one arrived unsigned. |
| `Authenticated(PublisherIdentity)` | A signature was verified against a known key. `PublisherIdentity::issuer()` is the signer. Only the issuer crosses into the handler: the key id and the algorithm stay in the transport (they are logged at debug level). |

A handler that must refuse unauthenticated callers matches on this value; `WaivedUnsigned` and `NotEnforced` are kept apart so that a deliberate waiver is not mistaken for the absence of any check. On the caller side of request-reply, the equivalent is `ReplyAuthentication`, read through `RequestClient::request_authenticated`.

## When verification fails

The verifier checks, in this order: the signature header exists (otherwise `MissingSignature` under `Required`, or an unauthenticated pass under the waiver), the announced destination equals the observed routing key (`DestinationMismatch`), the identity headers and the algorithm parse (`MalformedSecurityHeader`, `UnsupportedAlgorithm`, `InvalidIdentity`), the audience is accepted (`AudienceMismatch`), the signature decodes (`MalformedSecurityHeader`), the key resolves (`UnknownKey`, `RevokedKey` or `KeySource`), and finally the signature verifies with `verify_strict` (`SignatureMismatch`). A rejection is final: no envelope becomes valid by being delivered again.

On the worker, verification runs after the envelope is decoded and before anything is settled or any handler runs (`verify_before_settlement`). A failure takes the same poison path as an undecodable delivery:

- **The handler never runs.** Under `AckMode::AckOnReceive`, the success ack is not sent for an envelope that fails verification.
- **The delivery is quarantined, not retried.** With a dead-letter routing key configured, a copy is published there; the copy is rebuilt **without** the original header table, because those headers are attacker-controlled and unauthenticated once the signature failed. Without a dead-letter routing key, a manual-ack consumer nacks without requeue (so a broker-level dead-letter exchange, if any, still receives it).
- **No error reply is sent.** There is no `RemoteErrorType` for a failed signature. For a request, the caller never learns why: it finishes with `RequestError::Timeout`.
- **A matching `user-id` is also required.** When a principal was verified and the delivery carries an AMQP `user-id` property, the two must agree, otherwise the delivery is rejected as `BrokerUserMismatch`. An absent `user-id` is never a rejection.

On the caller side, a reply that fails verification is refused before it can resolve its slot: it is counted as `unauthenticated` and the slot stays pending, so a legitimate reply that arrives later still completes the call. If none does, the call ends in `RequestError::Timeout`.

## Key rotation and refresh

`StaticKeySource` is fixed at construction: a rotation means building a new source. For a source that reloads (a mounted secret, a vault), implement `VerificationKeySource::refresh`. The verifier calls it when a delivery names an unknown key, but at most once per `key_refresh_interval` (30 s by default, never below 1 s), so a stream of envelopes with random key ids cannot turn into one vault call each. A revoked key is reported distinctly from an unknown one and does not trigger a refresh.

## Limits

Verification is a precise tool with a short list of things it does not do.

- **No replay protection.** A valid signature proves who minted an envelope, not that it is seen for the first time. A captured signed envelope verifies again for as long as its key is trusted (`envelope_security/mod.rs`). Requests are bounded by their signed deadline; other messages are not bounded at all. Consumer-side deduplication does not ship yet ([#447](https://github.com/nubster-opensources/hexeract/issues/447)), so a handler whose effects must not repeat has to be idempotent on its own.
- **Signed, not encrypted.** Payloads stay readable by the broker and by anyone with read access to the queue.
- **A compromised signer.** A signature proves which key signed, not that the holder behaved. A responder holding a valid key can sign any reply.
- **Trust in the key source.** The verifier is only as good as the keys it is given. An attacker who can add a key to the verification key source can sign as any issuer registered there.
- **Nothing between a signed hop and the application.** The issuer exposed to a handler is the signer, not the end user on whose behalf a service acted.
- **Opt-in.** A worker with no `InboundEnvelopeSecurity` accepts everything, and `AllowInsecureUnauthenticatedEnvelopes` disables the only defense against a forged message.

## Where to read next

- [RPC protocol](../architecture/rpc-protocol.md)
- [Request-reply](request-reply.md)
- [`hexeract-bus` API reference](../reference/hexeract-bus.md#envelope-security)
- [`hexeract-bus-rabbitmq` API reference](../reference/hexeract-bus-rabbitmq.md#envelope-signing-and-verification)
