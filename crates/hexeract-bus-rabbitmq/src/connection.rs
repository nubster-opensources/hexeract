use std::fmt;
use std::future::Future;
use std::io;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use hexeract_bus::BusError;
use lapin::Channel;
use lapin::Connection;
use lapin::ConnectionProperties;
use lapin::DefaultConnectionBuilder;
use lapin::ErrorKind;
use lapin::tcp::OwnedTLSConfig;
use lapin::uri::{AMQPScheme, AMQPUri};

/// Redact the credentials of a connection URI for safe logging.
///
/// Returns `scheme://***@host[:port][/vhost]` when a userinfo component
/// is present, dropping the user and password entirely. When the URI is
/// malformed enough that the host cannot be isolated, or when the text before
/// the first `:` is not an RFC 3986 scheme (such as a libpq
/// `password=... host=...` string or a stray `user:pass@` prefix), returns
/// the static `"<redacted AMQP URI>"` so a raw, password-bearing string is
/// never surfaced. The function never echoes the password under any input:
/// the `redact_uri` fuzz target in `fuzz/` checks it.
///
/// The parsing is scheme-agnostic (it only looks for `scheme://` and a
/// trailing `user:pass@` userinfo component), so it is reused by the
/// `hexeract-cli` crate to redact PostgreSQL connection strings as well
/// as AMQP ones.
#[must_use]
pub fn redact_uri(uri: &str) -> String {
    // Split off the scheme (everything up to and including "://" or ":").
    let (scheme, rest) = match uri.split_once("://") {
        Some((scheme, rest)) => (scheme, rest),
        None => match uri.split_once(':') {
            Some((scheme, rest)) => (scheme, rest.trim_start_matches("//")),
            None => return "<redacted AMQP URI>".to_owned(),
        },
    };
    // Anything but `ALPHA *( ALPHA / DIGIT / "+" / "-" / "." )` means the
    // split landed inside the credentials, which would then be echoed as the
    // "scheme": `user:p@ss@host://x` splits its "scheme" as `user:p@ss@host`.
    if !is_uri_scheme(scheme) {
        return "<redacted AMQP URI>".to_owned();
    }
    // Drop any userinfo (everything up to and including the last '@').
    let host_and_path = match rest.rsplit_once('@') {
        Some((_userinfo, host)) => host,
        None => rest,
    };
    if host_and_path.is_empty() {
        return "<redacted AMQP URI>".to_owned();
    }
    format!("{scheme}://***@{host_and_path}")
}

/// Whether `s` is a URI scheme per RFC 3986 section 3.1.
fn is_uri_scheme(s: &str) -> bool {
    let mut chars = s.chars();
    chars.next().is_some_and(|c| c.is_ascii_alphabetic())
        && chars.all(|c| c.is_ascii_alphanumeric() || matches!(c, '+' | '-' | '.'))
}

/// Connection properties for the supervised consumer/worker path.
///
/// Auto-recovery is deliberately left off. A [`RabbitMqWorker`] does not
/// reconnect on its own: recovery belongs to its supervisor, which rebuilds
/// every piece of broker state (queues, bindings, consumer) from scratch on
/// each iteration. That contract requires a lost connection to end the
/// consumer stream so [`RabbitMqWorker::run`] returns
/// [`BusError::Connection`] and the supervisor can restart it. lapin's
/// auto-recovery exists to keep that stream alive across a drop, which is
/// exactly what would defeat the supervisor: the stream would never end, the
/// worker would never surface a dead broker, and its run loop would block
/// forever. The consumer path therefore stays on plain, single-attempt
/// connection properties.
///
/// [`RabbitMqWorker`]: crate::RabbitMqWorker
/// [`RabbitMqWorker::run`]: crate::RabbitMqWorker::run
fn supervised_properties() -> ConnectionProperties {
    ConnectionProperties::default()
}

/// Connection properties for the auto-recovering publisher path.
///
/// Auto-recovery is enabled so the lapin IO loop transparently reconnects
/// on a network drop and replays the topology (exchanges, queues, bindings)
/// on the new connection. A long-lived publisher therefore stays usable
/// across a broker blip instead of failing forever (#334). This is reserved
/// for the publisher: a publisher has no supervisor to rebuild it, so it
/// must heal itself, whereas a consumer is rebuilt by its supervisor (see
/// [`supervised_properties`]).
///
/// The recovery backoff is deliberately tightened, but note what it does and
/// does not buy. lapin applies this same backoff to the initial connection
/// attempt as well as to reconnections, and its `global_backoff` budget is
/// rebuilt on every successful connect, so `with_max_times(3)` means three
/// consecutive failed reconnections before recovery is abandoned. That is the
/// right budget for a live session (#334) and the wrong one for a first
/// connect, where it multiplies every attempt by four.
///
/// These properties are therefore no longer used for the initial connect.
/// [`RabbitMqConnection::connect_with_retry_recovering_with_config`] probes
/// the broker first with [`supervised_properties`], under a bound, and only
/// opens an auto-recovering session once the broker has answered.
///
/// `with_max_times(3)` also bounds something outside our own control: if the
/// session bound expires while a connect built from these properties is
/// in flight, `tokio::time::timeout` drops only our future, not lapin's
/// io-loop thread, which keeps knocking on the broker on its own budget.
/// Measured, that abandoned thread exhausts a `with_max_times(3)` budget and
/// exits in roughly 8.5 s; raising this value lengthens how long the
/// abandoned thread keeps knocking after we have already given up, so it
/// must stay small.
fn recovering_properties() -> ConnectionProperties {
    ConnectionProperties::default()
        .enable_auto_recover()
        .configure_backoff(|builder| {
            builder
                .with_max_times(3)
                .with_min_delay(Duration::from_millis(50))
                .with_max_delay(Duration::from_millis(500))
        })
}

/// Build a credential-safe [`BusError::Connection`] for a failed connect.
///
/// The underlying `lapin` error is deliberately not chained as the source:
/// for a malformed URI the `amq-protocol-uri` error embeds the raw URI
/// (password included), and any error-chain formatter would expose it. The
/// message carries only the redacted form. `retryable` is the classification
/// from [`is_transient`].
fn connection_error(uri: &str, retryable: bool) -> BusError {
    BusError::connection(
        format!(
            "failed to connect to rabbitmq broker at {}",
            redact_uri(uri)
        ),
        retryable,
    )
}

/// Build a credential-safe [`BusError::Connection`] naming why the connect
/// failed.
///
/// `failure` is a fixed discriminant from [`failure_kind`], never formatted
/// error content, so the same guarantee as [`connection_error`] holds: no
/// credential can reach the message. Without it every TLS fault (unknown CA,
/// hostname outside the SAN, client certificate refused) renders identically
/// to a refused TCP connect, leaving an operator no way to tell a certificate
/// problem from an unreachable broker.
fn connection_error_with_kind(uri: &str, retryable: bool, failure: &str) -> BusError {
    BusError::connection(
        format!(
            "failed to connect to rabbitmq broker at {}: {failure}",
            redact_uri(uri)
        ),
        retryable,
    )
}

/// Build a credential-safe [`BusError::Connection`] from a `lapin` failure,
/// classifying and naming it in one step.
fn connection_error_from(uri: &str, error: &lapin::Error) -> BusError {
    connection_error_with_kind(uri, is_transient(error), failure_kind(error))
}

/// Name a `lapin` failure with a fixed, credential-free discriminant.
///
/// Reads only the error *shape*, never its formatted content, for the same
/// reason [`is_transient`] does: on the connect path the content can echo the
/// password-bearing URI.
fn failure_kind(error: &lapin::Error) -> &'static str {
    match error.kind() {
        ErrorKind::IOError(io_error) => io_failure_kind(io_error),
        ErrorKind::ProtocolError(_) => "broker refused the amqp handshake",
        ErrorKind::InvalidProtocolVersion(_) => "unsupported amqp protocol version",
        ErrorKind::AuthProviderError(_) => "authentication provider error",
        ErrorKind::RuntimeShutdownError(_) => "runtime shutdown",
        _ => "transport failure",
    }
}

/// Name the transport-level shape of an IO failure.
///
/// `InvalidData` is the kind `rustls` produces when certificate verification
/// fails, so it is reported as a TLS validation failure. It is phrased to stay
/// truthful: the AMQP frame decoder can surface the same kind, and neither can
/// be distinguished without reading error content this crate refuses to read.
fn io_failure_kind(error: &io::Error) -> &'static str {
    match error.kind() {
        io::ErrorKind::InvalidData => "tls or protocol validation failure",
        io::ErrorKind::ConnectionRefused => "connection refused",
        io::ErrorKind::ConnectionReset => "connection reset",
        io::ErrorKind::TimedOut => "connection timed out",
        _ => "io failure",
    }
}

/// Classify a lapin failure as transient (worth retrying) or permanent.
///
/// Reads only the error *shape* through [`lapin::Error::kind`], never its
/// formatted content, so it is safe on the credential-bearing connect path
/// where the content can echo the URI. Transient failures are transport
/// level (TCP refused, reset, timed out); a permanent failure is an AMQP
/// handshake rejection (bad credentials surface as `ACCESS_REFUSED`, an
/// unsupported protocol version, or an authentication provider error) that
/// would fail identically on every retry and must not be hammered (#340).
///
/// lapin's own `Error::can_be_recovered` is deliberately not used: it
/// classifies every `ProtocolError` as recoverable, so it would retry an
/// `ACCESS_REFUSED`, which is exactly the bug this classifier prevents.
///
/// A rejected TLS certificate is permanent for the same reason. It reaches us
/// as an `IOError`, because `tcp-stream` surfaces a failed handshake as an
/// `io::Error` and `rustls` converts a certificate fault (unknown authority,
/// hostname outside the SAN, expired certificate, refused client certificate)
/// into `io::ErrorKind::InvalidData`. Without singling that kind out, an
/// unusable trust chain would burn the whole retry budget and still report
/// itself as retryable, so a supervisor would rebuild the connection forever.
pub(crate) fn is_transient(error: &lapin::Error) -> bool {
    // An IO failure is transport level and normally transient, with one
    // exception: `InvalidData` is how a certificate rejection arrives. The
    // AMQP frame decoder can raise the same kind, and telling the two apart
    // would mean reading error *content*, which this function refuses to do
    // on a credential-bearing path. Both are permanent faults in practice, so
    // the conflation is safe in the direction that matters.
    if let ErrorKind::IOError(io_error) = error.kind() {
        return io_error.kind() != io::ErrorKind::InvalidData;
    }
    // Permanent kinds are enumerated; everything else (any future
    // `#[non_exhaustive]` variant such as a channel/connection state during a
    // recovery gap or a missing heartbeat) is transient, so a retry or
    // auto-recovery is given a chance to heal it, bounded by the caller's
    // attempt budget. Expressed as a negated match so the shared `true`
    // outcomes do not trip clippy::match_same_arms (pedantic, denied at the
    // workspace level).
    !matches!(
        error.kind(),
        ErrorKind::InvalidProtocolVersion(_)
            | ErrorKind::AuthProviderError(_)
            | ErrorKind::RuntimeShutdownError(_)
            | ErrorKind::ProtocolError(_)
    )
}

/// Default number of connection attempts, used by every connect path of
/// [`RabbitMqConnectionConfig`].
pub const DEFAULT_RETRY_ATTEMPTS: u32 = 5;

/// Default base delay between connection attempts, used by every connect path
/// of [`RabbitMqConnectionConfig`].
pub const DEFAULT_RETRY_BASE_DELAY: Duration = Duration::from_millis(250);

/// Default bound on the probe phase of the publisher connect, used by
/// [`crate::RabbitMqTransport::new`] and
/// [`crate::RabbitMqTransport::new_with_config`].
///
/// Caps how long the publisher path may spend proving the broker answers
/// before it gives up. Measured against a closed loopback port, one probe
/// attempt costs about 2 s, so this budget covers roughly two attempts. A
/// broker that refuses the handshake locally (bad credentials, unsupported
/// protocol version) returns `ACCESS_REFUSED` and the permanent-failure
/// early-break (#340) fires long before the bound is reached; a broker whose
/// authentication depends on a slow or hanging external backend can instead
/// leave the bound to fire first, and an expired bound always classifies as
/// transient.
pub const DEFAULT_PROBE_TIMEOUT: Duration = Duration::from_secs(5);

/// Default bound on opening the auto-recovering session once the probe has
/// succeeded.
///
/// The probe proves the broker answers, so this phase normally completes in
/// milliseconds. The bound exists for the case the probe cannot rule out: a
/// broker that accepts the connection and then never sends a frame, which
/// produces no error for lapin to classify and would otherwise hang forever.
/// It is more generous than the probe bound because a slow but healthy broker
/// must not be cut off here.
///
/// If this bound fires mid-attempt, the abandoned lapin io-loop thread
/// survives the dropped future and keeps retrying on its own
/// `recovering_properties` backoff budget before it gives up and exits;
/// raising that budget's `with_max_times` lengthens the thread's residual
/// knocking on the broker, so it must stay small.
// No unit test covers this bound: reaching phase two needs a peer that
// completes the AMQP handshake and then stalls, which a local listener
// cannot simulate. The Docker integration suites exercise the success path.
pub const DEFAULT_SESSION_TIMEOUT: Duration = Duration::from_secs(10);

/// TLS settings shared by every connection created for one RabbitMQ client.
///
/// The default delegates server-certificate verification to lapin's platform
/// trust store. Use [`Self::with_tls_config`] to add a private CA and, when
/// required by the broker, a client identity. The URI still selects the
/// transport: use `amqps://` for TLS.
///
/// # Security
///
/// Two cleartext downgrades are refused before any socket opens.
///
/// A configuration carrying TLS material is only honoured by an `amqps://`
/// URI. Pairing it with a plaintext `amqp://` URI is refused rather than
/// ignored, so a mistyped or mis-templated scheme cannot silently downgrade a
/// session to cleartext while the deployment believes it is running mutual
/// TLS.
///
/// Independently of any TLS material, a plain `amqp://` URI is restricted to
/// loopback: the AMQP handshake carries the broker password, so an
/// unencrypted session to any other host exposes it to the network path.
///
/// [`Self::allow_insecure_plaintext_transport`] opts out of both refusals.
/// The host is the one lapin resolves out of the URI, never the raw text, so
/// the check covers exactly what the dialer connects to.
#[derive(Clone)]
pub struct RabbitMqConnectionConfig {
    tls_config: Option<OwnedTLSConfig>,
    allows_plaintext_transport: bool,
    retry_attempts: u32,
    retry_base_delay: Duration,
}

impl Default for RabbitMqConnectionConfig {
    fn default() -> Self {
        Self {
            tls_config: None,
            allows_plaintext_transport: false,
            retry_attempts: DEFAULT_RETRY_ATTEMPTS,
            retry_base_delay: DEFAULT_RETRY_BASE_DELAY,
        }
    }
}

impl RabbitMqConnectionConfig {
    /// Add a private certificate authority, and optionally a client identity,
    /// to the trust material used when the URI selects TLS.
    ///
    /// # Security
    ///
    /// The supplied `cert_chain` is an **additional** trust anchor: it is
    /// appended to the platform trust store rather than replacing it. A
    /// certificate issued by any publicly trusted authority for the broker's
    /// hostname therefore remains acceptable, so this method does not pin
    /// trust to a private CA. lapin exposes no way to restrict verification to
    /// the supplied anchors, so restricting trust further is not currently
    /// possible through this crate.
    ///
    /// Supplying an [`OwnedIdentity`] enables mutual TLS when the broker is
    /// configured with `ssl_options.fail_if_no_peer_cert`.
    ///
    /// [`OwnedIdentity`]: lapin::tcp::OwnedIdentity
    #[must_use]
    pub fn with_tls_config(mut self, tls_config: OwnedTLSConfig) -> Self {
        self.tls_config = Some(tls_config);
        self
    }

    /// Permit plaintext `amqp://` outside the local-development boundary.
    ///
    /// # Security
    ///
    /// This makes broker credentials and messages travel unencrypted. It is
    /// intended only for deliberate development; production must use
    /// `amqps://`.
    #[must_use]
    pub fn allow_insecure_plaintext_transport(mut self) -> Self {
        self.allows_plaintext_transport = true;
        self
    }

    /// Number of connection attempts before giving up (default
    /// [`DEFAULT_RETRY_ATTEMPTS`]).
    ///
    /// Zero is treated as one: a connection is always attempted at least
    /// once.
    #[must_use]
    pub fn with_retry_attempts(mut self, attempts: u32) -> Self {
        self.retry_attempts = attempts;
        self
    }

    /// Delay before the second attempt, doubled on each retry up to a factor
    /// of 256 (default [`DEFAULT_RETRY_BASE_DELAY`]).
    #[must_use]
    pub fn with_retry_base_delay(mut self, base_delay: Duration) -> Self {
        self.retry_base_delay = base_delay;
        self
    }

    pub(crate) fn tls_config(&self) -> OwnedTLSConfig {
        self.tls_config.clone().unwrap_or_default()
    }

    pub(crate) fn has_custom_tls_config(&self) -> bool {
        self.tls_config.is_some()
    }

    pub(crate) fn allows_plaintext_transport(&self) -> bool {
        self.allows_plaintext_transport
    }
}

/// Renders whether TLS material is configured, never the material itself.
///
/// `tls_config` is deliberately omitted: an [`OwnedIdentity`] carries the
/// PKCS#12 bytes and the passphrase that decrypts them, both of which a
/// derived `Debug` would print in clear. The omission is declared through
/// `finish_non_exhaustive` so it reads as intentional rather than forgotten.
///
/// [`OwnedIdentity`]: lapin::tcp::OwnedIdentity
impl fmt::Debug for RabbitMqConnectionConfig {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("RabbitMqConnectionConfig")
            .field("custom_tls_configured", &self.has_custom_tls_config())
            .field(
                "allows_plaintext_transport",
                &self.allows_plaintext_transport,
            )
            .field("retry_attempts", &self.retry_attempts)
            .field("retry_base_delay", &self.retry_base_delay)
            .finish_non_exhaustive()
    }
}

/// Read a connection URI the way the dialer reads it.
///
/// The transport gate decides whether a URI may be dialled, so it has to see
/// the same scheme and the same host as the component that dials it. lapin
/// parses with [`AMQPUri`] and [`connect_once`] hands it the very same
/// string, so parsing here with anything else would be a divergence: the gate
/// clearing one host while lapin opens a session to another. A hand-rolled
/// split gets this wrong on an empty authority (`amqp://` means `localhost`)
/// and on a query string appended to a URI that omits the default port.
///
/// The parser's own error is discarded rather than propagated: it echoes the
/// offending URI, password included.
///
/// # Errors
///
/// Returns a permanent (non-retryable) [`BusError::Connection`] naming
/// whether the scheme or the rest of the URI is at fault.
fn parse_dialled_uri(uri: &str) -> Result<AMQPUri, BusError> {
    AMQPUri::from_str(uri).map_err(|_| {
        let failure = if uri_announces_an_amqp_scheme(uri) {
            "invalid amqp uri"
        } else {
            "unsupported amqp uri scheme"
        };
        connection_error_with_kind(uri, false, failure)
    })
}

/// Whether the URI announces a scheme lapin can dial at all.
///
/// This is a diagnostic aid and nothing else: it authorises no connection, it
/// only picks which of the two refusal messages an unparseable URI deserves.
/// An operator who mistyped `amqps` needs a different hint from one who
/// pointed the bus at an `http://` endpoint.
fn uri_announces_an_amqp_scheme(uri: &str) -> bool {
    uri.split_once(':').is_some_and(|(scheme, _)| {
        scheme.eq_ignore_ascii_case("amqp") || scheme.eq_ignore_ascii_case("amqps")
    })
}

/// Whether a cleartext session to this host stays on the machine.
///
/// `host` is the host lapin resolved, never the raw URI text, so the check
/// covers exactly what the dialer will connect to. `localhost` is accepted by
/// name because that is what lapin yields for an empty authority, and every
/// address the platform routes back to the loopback interface is accepted
/// numerically, a bracketed IPv6 literal included: lapin hands it on as the
/// bare address.
fn is_plaintext_loopback_host(host: &str) -> bool {
    host.eq_ignore_ascii_case("localhost")
        || host
            .parse::<std::net::IpAddr>()
            .is_ok_and(|address| address.is_loopback())
}

/// Refuse a transport that would carry the session in cleartext off the host.
///
/// Two cleartext downgrades are refused here, before any socket is opened, so
/// that no credential reaches the wire first. lapin ignores [`OwnedTLSConfig`]
/// unless the scheme selects TLS, so a private CA and a client identity paired
/// with `amqp://` produce a cleartext session with no error and no log line.
/// And `amqp://` against a host that is not loopback exposes the broker
/// password to anyone on the path. Both are downgrades in the unsafe
/// direction, and both are refused at every connect path unless the caller
/// opted in through
/// [`RabbitMqConnectionConfig::allow_insecure_plaintext_transport`].
///
/// # Errors
///
/// Returns a permanent (non-retryable) [`BusError::Connection`]: an
/// unencrypted transport is a configuration fault that every retry would
/// reproduce.
fn ensure_transport_security(uri: &str, config: &RabbitMqConnectionConfig) -> Result<(), BusError> {
    let dialled = parse_dialled_uri(uri)?;
    if dialled.scheme == AMQPScheme::AMQPS {
        return Ok(());
    }
    if config.allows_plaintext_transport() {
        return Ok(());
    }
    if config.has_custom_tls_config() {
        return Err(connection_error_with_kind(
            uri,
            false,
            "tls material was configured but the uri scheme is not amqps, which would discard it and connect in cleartext",
        ));
    }
    if is_plaintext_loopback_host(&dialled.authority.host) {
        return Ok(());
    }
    Err(connection_error_with_kind(
        uri,
        false,
        "plaintext amqp is restricted to loopback; use amqps or explicitly allow insecure plaintext",
    ))
}

/// Open one AMQP connection with the supplied role properties and TLS setup.
///
/// The builder owns its runtime and clones the configuration before the call,
/// which lets a retry reuse private trust or client-identity material without
/// exposing either to diagnostics.
async fn connect_once(
    uri: &str,
    properties: ConnectionProperties,
    config: &RabbitMqConnectionConfig,
) -> lapin::Result<Connection> {
    DefaultConnectionBuilder::new()?
        .with_uri_str(uri.to_owned())
        .with_properties(properties)
        .with_tls_config(config.tls_config())
        .connect()
        .await
}

/// Thin wrapper over a shared [`lapin::Connection`].
///
/// The wrapper centralises connection establishment so the rest of the
/// crate does not need to depend on `lapin` directly. Cloning the
/// wrapper clones the underlying [`Arc`], so every clone keeps pointing
/// at the same broker session.
///
/// # Transport
///
/// Both [`Self::connect`] and [`Self::connect_with_config`] take an AMQP
/// URI and select the transport from its scheme:
///
/// - `amqp://` is plaintext AMQP 0.9.1 and offers no confidentiality.
///   Use it only for local development against a broker on `localhost`.
/// - `amqps://` is AMQP over TLS. Production deployments should always
///   use `amqps://` so credentials and message payloads are encrypted
///   in transit. Server certificate validation is performed by the
///   platform trust store; point the broker at a certificate chain that
///   the host already trusts, or add a private authority through
///   [`RabbitMqConnectionConfig::with_tls_config`]. A private authority is
///   an *additional* trust anchor, so it widens what is accepted rather
///   than narrowing it.
///
/// TLS material configured for an `amqp://` URI would be discarded by
/// lapin, so the connect paths refuse that pairing instead of downgrading
/// the session silently. See
/// [`RabbitMqConnectionConfig::allow_insecure_plaintext_transport`].
///
/// # Crypto provider
///
/// TLS runs on `rustls`, which refuses to choose a cryptographic provider
/// when its crate features name more than one, and **panics inside lapin's
/// io loop at the first handshake** rather than returning an error. The
/// failure then reaches the caller as an ordinary retryable connection
/// error, so a supervisor retries it forever.
///
/// This crate's own graph resolves `aws-lc-rs` alone, so `amqps://` needs no
/// action. A binary that pulls a second provider (an HTTP client on `ring`,
/// `testcontainers` in a test binary) must select one explicitly, once,
/// before the first connection:
///
/// ```no_run
/// rustls::crypto::aws_lc_rs::default_provider()
///     .install_default()
///     .expect("the crypto provider must be selected once, before any TLS use");
/// ```
///
/// The choice belongs to the binary, so this crate installs nothing on the
/// caller's behalf.
///
/// # Security
///
/// The URI embeds the broker credentials in its userinfo component
/// (`amqps://user:password@host:5671/vhost`). Treat the whole URI as a
/// secret:
///
/// - Source it from an environment variable or a secrets manager, never
///   hard-code it.
/// - Never log the URI or interpolate it into error messages. This type
///   derives [`Debug`] only over the opaque shared [`lapin::Connection`]
///   handle, which does not render the originating URI, so logging a
///   [`RabbitMqConnection`] cannot leak credentials.
/// - Connection failures surface as [`BusError::Connection`] wrapping a
///   sanitized message. The crate never logs the raw `lapin` error on a
///   connect failure, because for one class of malformed input (a URI
///   that parses but `cannot_be_a_base`, e.g. the typo `amqps:user:pass@host`
///   with the `//` missing) the underlying `amq-protocol-uri` error echoes
///   the entire URI back, password included. The worker logs only a
///   credential-redacted form (`scheme://***@host:port/vhost`) and the
///   returned error suppresses the leaking source chain.
/// - Prefer per-environment credentials with least-privilege vhost
///   permissions so a leaked development URI cannot reach production.
#[derive(Clone, Debug)]
pub struct RabbitMqConnection {
    inner: Arc<Connection>,
}

impl RabbitMqConnection {
    /// Connect to the broker described by `uri` with the default
    /// configuration, retrying transient failures.
    ///
    /// Equivalent to [`Self::connect_with_config`] with
    /// [`RabbitMqConnectionConfig::default`]: up to [`DEFAULT_RETRY_ATTEMPTS`]
    /// attempts, the wait starting at [`DEFAULT_RETRY_BASE_DELAY`] and doubling
    /// between attempts. Pass an `amqps://` URI for any broker that is not
    /// loopback: a plain `amqp://` session sends the broker password in
    /// cleartext and is refused before the socket opens unless the caller
    /// opted in through
    /// [`RabbitMqConnectionConfig::allow_insecure_plaintext_transport`].
    /// `amqp://` remains available for local development.
    ///
    /// # Security
    ///
    /// `uri` carries the broker credentials and must be treated as a
    /// secret: do not log it or place it in error messages. See the
    /// [type-level security notes](RabbitMqConnection#security).
    ///
    /// # Errors
    ///
    /// Returns [`BusError::Connection`] after the final attempt, and a
    /// permanent (non-retryable) one on the first, without retrying, if `uri`
    /// selects an unencrypted transport to a host outside loopback. The
    /// error never includes `uri` or its credentials: the raw `lapin` error
    /// (which can echo a malformed URI back) is dropped in favour of a
    /// credential-redacted message.
    pub async fn connect(uri: &str) -> Result<Self, BusError> {
        Self::connect_with_config(uri, &RabbitMqConnectionConfig::default()).await
    }

    /// Connect to the broker with caller-selected settings, retrying as
    /// `config` specifies.
    ///
    /// Tries up to [`RabbitMqConnectionConfig::with_retry_attempts`] times,
    /// doubling the wait between attempts starting from
    /// [`RabbitMqConnectionConfig::with_retry_base_delay`]. Each failing
    /// attempt is logged via `tracing::warn`, with only the attempt counter
    /// and a credential-redacted form of the URI. The configuration is used
    /// for every attempt, so a private CA and client identity remain in force
    /// until the retry budget is spent. See [`RabbitMqConnectionConfig`] for
    /// the default trust-store behaviour and private-CA configuration; it
    /// never enables a plaintext fallback.
    ///
    /// # Errors
    ///
    /// Returns a credential-redacted [`BusError::Connection`] after the final
    /// attempt, or on a permanent failure without spending the budget: a
    /// rejected certificate, and a transport that would carry the session in
    /// cleartext (TLS material an `amqp://` URI would discard, or `amqp://`
    /// against a host outside loopback), the latter refused before any socket
    /// opens.
    pub async fn connect_with_config(
        uri: &str,
        config: &RabbitMqConnectionConfig,
    ) -> Result<Self, BusError> {
        Self::connect_with_retry_inner(uri, false, config).await
    }

    /// Open a recovering publisher connection with caller-selected TLS
    /// settings, used by the publisher constructors.
    ///
    /// Like [`Self::connect_with_config`] but enables lapin auto-recovery on
    /// the resulting connection, for the long-lived publisher path that must
    /// heal itself across a broker blip (#334).
    ///
    /// Reserved for [`crate::RabbitMqTransport`]: a publisher has no
    /// supervisor to rebuild it. The consumer/worker path must not use this,
    /// because auto-recovery keeps the consumer stream alive across a drop
    /// and would stop [`crate::RabbitMqWorker::run`] from ever detecting a
    /// dead broker (the run loop would block forever instead of returning a
    /// connection error for the supervisor to act on).
    pub(crate) async fn connect_with_retry_recovering_with_config(
        uri: &str,
        config: &RabbitMqConnectionConfig,
    ) -> Result<Self, BusError> {
        Self::connect_recovering_within(uri, DEFAULT_PROBE_TIMEOUT, DEFAULT_SESSION_TIMEOUT, config)
            .await
    }

    /// Establish the publisher connection, giving up once the relevant bound
    /// elapses.
    ///
    /// Split in two phases, both driven by [`Self::connect_with_retry_inner`]
    /// so the same retry policy and the same [`is_transient`]
    /// permanent-failure early-break (#340) govern the connection this
    /// function actually returns, not just a probe that gets thrown away.
    /// lapin exposes a single backoff for both the initial connect and later
    /// reconnections, so no single setting can be fast on the first and
    /// patient on the rest; interrupting an auto-recovering connect can also
    /// leave lapin's io-loop thread alive on its own OS thread, so neither
    /// phase can be abandoned and simply forgotten. Both therefore carry a
    /// bound, but not the same one.
    ///
    /// Phase one probes with auto-recovery off, bounded by `probe_timeout`.
    /// That path is inert once dropped, so bounding it tightly is honest, and
    /// it keeps the retry policy and the early-break clear of lapin's own
    /// reconnection backoff before the broker has even proven it answers.
    ///
    /// Phase two retries again, this time with auto-recovery on (#334) so the
    /// returned connection can heal itself across a later broker blip,
    /// bounded by `session_timeout`. The probe has just proven the broker
    /// answers, so this phase normally completes on its first attempt; the
    /// bound exists for the broker that accepts the connection and then never
    /// sends a frame, which produces no error for lapin to classify.
    /// `session_timeout` is deliberately more generous than `probe_timeout`,
    /// since a slow but healthy broker must not be cut off here.
    async fn connect_recovering_within(
        uri: &str,
        probe_timeout: Duration,
        session_timeout: Duration,
        config: &RabbitMqConnectionConfig,
    ) -> Result<Self, BusError> {
        // An expired bound carries no classification of its own; an
        // unreachable broker may heal, so it is reported as transient.
        let probe = tokio::time::timeout(
            probe_timeout,
            Self::connect_with_retry_inner(uri, false, config),
        )
        .await
        .map_err(|_elapsed| connection_error(uri, true))??;
        drop(probe);

        let inner = tokio::time::timeout(
            session_timeout,
            Self::connect_with_retry_inner(uri, true, config),
        )
        .await
        .map_err(|_elapsed| connection_error(uri, true))??;
        Ok(inner)
    }

    /// Shared retry loop backing every connect path, reading the attempt count
    /// and base delay from `config`.
    ///
    /// `recovering` selects the connection properties rebuilt on each
    /// attempt: [`recovering_properties`] enables auto-recovery for the
    /// publisher, [`supervised_properties`] leaves it off for the worker.
    /// The properties are rebuilt per attempt because lapin consumes them
    /// by value.
    async fn connect_with_retry_inner(
        uri: &str,
        recovering: bool,
        config: &RabbitMqConnectionConfig,
    ) -> Result<Self, BusError> {
        ensure_transport_security(uri, config)?;
        let attempts = config.retry_attempts.max(1);
        let base_delay = config.retry_base_delay;
        let mut last_error = None;
        for attempt in 1..=attempts {
            let properties = if recovering {
                recovering_properties()
            } else {
                supervised_properties()
            };
            match connect_once(uri, properties, config).await {
                Ok(conn) => {
                    return Ok(Self {
                        inner: Arc::new(conn),
                    });
                }
                Err(err) => {
                    let retryable = is_transient(&err);
                    tracing::warn!(
                        attempt,
                        retryable,
                        failure = failure_kind(&err),
                        uri = %redact_uri(uri),
                        "rabbitmq connect failed"
                    );
                    last_error = Some(connection_error_from(uri, &err));
                    // A permanent failure (bad credentials -> ACCESS_REFUSED,
                    // unsupported protocol version) fails identically on every
                    // retry: stop early instead of burning the whole budget
                    // hammering a broker that refuses the handshake (#340).
                    if !retryable {
                        break;
                    }
                    if attempt < attempts {
                        let shift = attempt.saturating_sub(1).min(8);
                        let delay = base_delay.checked_mul(1u32 << shift).unwrap_or(base_delay);
                        tokio::time::sleep(delay).await;
                    }
                }
            }
        }
        Err(last_error.unwrap_or_else(|| {
            connection_error_with_kind(uri, true, "no connect attempt completed")
        }))
    }

    /// Open a fresh AMQP channel on the underlying connection.
    ///
    /// # Errors
    ///
    /// Returns [`BusError::Connection`] if the channel cannot be opened.
    pub async fn create_channel(&self) -> Result<Channel, BusError> {
        self.inner.create_channel().await.map_err(|err| {
            let retryable = is_transient(&err);
            BusError::connection(err, retryable)
        })
    }

    /// Open a short-lived channel, hand it to `f` and drop it when the
    /// future completes.
    ///
    /// Useful for admin operations (topology declarations, one-shot
    /// queries) that do not warrant adding a long-lived channel to a
    /// [`crate::ChannelPool`]. The closure receives the channel by
    /// value; the channel is closed by lapin on drop after the inner
    /// future resolves.
    ///
    /// # Errors
    ///
    /// Propagates [`BusError::Connection`] if the channel cannot be
    /// opened, or whatever error the closure returns.
    pub async fn with_channel<F, Fut, T>(&self, f: F) -> Result<T, BusError>
    where
        F: FnOnce(Channel) -> Fut,
        Fut: Future<Output = Result<T, BusError>>,
    {
        let channel = self.create_channel().await?;
        f(channel).await
    }

    /// Borrow the underlying [`lapin::Connection`].
    #[must_use]
    pub fn inner(&self) -> &Connection {
        &self.inner
    }
}

#[cfg(test)]
mod tests {
    use lapin::protocol::{AMQPError, AMQPErrorKind, AMQPSoftError};
    use lapin::tcp::{OwnedIdentity, OwnedTLSConfig};

    use super::*;

    /// TLS material carrying a client identity, whose PKCS#12 password is the
    /// only genuine secret in the configuration.
    /// Read the named failure a connection error carries. `BusError::Connection`
    /// renders as the bare `"connection error"`, so the detail only shows up
    /// through the source.
    fn failure_detail(error: &BusError) -> String {
        std::error::Error::source(error)
            .expect("a connection error carries its detail as a source")
            .to_string()
    }

    fn mutual_tls_config() -> OwnedTLSConfig {
        OwnedTLSConfig {
            cert_chain: Some("private-ca-pem".to_owned()),
            identity: Some(OwnedIdentity::PKCS12 {
                der: vec![0x30, 0x82, 0x00, 0x01],
                password: "pkcs12-passphrase".to_owned(),
            }),
        }
    }

    #[test]
    fn custom_tls_config_is_retained_without_debugging_its_secret() {
        let config = RabbitMqConnectionConfig::default().with_tls_config(mutual_tls_config());

        assert_eq!(
            config.tls_config().cert_chain.as_deref(),
            Some("private-ca-pem")
        );
        // The CA is public material; the identity password is not. The Debug
        // rendering must not carry the password, nor the raw PKCS#12 bytes.
        let rendered = format!("{config:?}");
        assert!(
            !rendered.contains("pkcs12-passphrase"),
            "the client identity password must never be rendered, got {rendered}"
        );
        assert!(
            !rendered.contains("PKCS12"),
            "the identity material must not be rendered at all, got {rendered}"
        );
    }

    #[test]
    fn plaintext_is_limited_to_syntactic_loopback_by_default() {
        let config = RabbitMqConnectionConfig::default();

        for uri in [
            "amqp://localhost:5672",
            "amqp://127.0.0.1:5672",
            "amqp://127.255.255.255:5672",
            "amqp://[::1]:5672",
        ] {
            assert!(
                ensure_transport_security(uri, &config).is_ok(),
                "{uri} must remain available for local development"
            );
        }

        let error = ensure_transport_security("amqp://user:s3cr3t@broker.example:5672", &config)
            .expect_err("remote plaintext must be refused before connecting");
        assert_eq!(error.is_retryable_connection(), Some(false));
        assert!(!error.to_string().contains("s3cr3t"));
    }

    /// The gate and the dialer must read one URI the same way. Any other
    /// arrangement is a parser differential: the gate authorises one host
    /// while lapin connects to another. The shapes below are the ones a
    /// hand-rolled split gets wrong - an empty authority, and a query string
    /// on a URI that omits the default port - and every one of them dials
    /// loopback, so refusing them would break local development.
    #[test]
    fn the_transport_gate_reads_the_same_host_as_the_dialer() {
        let config = RabbitMqConnectionConfig::default();

        for uri in [
            "amqp://",
            "amqp:///%2f",
            "amqp://localhost?heartbeat=10",
            "amqp://localhost:5672?heartbeat=10",
            "amqp://localhost/%2f?heartbeat=10",
        ] {
            let dialled = AMQPUri::from_str(uri)
                .unwrap_or_else(|error| panic!("lapin must accept {uri}, got {error}"));
            assert_eq!(
                dialled.authority.host, "localhost",
                "the dialer resolves {uri} to loopback"
            );
            assert!(
                ensure_transport_security(uri, &config).is_ok(),
                "{uri} dials loopback, so the gate must not refuse it"
            );
        }
    }

    /// Since lapin 4.13, the dialer keeps a bracketed IPv6 literal and hands
    /// it on as the bare address. Before, it read the host with `Url::domain`
    /// and silently dialled `localhost` instead. The gate reads the host the
    /// same way, so it judges the address that is actually dialled.
    #[test]
    fn a_bracketed_ipv6_literal_is_dialled_as_written() {
        for (uri, address) in [
            ("amqp://[::1]:5672", "::1"),
            ("amqp://[2001:db8::1]:5672", "2001:db8::1"),
        ] {
            let dialled = AMQPUri::from_str(uri)
                .unwrap_or_else(|error| panic!("lapin must accept {uri}, got {error}"));
            assert_eq!(
                dialled.authority.host, address,
                "the dialer connects to the literal of {uri}"
            );
        }
    }

    /// A remote IPv6 literal is a remote host like any other: cleartext to it
    /// would expose the broker password, so the gate refuses it.
    #[test]
    fn a_remote_ipv6_literal_is_refused_in_plaintext() {
        let config = RabbitMqConnectionConfig::default();

        let error = ensure_transport_security("amqp://user:s3cr3t@[2001:db8::1]:5672", &config)
            .expect_err("remote plaintext over an IPv6 literal must be refused");
        assert_eq!(error.is_retryable_connection(), Some(false));
        assert!(!error.to_string().contains("s3cr3t"));
    }

    /// The opt-in is the only route to a remote plaintext broker, and without
    /// this test nothing covers it: the other opt-in test uses a loopback URI
    /// the default already allows, so deleting the opt-in branch would still
    /// leave the suite green.
    #[test]
    fn an_explicit_opt_in_allows_remote_plaintext() {
        let permissive = RabbitMqConnectionConfig::default().allow_insecure_plaintext_transport();
        ensure_transport_security("amqp://broker.example:5672", &permissive)
            .expect("the explicit opt-in must reach a remote plaintext broker");

        let refusing = RabbitMqConnectionConfig::default();
        ensure_transport_security("amqp://broker.example:5672", &refusing)
            .expect_err("without the opt-in the same uri must be refused");
    }

    /// A scheme lapin cannot dial and a URI it cannot parse are different
    /// faults, and the operator needs to be told which one they hit.
    #[test]
    fn an_unusable_uri_names_the_fault_it_hit() {
        let config = RabbitMqConnectionConfig::default();

        let scheme = failure_detail(
            &ensure_transport_security("http://broker.example:5672", &config)
                .expect_err("a non-amqp scheme must be refused"),
        );
        assert!(
            scheme.contains("unsupported amqp uri scheme"),
            "got {scheme}"
        );

        let malformed = failure_detail(
            &ensure_transport_security("amqp://user:s3cr3t@ho st", &config)
                .expect_err("an unparseable uri must be refused"),
        );
        assert!(malformed.contains("invalid amqp uri"), "got {malformed}");
        assert!(
            !malformed.contains("s3cr3t"),
            "the parser error must not echo the uri, got {malformed}"
        );
    }

    /// A configuration whose TLS material an `amqp://` URI would discard is a
    /// silent downgrade to cleartext: the session carries the broker password
    /// unencrypted while the deployment believes it runs mutual TLS. Every
    /// connect path must refuse it rather than connect.
    #[tokio::test]
    async fn tls_material_on_a_plaintext_uri_is_refused() {
        let config = RabbitMqConnectionConfig::default().with_tls_config(mutual_tls_config());

        let error = RabbitMqConnection::connect_with_config(
            "amqp://user:s3cr3t@127.0.0.1:1/vhost",
            &config,
        )
        .await
        .expect_err("tls material paired with a plaintext uri must be refused");

        assert_eq!(
            error.is_retryable_connection(),
            Some(false),
            "a scheme mismatch is a configuration fault every retry reproduces"
        );
        let rendered = error.to_string();
        assert!(
            !rendered.contains("s3cr3t") && !rendered.contains("pkcs12-passphrase"),
            "the refusal must stay credential-free, got {rendered}"
        );
    }

    /// The retrying and recovering paths share the same guard. Without this,
    /// only the single-shot path would be covered and the publisher and reply
    /// inbox could still downgrade silently.
    #[tokio::test]
    async fn every_retrying_connect_path_refuses_ignored_tls_material() {
        let config = RabbitMqConnectionConfig::default()
            .with_tls_config(mutual_tls_config())
            .with_retry_base_delay(Duration::from_millis(1));

        let retrying = RabbitMqConnection::connect_with_config("amqp://127.0.0.1:1", &config)
            .await
            .expect_err("the retry path must refuse ignored tls material");
        assert_eq!(retrying.is_retryable_connection(), Some(false));

        let recovering = RabbitMqConnection::connect_with_retry_recovering_with_config(
            "amqp://127.0.0.1:1",
            &config,
        )
        .await
        .expect_err("the recovering path must refuse ignored tls material");
        assert_eq!(recovering.is_retryable_connection(), Some(false));
    }

    /// The opt-out exists for a harness that reuses one configuration across a
    /// plaintext and a TLS broker. Once taken, the connect proceeds and fails
    /// on the dead port like any other plaintext connect.
    #[tokio::test]
    async fn an_explicit_opt_in_allows_a_plaintext_uri_to_carry_tls_material() {
        let config = RabbitMqConnectionConfig::default()
            .with_tls_config(mutual_tls_config())
            .allow_insecure_plaintext_transport();

        let error = RabbitMqConnection::connect_with_config("amqp://127.0.0.1:1", &config)
            .await
            .expect_err("a closed local port must still fail to connect");

        assert_eq!(
            error.is_retryable_connection(),
            Some(true),
            "an unreachable broker may heal, so this must not be the permanent config refusal"
        );
    }

    /// A rejected certificate fails identically on every retry, so it must
    /// break the retry loop instead of burning the budget (#340). `rustls`
    /// surfaces an unknown CA, a hostname outside the SAN, an expired
    /// certificate and a refused client certificate as `InvalidData`.
    #[test]
    fn tls_validation_failures_classify_as_permanent() {
        let error: lapin::Error =
            io::Error::new(io::ErrorKind::InvalidData, "invalid peer certificate").into();

        assert!(
            !is_transient(&error),
            "a rejected certificate must not be retried"
        );
        assert_eq!(failure_kind(&error), "tls or protocol validation failure");
    }

    /// The complement: a transport hiccup on a TLS session must stay
    /// retryable, otherwise hardening the classifier would trade a hammering
    /// bug for an availability one.
    #[test]
    fn transport_failures_stay_transient_on_a_tls_session() {
        for (label, error) in [
            (
                "connection refused",
                lapin::Error::from(io::Error::from(io::ErrorKind::ConnectionRefused)),
            ),
            (
                "connection reset",
                lapin::Error::from(io::Error::from(io::ErrorKind::ConnectionReset)),
            ),
            (
                "timed out",
                lapin::Error::from(io::Error::from(io::ErrorKind::TimedOut)),
            ),
            (
                "an unclassified io failure",
                lapin::Error::from(io::Error::other("something else")),
            ),
        ] {
            assert!(
                is_transient(&error),
                "{label} may heal, so it must stay retryable"
            );
        }
    }

    /// An operator must be able to tell a certificate problem from an
    /// unreachable broker without the raw error, which can echo the URI.
    ///
    /// `BusError::Connection` renders as the fixed string `connection error`
    /// and keeps the detail in its boxed source, so the message is asserted
    /// there, which is the surface an operator actually reaches.
    #[test]
    fn connection_errors_name_the_failure_without_leaking_credentials() {
        let error = connection_error_from(
            "amqps://user:s3cr3t@broker.example.com:5671/vhost",
            &io::Error::new(io::ErrorKind::InvalidData, "invalid peer certificate").into(),
        );

        let source = std::error::Error::source(&error)
            .expect("a connection error carries its detail as a source")
            .to_string();
        assert!(
            source.contains("tls or protocol validation failure"),
            "the failure must be named, got {source}"
        );
        assert!(
            !source.contains("s3cr3t"),
            "credentials must not survive, got {source}"
        );
        assert!(source.contains("broker.example.com:5671"));
    }

    #[tokio::test]
    async fn connect_with_config_returns_connection_error_after_max_attempts() {
        let config = RabbitMqConnectionConfig::default()
            .with_retry_attempts(2)
            .with_retry_base_delay(Duration::from_millis(1));
        let result = RabbitMqConnection::connect_with_config("amqp://127.0.0.1:1", &config).await;
        let err = result.expect_err("must fail to connect");
        assert!(matches!(err, BusError::Connection { .. }));
    }

    #[tokio::test]
    async fn a_single_attempt_connect_fails_fast_on_an_unreachable_broker() {
        let started = std::time::Instant::now();
        let config = RabbitMqConnectionConfig::default().with_retry_attempts(1);
        let err = RabbitMqConnection::connect_with_config("amqp://127.0.0.1:1", &config)
            .await
            .expect_err("must fail to connect");
        assert!(matches!(err, BusError::Connection { .. }));
        // Regression guard on the supervised connect path. A refused connect
        // to a closed local port returns instantly at the TCP layer because
        // `supervised_properties` leaves auto-recovery off: there is no lapin
        // reconnection loop to turn that instant refusal into a minutes-long
        // retry. Ten seconds is far below that yet tolerant of CI noise.
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "a refused connect must fail fast, took {:?}",
            started.elapsed()
        );
    }

    #[test]
    fn the_default_configuration_carries_the_default_retry_settings() {
        let rendered = format!("{:?}", RabbitMqConnectionConfig::default());

        assert!(
            rendered.contains("retry_attempts: 5"),
            "the debug rendering must show the attempt count, got {rendered}"
        );
        assert!(
            rendered.contains("retry_base_delay: 250ms"),
            "the debug rendering must show the base delay, got {rendered}"
        );
    }

    #[test]
    fn defaults_are_sane() {
        assert_eq!(DEFAULT_RETRY_ATTEMPTS, 5);
        assert!(DEFAULT_RETRY_BASE_DELAY >= Duration::from_millis(1));
    }

    #[test]
    fn redact_uri_strips_userinfo_credentials() {
        let redacted = redact_uri("amqps://user:s3cr3t@broker.example.com:5671/vhost");
        assert!(!redacted.contains("s3cr3t"), "password must not appear");
        assert!(!redacted.contains("user"), "username must not appear");
        assert!(redacted.contains("broker.example.com:5671/vhost"));
        assert!(redacted.starts_with("amqps://***@"));
    }

    #[test]
    fn redact_uri_handles_cannot_be_a_base_uri_with_password() {
        // The classic typo: `//` missing after the scheme. amq-protocol-uri
        // echoes the whole string back in its error; redaction must not.
        let redacted = redact_uri("amqps:user:s3cr3t@host/vhost");
        assert!(
            !redacted.contains("s3cr3t"),
            "password must never survive redaction, got {redacted}"
        );
    }

    #[test]
    fn redact_uri_refuses_a_scheme_that_holds_credentials() {
        for uri in [
            "user:s3cr3t@host://broker/vhost",
            "password=s3cr3t:x host=db",
            ":s3cr3t@host",
        ] {
            assert_eq!(redact_uri(uri), "<redacted AMQP URI>", "input {uri:?}");
        }
        assert_eq!(
            redact_uri("postgresql+tls://u:s3cr3t@db:5432/app"),
            "postgresql+tls://***@db:5432/app"
        );
    }

    #[test]
    fn redact_uri_without_userinfo_keeps_host() {
        let redacted = redact_uri("amqp://localhost:5672/%2f");
        assert!(!redacted.contains("s3cr3t"));
        assert!(redacted.contains("localhost:5672"));
    }

    #[tokio::test]
    async fn connect_with_config_never_leaks_password_in_error() {
        let config = RabbitMqConnectionConfig::default()
            .with_retry_attempts(1)
            .with_retry_base_delay(Duration::from_millis(1));
        let result = RabbitMqConnection::connect_with_config(
            "amqps://user:s3cr3t@127.0.0.1:1/vhost",
            &config,
        )
        .await;
        let err = result.expect_err("must fail to connect");
        let rendered = format!("{err:?} {err}");
        // Walk the whole source chain too.
        let mut source = std::error::Error::source(&err);
        let mut chain = rendered;
        while let Some(inner) = source {
            chain.push_str(&inner.to_string());
            source = inner.source();
        }
        assert!(
            !chain.contains("s3cr3t"),
            "password must not appear anywhere in the error chain: {chain}"
        );
    }

    #[tokio::test]
    async fn connect_with_config_treats_zero_attempts_as_one() {
        // Must not panic on a caller-supplied 0; it returns a connection
        // error after a single clamped attempt against the dead broker.
        let config = RabbitMqConnectionConfig::default()
            .with_retry_attempts(0)
            .with_retry_base_delay(Duration::from_millis(1));
        let result = RabbitMqConnection::connect_with_config("amqp://127.0.0.1:1", &config).await;
        assert!(matches!(result, Err(BusError::Connection { .. })));
    }

    /// The bound must cut short a probe against an unreachable broker. Without
    /// it, `DEFAULT_RETRY_ATTEMPTS` attempts each carrying lapin's own retry
    /// budget take tens of seconds to give up (#474). Measured on a closed
    /// loopback port: 2.04 s per supervised attempt, 8.53 s per recovering one.
    #[tokio::test]
    async fn connect_recovering_gives_up_once_its_bound_elapses() {
        let probe_timeout = Duration::from_millis(100);
        let started = std::time::Instant::now();
        let err = RabbitMqConnection::connect_recovering_within(
            "amqp://127.0.0.1:1",
            probe_timeout,
            DEFAULT_SESSION_TIMEOUT,
            &RabbitMqConnectionConfig::default(),
        )
        .await
        .expect_err("a closed port must not yield a connection");
        let elapsed = started.elapsed();
        assert!(matches!(err, BusError::Connection { .. }));
        assert!(
            elapsed < Duration::from_millis(500),
            "the bound must cut the probe short, took {elapsed:?} for a {probe_timeout:?} bound"
        );
    }

    /// An unreachable broker may come back. A caller that inspects the
    /// classification before deciding to retry must not read the give-up as a
    /// permanent refusal.
    #[tokio::test]
    async fn giving_up_on_the_bound_stays_retryable() {
        let err = RabbitMqConnection::connect_recovering_within(
            "amqp://127.0.0.1:1",
            Duration::from_millis(50),
            DEFAULT_SESSION_TIMEOUT,
            &RabbitMqConnectionConfig::default(),
        )
        .await
        .expect_err("a closed port must not yield a connection");
        assert_eq!(
            err.is_retryable_connection(),
            Some(true),
            "an unreachable broker may heal, so the give-up must classify as transient"
        );
    }

    /// A loopback listener that accepts every connection and drops it at once,
    /// counting the accepts. Each connection attempt the client makes is one
    /// accept, so the count is the number of attempts, observed from the
    /// broker side with no broker running.
    struct AttemptCounter {
        port: u16,
        accepted: Arc<std::sync::atomic::AtomicUsize>,
        should_stop: Arc<std::sync::atomic::AtomicBool>,
        worker: Option<std::thread::JoinHandle<()>>,
    }

    impl AttemptCounter {
        fn start() -> Self {
            use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

            let listener =
                std::net::TcpListener::bind("127.0.0.1:0").expect("loopback listener must bind");
            listener
                .set_nonblocking(true)
                .expect("listener must become non-blocking");
            let port = listener
                .local_addr()
                .expect("listener has an address")
                .port();
            let accepted = Arc::new(AtomicUsize::new(0));
            let should_stop = Arc::new(AtomicBool::new(false));
            let worker = {
                let accepted = Arc::clone(&accepted);
                let should_stop = Arc::clone(&should_stop);
                std::thread::spawn(move || {
                    while !should_stop.load(Ordering::SeqCst) {
                        match listener.accept() {
                            Ok((stream, _peer)) => {
                                accepted.fetch_add(1, Ordering::SeqCst);
                                drop(stream);
                            }
                            Err(_) => std::thread::sleep(Duration::from_millis(2)),
                        }
                    }
                })
            };
            Self {
                port,
                accepted,
                should_stop,
                worker: Some(worker),
            }
        }

        fn uri(&self) -> String {
            format!("amqp://127.0.0.1:{}", self.port)
        }

        /// Wait, bounded, until at least `expected` attempts were accepted,
        /// then report how many were.
        async fn accepted_after_waiting_for(&self, expected: usize) -> usize {
            use std::sync::atomic::Ordering;

            let deadline = std::time::Instant::now() + Duration::from_secs(2);
            while self.accepted.load(Ordering::SeqCst) < expected
                && std::time::Instant::now() < deadline
            {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            self.accepted.load(Ordering::SeqCst)
        }
    }

    impl Drop for AttemptCounter {
        fn drop(&mut self) {
            self.should_stop
                .store(true, std::sync::atomic::Ordering::SeqCst);
            if let Some(worker) = self.worker.take() {
                let _ = worker.join();
            }
        }
    }

    #[tokio::test]
    async fn connect_retries_a_transient_failure_with_the_default_configuration() {
        let broker = AttemptCounter::start();

        let err = RabbitMqConnection::connect(&broker.uri())
            .await
            .expect_err("a listener that drops every connection must not yield a session");

        assert!(matches!(err, BusError::Connection { .. }));
        assert_eq!(
            broker.accepted_after_waiting_for(5).await,
            5,
            "the default configuration must make DEFAULT_RETRY_ATTEMPTS (5) attempts"
        );
    }

    #[tokio::test]
    async fn one_retry_attempt_makes_a_single_connection_attempt() {
        let broker = AttemptCounter::start();
        let config = RabbitMqConnectionConfig::default()
            .with_retry_attempts(1)
            .with_retry_base_delay(Duration::from_millis(1));

        let err = RabbitMqConnection::connect_with_config(&broker.uri(), &config)
            .await
            .expect_err("a listener that drops every connection must not yield a session");

        assert!(matches!(err, BusError::Connection { .. }));
        assert_eq!(
            broker.accepted_after_waiting_for(1).await,
            1,
            "with_retry_attempts(1) must make exactly one attempt"
        );
    }

    #[tokio::test]
    async fn zero_retry_attempts_is_treated_as_a_single_connection_attempt() {
        let broker = AttemptCounter::start();
        let config = RabbitMqConnectionConfig::default()
            .with_retry_attempts(0)
            .with_retry_base_delay(Duration::from_millis(1));

        let err = RabbitMqConnection::connect_with_config(&broker.uri(), &config)
            .await
            .expect_err("a listener that drops every connection must not yield a session");

        assert!(matches!(err, BusError::Connection { .. }));
        assert_eq!(
            broker.accepted_after_waiting_for(1).await,
            1,
            "with_retry_attempts(0) must still make exactly one attempt"
        );
    }

    #[test]
    fn properties_split_auto_recovery_by_role() {
        // Locks the role split at the source without a broker. The publisher
        // path must carry auto-recovery, otherwise a dropped publisher
        // connection would never heal (#334). The consumer/worker path must
        // NOT, otherwise auto-recovery keeps the consumer stream alive across
        // a drop and the worker never detects a dead broker, blocking its run
        // loop forever. ConnectionProperties has no getter, so assert through
        // its Debug rendering.
        let recovering = format!("{:?}", recovering_properties());
        assert!(
            recovering.contains("auto_recover: true"),
            "the publisher path must enable auto-recovery, got {recovering}"
        );
        let supervised = format!("{:?}", supervised_properties());
        assert!(
            supervised.contains("auto_recover: false"),
            "the consumer/worker path must leave auto-recovery off, got {supervised}"
        );
    }

    /// Every kind the retry loop must refuse to hammer (#340), asserted
    /// without a broker: lapin exposes `From<ErrorKind> for Error`, so each
    /// classification can be pinned at the unit level rather than inferred
    /// from one live handshake.
    ///
    /// `ErrorKind::InvalidProtocolVersion` is deliberately absent: its
    /// payload type lives in `amq_protocol::frame`, which lapin does not
    /// re-export, so covering it would mean pinning a second version of
    /// `amq-protocol` alongside the one lapin resolves.
    #[test]
    fn is_transient_is_false_for_permanent_kinds() {
        let permanent: [(&str, lapin::Error); 3] = [
            (
                "ACCESS_REFUSED, the shape bad credentials take",
                ErrorKind::ProtocolError(AMQPError::new(
                    AMQPErrorKind::Soft(AMQPSoftError::ACCESSREFUSED),
                    "ACCESS_REFUSED".into(),
                ))
                .into(),
            ),
            (
                "an authentication provider failure",
                ErrorKind::AuthProviderError("provider rejected the mechanism".to_owned()).into(),
            ),
            (
                "a runtime shutdown",
                ErrorKind::RuntimeShutdownError(Arc::new(std::io::Error::other("runtime gone")))
                    .into(),
            ),
        ];

        for (label, error) in permanent {
            assert!(
                !is_transient(&error),
                "{label} would fail identically on every retry, so it must classify as permanent"
            );
        }
    }

    /// The complement of the permanent list. The unlisted kind is the load
    /// bearing case: it locks the polarity of the negated match, so inverting
    /// the classifier turns a healthy retry into a refusal to connect.
    #[test]
    fn is_transient_is_true_for_transport_failures_and_unlisted_kinds() {
        let transient: [(&str, lapin::Error); 2] = [
            (
                "a TCP failure (refused, reset, timed out)",
                std::io::Error::other("connection reset").into(),
            ),
            (
                "a kind absent from the permanent list",
                ErrorKind::ChannelsLimitReached.into(),
            ),
        ];

        for (label, error) in transient {
            assert!(
                is_transient(&error),
                "{label} may heal, so a retry or auto-recovery must be given a chance"
            );
        }
    }
}
