//! Whether an unauthenticated envelope may reach a handler.

use std::time::Duration;

use super::identity::Audience;

/// Minimum delay between two key-source refreshes.
pub const DEFAULT_KEY_REFRESH_INTERVAL: Duration = Duration::from_secs(30);

/// Floor of the key-refresh interval: a shorter value, zero included, is
/// raised to it by [`EnvelopeSecurityConfig::with_key_refresh_interval`].
pub const MIN_KEY_REFRESH_INTERVAL: Duration = Duration::from_secs(1);

/// What a consumer does with an envelope carrying no valid signature.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[non_exhaustive]
pub enum VerificationPolicy {
    /// Refuse any envelope that is not authenticated. The default.
    #[default]
    Required,

    /// Accept unauthenticated envelopes.
    ///
    /// Deliberately verbose: it disables the only defense against a forged
    /// message, and mirrors the transport-level opt-out
    /// `allow_insecure_plaintext_transport`. Intended for local development.
    AllowInsecureUnauthenticatedEnvelopes,
}

impl VerificationPolicy {
    /// Whether this policy accepts an envelope that carries no signature.
    ///
    /// The match below carries no wildcard arm on purpose: this type is
    /// `#[non_exhaustive]`, so only this crate, the owner of the enum, can
    /// ever make the match exhaustive. A consumer crate matching on
    /// [`VerificationPolicy`] cannot do the same and is forced into a
    /// catch-all whose side it must guess; deciding that side here, once,
    /// removes the guess. Adding a variant to this enum therefore breaks
    /// this function's compilation until someone states explicitly whether
    /// the new policy lets an unauthenticated envelope through, which is the
    /// property this method exists to pin down.
    #[must_use]
    pub fn allows_unauthenticated_envelopes(self) -> bool {
        match self {
            Self::Required => false,
            Self::AllowInsecureUnauthenticatedEnvelopes => true,
        }
    }
}

/// Envelope security settings of one consumer.
///
/// Built with [`EnvelopeSecurityConfig::new`], which takes the first accepted
/// audience, then adjusted with the `with_*` methods, each consuming and
/// returning `Self`: the construction style of every configuration type in
/// the workspace.
///
/// There is no [`Default`]: the default policy is
/// [`VerificationPolicy::Required`], and a consumer that requires
/// verification but accepts no audience would refuse every envelope. Taking
/// the first audience in the constructor makes that configuration impossible
/// to build, so no later check is needed and none can be forgotten.
///
/// ```
/// use std::time::Duration;
///
/// use hexeract_bus::{Audience, EnvelopeSecurityConfig, VerificationPolicy};
///
/// let config = EnvelopeSecurityConfig::new(Audience::new("ledger-service")?)
///     .with_accepted_audience(Audience::new("audit-service")?)
///     .with_key_refresh_interval(Duration::from_secs(60));
///
/// assert_eq!(config.policy(), VerificationPolicy::Required);
/// assert_eq!(config.accepted_audiences().len(), 2);
/// # Ok::<(), hexeract_bus::EnvelopeSecurityError>(())
/// ```
#[derive(Debug, Clone)]
pub struct EnvelopeSecurityConfig {
    policy: VerificationPolicy,
    accepted_audiences: Vec<Audience>,
    key_refresh_interval: Duration,
}

impl EnvelopeSecurityConfig {
    /// Accept envelopes addressed to `audience`, under
    /// [`VerificationPolicy::Required`] and a key-refresh interval of
    /// [`DEFAULT_KEY_REFRESH_INTERVAL`].
    #[must_use]
    pub fn new(audience: Audience) -> Self {
        Self {
            policy: VerificationPolicy::default(),
            accepted_audiences: vec![audience],
            key_refresh_interval: DEFAULT_KEY_REFRESH_INTERVAL,
        }
    }

    /// Set the verification policy.
    #[must_use]
    pub fn with_policy(mut self, policy: VerificationPolicy) -> Self {
        self.policy = policy;
        self
    }

    /// Also accept envelopes addressed to `audience`.
    #[must_use]
    pub fn with_accepted_audience(mut self, audience: Audience) -> Self {
        self.accepted_audiences.push(audience);
        self
    }

    /// Override the minimum delay between two key-source refreshes.
    ///
    /// This interval bounds how many times a stream of envelopes carrying an
    /// unrecognized key identifier can force the key source to reload, which
    /// otherwise turns into a network call against a vault on every such
    /// envelope. A value below [`MIN_KEY_REFRESH_INTERVAL`], zero included,
    /// is raised to it: a zero interval would remove that bound entirely.
    #[must_use]
    pub fn with_key_refresh_interval(mut self, interval: Duration) -> Self {
        self.key_refresh_interval = interval.max(MIN_KEY_REFRESH_INTERVAL);
        self
    }

    /// The configured policy.
    #[must_use]
    pub fn policy(&self) -> VerificationPolicy {
        self.policy
    }

    /// The audiences this consumer accepts an envelope for. Never empty.
    #[must_use]
    pub fn accepted_audiences(&self) -> &[Audience] {
        &self.accepted_audiences
    }

    /// Minimum delay between two key-source refreshes.
    #[must_use]
    pub fn key_refresh_interval(&self) -> Duration {
        self.key_refresh_interval
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn audience() -> Audience {
        Audience::new("ledger-service").expect("valid audience")
    }

    #[test]
    fn verification_is_required_by_default() {
        assert_eq!(VerificationPolicy::default(), VerificationPolicy::Required);
    }

    #[test]
    fn a_required_policy_refuses_unauthenticated_envelopes() {
        assert!(!VerificationPolicy::Required.allows_unauthenticated_envelopes());
    }

    #[test]
    fn the_named_opt_out_allows_unauthenticated_envelopes() {
        assert!(
            VerificationPolicy::AllowInsecureUnauthenticatedEnvelopes
                .allows_unauthenticated_envelopes()
        );
    }

    #[test]
    fn a_new_configuration_requires_verification_for_its_audience() {
        let config = EnvelopeSecurityConfig::new(audience());

        assert_eq!(config.policy(), VerificationPolicy::Required);
        assert_eq!(config.accepted_audiences(), [audience()]);
    }

    #[test]
    fn the_opt_out_keeps_the_declared_audience() {
        let config = EnvelopeSecurityConfig::new(audience())
            .with_policy(VerificationPolicy::AllowInsecureUnauthenticatedEnvelopes);

        assert_eq!(
            config.policy(),
            VerificationPolicy::AllowInsecureUnauthenticatedEnvelopes
        );
        assert_eq!(config.accepted_audiences(), [audience()]);
    }

    #[test]
    fn the_key_refresh_interval_defaults_to_thirty_seconds() {
        let config = EnvelopeSecurityConfig::new(audience());

        assert_eq!(config.key_refresh_interval(), DEFAULT_KEY_REFRESH_INTERVAL);
        assert_eq!(DEFAULT_KEY_REFRESH_INTERVAL, Duration::from_secs(30));
    }

    #[test]
    fn every_declared_audience_is_kept() {
        let config = EnvelopeSecurityConfig::new(audience())
            .with_accepted_audience(Audience::new("audit-service").expect("valid audience"));

        assert_eq!(config.accepted_audiences().len(), 2);
    }

    #[test]
    fn a_zero_key_refresh_interval_is_raised_to_the_floor() {
        let config =
            EnvelopeSecurityConfig::new(audience()).with_key_refresh_interval(Duration::ZERO);

        assert_eq!(config.key_refresh_interval(), MIN_KEY_REFRESH_INTERVAL);
        assert!(!config.key_refresh_interval().is_zero());
    }

    #[test]
    fn an_interval_below_the_floor_is_raised_and_one_above_is_kept() {
        let below = EnvelopeSecurityConfig::new(audience())
            .with_key_refresh_interval(Duration::from_millis(10));
        let above = EnvelopeSecurityConfig::new(audience())
            .with_key_refresh_interval(Duration::from_secs(5));

        assert_eq!(below.key_refresh_interval(), MIN_KEY_REFRESH_INTERVAL);
        assert_eq!(above.key_refresh_interval(), Duration::from_secs(5));
    }
}
