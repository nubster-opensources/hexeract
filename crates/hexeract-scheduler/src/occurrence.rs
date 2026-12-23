use std::time::Duration;
use std::time::SystemTime;
use std::time::UNIX_EPOCH;

use uuid::Uuid;

/// Namespace UUID for deriving occurrence identifiers.
///
/// A fixed, application-specific namespace keeps [`OccurrenceId::derive`]
/// stable across processes and releases.
const OCCURRENCE_NAMESPACE: Uuid = Uuid::from_bytes([
    0x6b, 0x9d, 0x1c, 0x2e, 0x7a, 0x44, 0x4f, 0x8e, 0x9c, 0x10, 0x2d, 0x3b, 0x4c, 0x5d, 0x6e, 0x7f,
]);

/// Nanoseconds in one millisecond, the coarsest precision a backend keeps.
const NANOS_PER_MILLI: u32 = 1_000_000;

/// Round `instant` down to the millisecond, the precision every storage
/// backend preserves.
///
/// Rounds towards the past on both sides of the epoch, like the backends do.
/// An instant too close to the earliest representable one is returned as is.
pub(crate) fn floor_to_millis(instant: SystemTime) -> SystemTime {
    let excess = match instant.duration_since(UNIX_EPOCH) {
        Ok(elapsed) => elapsed.subsec_nanos() % NANOS_PER_MILLI,
        Err(before_epoch) => {
            let magnitude = before_epoch.duration().subsec_nanos() % NANOS_PER_MILLI;
            (NANOS_PER_MILLI - magnitude) % NANOS_PER_MILLI
        }
    };
    instant
        .checked_sub(Duration::from_nanos(u64::from(excess)))
        .unwrap_or(instant)
}

/// Stable identity of a single firing of a schedule.
///
/// Derived deterministically from the schedule identifier and the instant
/// the firing is due, so the same occurrence always maps to the same id.
/// Downstream consumers use it as the deduplication key under the
/// at-least-once delivery contract: a redelivered occurrence carries the
/// same [`OccurrenceId`], letting sinks discard the duplicate.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct OccurrenceId(Uuid);

impl OccurrenceId {
    /// Derive the stable identifier of the occurrence due at `scheduled_for`
    /// for the schedule `schedule_id`.
    ///
    /// The derivation is a `UUIDv5` over the schedule identifier and the
    /// signed offset of `scheduled_for` from the Unix epoch, rounded down to
    /// the millisecond. Storage backends keep less precision than
    /// [`SystemTime`], so the rounding makes the identifier computed before a
    /// message is stored equal to the one computed after it is read back. Two
    /// instants within the same millisecond therefore share an identifier.
    ///
    /// The derivation is stable across processes and never panics, including
    /// for instants before the epoch.
    #[must_use]
    pub fn derive(schedule_id: Uuid, scheduled_for: SystemTime) -> Self {
        let (sign, nanos) = match floor_to_millis(scheduled_for).duration_since(UNIX_EPOCH) {
            Ok(elapsed) => (1u8, elapsed.as_nanos()),
            Err(before_epoch) => (0u8, before_epoch.duration().as_nanos()),
        };
        let mut name = Vec::with_capacity(size_of::<Uuid>() + 1 + size_of::<u128>());
        name.extend_from_slice(schedule_id.as_bytes());
        name.push(sign);
        name.extend_from_slice(&nanos.to_be_bytes());
        Self(Uuid::new_v5(&OCCURRENCE_NAMESPACE, &name))
    }

    /// Return the underlying `UUID`.
    #[must_use]
    pub fn as_uuid(&self) -> Uuid {
        self.0
    }
}

#[cfg(test)]
mod tests {
    use super::OccurrenceId;
    use std::time::{Duration, UNIX_EPOCH};
    use uuid::Uuid;

    #[test]
    fn derive_is_deterministic_for_same_inputs() {
        let id = Uuid::from_u128(1);
        let at = UNIX_EPOCH + Duration::from_secs(1_000);
        assert_eq!(OccurrenceId::derive(id, at), OccurrenceId::derive(id, at));
    }

    #[test]
    fn derive_differs_when_scheduled_for_differs() {
        let id = Uuid::from_u128(1);
        let a = UNIX_EPOCH + Duration::from_secs(1_000);
        let b = UNIX_EPOCH + Duration::from_secs(2_000);
        assert_ne!(OccurrenceId::derive(id, a), OccurrenceId::derive(id, b));
    }

    #[test]
    fn derive_differs_when_schedule_id_differs() {
        let at = UNIX_EPOCH + Duration::from_secs(1_000);
        assert_ne!(
            OccurrenceId::derive(Uuid::from_u128(1), at),
            OccurrenceId::derive(Uuid::from_u128(2), at),
        );
    }

    #[test]
    fn as_uuid_exposes_a_non_nil_identifier() {
        let occurrence =
            OccurrenceId::derive(Uuid::from_u128(7), UNIX_EPOCH + Duration::from_secs(42));
        assert_ne!(occurrence.as_uuid(), Uuid::nil());
    }

    #[test]
    fn derive_ignores_precision_a_backend_does_not_keep() {
        let id = Uuid::from_u128(1);
        let stored = UNIX_EPOCH + Duration::from_millis(1_000_123);
        let expected = OccurrenceId::derive(id, stored);
        for lost_nanos in [1_000, 456_000, 456_789, 999_999] {
            let requested = stored + Duration::from_nanos(lost_nanos);
            assert_eq!(OccurrenceId::derive(id, requested), expected);
        }
        assert_ne!(
            OccurrenceId::derive(id, stored + Duration::from_millis(1)),
            expected
        );
    }

    #[test]
    fn derive_floors_instants_before_the_epoch() {
        let id = Uuid::from_u128(1);
        let stored = UNIX_EPOCH - Duration::from_millis(5);
        // Whole microseconds: `SystemTime` counts in 100 ns steps on Windows.
        let requested = stored + Duration::from_micros(1);
        assert_eq!(
            OccurrenceId::derive(id, requested),
            OccurrenceId::derive(id, stored)
        );
        assert_ne!(
            OccurrenceId::derive(id, stored - Duration::from_micros(1)),
            OccurrenceId::derive(id, stored)
        );
    }

    /// Identifiers already recorded by consumers must survive an upgrade.
    #[test]
    fn derive_keeps_the_identifier_of_a_millisecond_instant() {
        let at = UNIX_EPOCH + Duration::from_millis(1_750_000_000_123);
        assert_eq!(
            OccurrenceId::derive(Uuid::from_u128(7), at)
                .as_uuid()
                .to_string(),
            "df8ad88c-a239-518e-adc0-e25ee850ec46"
        );
    }
}
