//! Wire constants of the request-reply protocol.
//!
//! Every header prefixed `x-hexeract-` is reserved by the framework: an
//! application must not write one of its own. `BusEnvelope::with_headers`
//! rejects application headers in this namespace, and outbound adapters can
//! revalidate the public application-header map before publishing. Protocol
//! headers remain separate from that map. The protocol version travels in the
//! message rather than in the channel, so two versions can coexist on the
//! same topology during a progressive rollout.

/// Prefix reserved for framework protocol headers.
pub const RESERVED_HEADER_PREFIX: &str = "x-hexeract-";

/// Whether `key` belongs to the framework-reserved protocol namespace.
#[must_use]
pub fn is_reserved_header(key: &str) -> bool {
    key.get(..RESERVED_HEADER_PREFIX.len())
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case(RESERVED_HEADER_PREFIX))
}

/// Header carrying the protocol version of a request or a reply.
pub const PROTOCOL_VERSION_HEADER: &str = "x-hexeract-protocol-version";
/// Protocol version implemented by this crate.
pub const PROTOCOL_VERSION: u32 = 1;
/// Header carrying the unique identity of one request-reply call.
pub const REQUEST_ID_HEADER: &str = "x-hexeract-request-id";
/// Header carrying the reply status on a response envelope.
pub const REPLY_STATUS_HEADER: &str = "x-hexeract-reply-status";
/// Value of [`REPLY_STATUS_HEADER`] for a successful reply.
pub const REPLY_STATUS_OK: &str = "ok";
/// Value of [`REPLY_STATUS_HEADER`] for a failed reply.
pub const REPLY_STATUS_ERROR: &str = "error";
/// Sentinel `message_type` stamped on an error reply envelope.
pub const REPLY_ERROR_MESSAGE_TYPE: &str = "hexeract.rpc.error";
/// Header carrying the absolute request deadline, as a decimal count of Unix
/// milliseconds in UTC.
///
/// One instant has exactly one rendering in this form, which keeps the
/// canonical representation stable for envelope authentication. Optional: a
/// request without this header is served with no deadline.
pub const DEADLINE_HEADER: &str = "x-hexeract-deadline";

/// Reserved header names this module allows a formatter to disclose.
///
/// Only the names are disclosable, never the values: a formatter naming a
/// header says that the envelope carries it, and stops there. A reserved name
/// absent from this list is read off the wire without being understood, so it
/// is counted rather than printed, and an untrusted string never reaches a log
/// line.
///
/// Adding a header constant above means deciding here whether its presence is
/// safe to announce. The list is exhaustive by test, not by convention.
pub const DISCLOSABLE_HEADER_NAMES: &[&str] = &[
    PROTOCOL_VERSION_HEADER,
    REQUEST_ID_HEADER,
    REPLY_STATUS_HEADER,
    DEADLINE_HEADER,
];

/// Read the protocol version announced by an envelope.
///
/// Returns `None` when the header is absent or cannot be parsed. Both cases
/// are treated as unsupported by callers: a peer that does not announce a
/// version does not speak this protocol.
#[must_use]
pub fn read_protocol_version(envelope: &crate::BusEnvelope) -> Option<u32> {
    envelope.header(PROTOCOL_VERSION_HEADER)?.parse().ok()
}

/// Read and judge the deadline announced by an envelope.
///
/// `now` is supplied by the caller rather than read here, so the judgement
/// is a pure function of its inputs and can be tested without touching the
/// system clock. The responder passes `SystemTime::now()`; that call is the
/// one wall-clock reading of an inbound request.
#[must_use]
pub fn read_deadline(
    envelope: &crate::BusEnvelope,
    now: std::time::SystemTime,
) -> crate::deadline::DeadlineReading {
    let Some(raw) = envelope.header(DEADLINE_HEADER) else {
        return crate::deadline::DeadlineReading::Invalid(
            crate::deadline::DeadlineViolation::Missing,
        );
    };
    match raw.parse::<crate::deadline::Deadline>() {
        Ok(deadline) => deadline.anchor(now),
        Err(violation) => crate::deadline::DeadlineReading::Invalid(violation),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::time::{Duration, SystemTime};

    use super::*;
    use crate::BusEnvelope;
    use crate::deadline::{Deadline, DeadlineReading, DeadlineViolation};
    use uuid::Uuid;

    fn request_envelope() -> BusEnvelope {
        BusEnvelope::restore(
            Uuid::nil(),
            "test.request".to_owned(),
            Vec::new(),
            Uuid::nil(),
            None,
            HashMap::default(),
            std::time::SystemTime::UNIX_EPOCH,
        )
    }

    #[test]
    fn headers_live_in_the_reserved_namespace() {
        for header in [
            PROTOCOL_VERSION_HEADER,
            REQUEST_ID_HEADER,
            REPLY_STATUS_HEADER,
            DEADLINE_HEADER,
        ] {
            assert!(
                header.starts_with("x-hexeract-"),
                "{header} escapes the reserved namespace"
            );
        }
    }

    #[test]
    fn every_protocol_header_is_disclosable_by_name() {
        for header in [
            PROTOCOL_VERSION_HEADER,
            REQUEST_ID_HEADER,
            REPLY_STATUS_HEADER,
            DEADLINE_HEADER,
        ] {
            assert!(
                DISCLOSABLE_HEADER_NAMES.contains(&header),
                "{header} is absent from DISCLOSABLE_HEADER_NAMES, so a formatter \
                 counts it instead of naming it"
            );
        }
    }

    #[test]
    fn the_disclosable_list_holds_exactly_the_protocol_headers() {
        assert_eq!(
            DISCLOSABLE_HEADER_NAMES.len(),
            4,
            "a header constant was added or removed above without deciding here \
             whether its presence is safe to announce. Rust cannot enumerate a \
             module's constants, so this count is the only guard there is"
        );
        for header in DISCLOSABLE_HEADER_NAMES {
            assert!(
                is_reserved_header(header),
                "{header} escapes the reserved namespace"
            );
        }
    }

    #[test]
    fn reserved_namespace_is_ascii_case_insensitive() {
        for key in [
            "x-hexeract-request-id",
            "X-Hexeract-Request-Id",
            "X-HEXERACT-future",
        ] {
            assert!(is_reserved_header(key), "{key} must be reserved");
        }
        assert!(!is_reserved_header("x-hexeract"));
        assert!(!is_reserved_header("x-hexeractx-request-id"));
    }

    #[test]
    fn request_wire_fields_do_not_occupy_application_headers() {
        let mut envelope = request_envelope();
        envelope.insert_protocol_header(REQUEST_ID_HEADER, "request-1".to_owned());
        envelope.insert_protocol_header(PROTOCOL_VERSION_HEADER, PROTOCOL_VERSION.to_string());

        assert!(envelope.headers.keys().all(|key| !is_reserved_header(key)));
        assert_eq!(envelope.header(REQUEST_ID_HEADER), Some("request-1"));
        assert_eq!(envelope.header(PROTOCOL_VERSION_HEADER), Some("1"));
        assert_eq!(read_protocol_version(&envelope), Some(1));
    }

    #[test]
    fn missing_version_reads_as_none() {
        assert_eq!(read_protocol_version(&request_envelope()), None);
    }

    #[test]
    fn unparsable_version_reads_as_none() {
        let mut envelope = request_envelope();
        envelope.insert_protocol_header(PROTOCOL_VERSION_HEADER, "v1".to_owned());
        assert_eq!(read_protocol_version(&envelope), None);
    }

    #[test]
    fn a_request_without_a_deadline_header_reads_as_missing() {
        let envelope = request_envelope();

        assert_eq!(
            read_deadline(&envelope, SystemTime::UNIX_EPOCH),
            DeadlineReading::Invalid(DeadlineViolation::Missing)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_future_deadline_header_reads_as_live() {
        let now = SystemTime::UNIX_EPOCH + Duration::from_secs(1_000);
        let mut envelope = request_envelope();
        envelope.insert_protocol_header(
            DEADLINE_HEADER,
            Deadline::from_wall_clock(now, Duration::from_secs(30)).to_string(),
        );

        assert!(matches!(
            read_deadline(&envelope, now),
            DeadlineReading::Live(_)
        ));
    }

    #[test]
    fn an_elapsed_deadline_header_reads_as_expired() {
        let now = SystemTime::UNIX_EPOCH + Duration::from_secs(1_000);
        let mut envelope = request_envelope();
        envelope.insert_protocol_header(
            DEADLINE_HEADER,
            Deadline::from_wall_clock(now, Duration::ZERO).to_string(),
        );

        assert_eq!(
            read_deadline(&envelope, now + Duration::from_secs(5)),
            DeadlineReading::Expired
        );
    }

    #[test]
    fn an_unparsable_deadline_header_reads_as_invalid() {
        let mut envelope = request_envelope();
        envelope.insert_protocol_header(DEADLINE_HEADER, "yesterday".to_owned());

        assert_eq!(
            read_deadline(&envelope, SystemTime::UNIX_EPOCH),
            DeadlineReading::Invalid(DeadlineViolation::Unreadable)
        );
    }
}
