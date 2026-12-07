//! `redact_uri` must never echo the userinfo of the URI it redacts.
//!
//! Every non-placeholder output has the shape `scheme://***@rest`, where
//! `scheme` is an RFC 3986 scheme that prefixes the input and `rest` is a
//! suffix of the input holding no `@`. When the input carries an `@`, `rest`
//! therefore lies entirely after its last `@`, so no byte of the userinfo
//! (which ends at that `@`) can reach the output.
#![no_main]

use hexeract_bus_rabbitmq::redact_uri;
use libfuzzer_sys::fuzz_target;

const PLACEHOLDER: &str = "<redacted AMQP URI>";

fuzz_target!(|uri: &str| {
    let out = redact_uri(uri);
    if out == PLACEHOLDER {
        return;
    }
    let (scheme, rest) = out
        .split_once("://***@")
        .unwrap_or_else(|| panic!("unexpected shape {out:?} for {uri:?}"));
    assert!(
        !scheme.is_empty()
            && scheme.starts_with(|c: char| c.is_ascii_alphabetic())
            && scheme
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '+' | '-' | '.')),
        "scheme {scheme:?} is not an RFC 3986 scheme, input {uri:?}"
    );
    assert!(uri.starts_with(scheme), "scheme not a prefix of {uri:?}");
    assert!(!rest.is_empty(), "empty host for {uri:?}");
    assert!(!rest.contains('@'), "userinfo leaked: {out:?} from {uri:?}");
    assert!(uri.ends_with(rest), "host not a suffix of {uri:?}");
    if let Some((_, after_last_at)) = uri.rsplit_once('@') {
        assert_eq!(rest, after_last_at, "host must follow the last '@'");
    }
});
