//! The SQLite `TEXT` timestamp parsers of the outbox and the scheduler read
//! rows any database writer can fill. They must never panic and must agree
//! with each other on every input.
#![no_main]

use hexeract_outbox_sql::fuzzing::parse_sqlite_utc as outbox_parse;
use hexeract_scheduler_sql::fuzzing::parse_sqlite_utc as scheduler_parse;
use libfuzzer_sys::fuzz_target;

fuzz_target!(|text: &str| {
    let outbox = outbox_parse(text);
    let scheduler = scheduler_parse(text);
    assert_eq!(
        outbox.as_ref().ok(),
        scheduler.as_ref().ok(),
        "the two parsers disagree on {text:?}"
    );
});
