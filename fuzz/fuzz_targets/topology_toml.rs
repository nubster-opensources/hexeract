//! `hexeract bus declare --topology FILE` never panics on a hostile file.
//!
//! The CLI ships no library target, so its self-contained topology module is
//! compiled here directly.
#![no_main]

#[path = "../../crates/hexeract-cli/src/commands/bus/topology.rs"]
#[allow(dead_code)]
mod topology;

use libfuzzer_sys::fuzz_target;

fuzz_target!(|raw: &str| {
    if let Ok((exchanges, queues, bindings)) = topology::parse(raw) {
        // Accepted values went through the `hexeract-bus` validators.
        assert!(exchanges.iter().all(|e| !e.name.is_empty()));
        assert!(queues.iter().all(|q| !q.name.is_empty()));
        assert!(
            bindings
                .iter()
                .all(|b| !b.queue.is_empty() && !b.exchange.is_empty())
        );
    }
});
