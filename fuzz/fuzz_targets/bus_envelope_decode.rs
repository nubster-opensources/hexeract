//! Decoding an untrusted bus payload never panics or overflows the stack,
//! and whatever it accepts round-trips through a fresh envelope.
#![no_main]

use std::collections::HashMap;
use std::time::SystemTime;

use hexeract_bus::BusEnvelope;
use hexeract_bus::Message;
use libfuzzer_sys::fuzz_target;
use serde::Deserialize;
use serde::Serialize;
use uuid::Uuid;

/// Recursive on purpose: deep nesting must hit `serde_json`'s recursion
/// limit, not the stack.
#[derive(Debug, PartialEq, Serialize, Deserialize)]
struct Node {
    id: u64,
    label: Option<String>,
    tags: HashMap<String, String>,
    kind: Kind,
    children: Vec<Node>,
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
enum Kind {
    Leaf,
    Weighted(f32),
    Named { name: String },
}

impl Message for Node {
    const MESSAGE_TYPE: &'static str = "fuzz.node";
}

fuzz_target!(|payload: &[u8]| {
    let envelope = BusEnvelope::restore(
        Uuid::nil(),
        Node::MESSAGE_TYPE.to_owned(),
        payload.to_vec(),
        Uuid::nil(),
        None,
        HashMap::new(),
        SystemTime::UNIX_EPOCH,
    );
    let Ok(node) = envelope.decode::<Node>() else {
        return;
    };
    let fresh = BusEnvelope::new(Uuid::nil(), &node).expect("a decoded value re-encodes");
    let again = fresh.decode::<Node>().expect("a re-encoded value decodes");
    // `f32` NaN is not equal to itself; compare through JSON instead.
    assert_eq!(
        serde_json::to_vec(&node).ok(),
        serde_json::to_vec(&again).ok()
    );
});
