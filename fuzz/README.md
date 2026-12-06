# Fuzz targets

[`cargo fuzz`](https://github.com/rust-fuzz/cargo-fuzz) targets for the
parsers that read attacker-influenced input. The crate sits outside the
workspace because libFuzzer needs a nightly toolchain.

| Target | Parser | Property checked |
|---|---|---|
| `redact_uri` | `hexeract_bus_rabbitmq::redact_uri` | No byte of the userinfo ever reaches the output |
| `bus_envelope_decode` | `BusEnvelope::decode` | No panic or stack overflow; accepted payloads round-trip |
| `outbox_envelope_decode` | `OutboxEnvelope::decode` | Same, for outbox events |
| `topology_toml` | `hexeract bus declare --topology` | No panic; accepted values passed `hexeract-bus` validation |
| `sqlite_timestamp` | outbox and scheduler `parse_sqlite_utc` | No panic; both parsers agree |

## Running

```sh
rustup toolchain install nightly
cargo install cargo-fuzz --locked
cd fuzz
cargo +nightly fuzz run redact_uri -- -max_total_time=60
```

A failure writes a minimized reproducer to `artifacts/<target>/`; replay it
with `cargo +nightly fuzz run <target> artifacts/<target>/<file>`.

The weekly [`Fuzz` workflow](../.github/workflows/fuzz.yml) runs every target
for five minutes and uploads reproducers when one fails. It can also be started
by hand with a custom duration.

## Reaching crate-private parsers

`cargo fuzz` compiles every crate with `--cfg fuzzing`. A crate exposes a
private parser to the targets through a `#[doc(hidden)] pub mod fuzzing`
gated on that cfg, so it never becomes part of the published API. The CLI has
no library target: its topology module has no `crate::` dependency and the
target compiles it directly through `#[path]`.
