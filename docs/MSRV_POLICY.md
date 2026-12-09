# Minimum Supported Rust Version (MSRV) policy

The current MSRV is **Rust 1.94** (stable channel).

The MSRV is pinned in `rust-toolchain.toml` at the repository root and declared in every workspace crate via `rust-version = "1.94"` (or `rust-version.workspace = true`). The `hexeract-umbrella-tests` integration-test crate inherits the MSRV through the workspace table.

## How the MSRV evolves

- Hexeract does not commit to supporting Rust versions older than 1.94.
- An MSRV bump is treated as a **minor** version bump per the [semver policy](SEMVER_POLICY.md). For example, raising the MSRV from 1.94 to 1.96 ships in a `0.X.0` release (or `X.0.0` once at 1.0).
- The current MSRV is documented in CHANGELOG.md under the `Changed` section of the release that bumps it.

## Why we pick the floor we pick

- **1.94** is the floor set by the v0.7.0 dependency upgrades (`sqlx` 0.9, which closes RUSTSEC-2026-0459, and `ed25519-dalek` 3; see the CHANGELOG). It is ahead of the August 2026 [Nubster open source fleet baseline](https://github.com/nubster-opensources/.github/blob/main/docs/MSRV_POLICY.md) (1.89).
- The baseline is reviewed in February and August. Hexeract may move ahead of it only for a concrete language, dependency, correctness, or security requirement.

## How we verify the MSRV in CI

The repository CI pins `rust-toolchain.toml` to `1.94.0`. The `Format`, `Clippy` and `Build and test` jobs all run on this exact toolchain, which guarantees that nothing newer slips in. A dedicated `MSRV check` job in `ci.yml` runs `cargo +1.94 check --workspace --all-features` to catch regressions introduced by dependency updates, including code behind optional features.

## Downstream impact

If you depend on a Hexeract crate, the dependency resolver will refuse to compile your project on a Rust version older than the MSRV. In your `Cargo.toml`, you can pin a lower MSRV than ours only if you also pin Hexeract to a version that supports it, which is documented per release in CHANGELOG.md.
