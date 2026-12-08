# Getting started

This page takes a new contributor from a fresh clone to a green local test run. If you want to use Hexeract in your own service instead, go straight to the quick starts at the end of this page.

## Prerequisites

- **Rust through `rustup`.** The toolchain is pinned in `rust-toolchain.toml` (1.94.0, with `rustfmt` and `clippy`). `rustup` installs it automatically the first time you run `cargo` in the repository. The minimum supported version is set by the [MSRV policy](MSRV_POLICY.md).
- **Docker**, only for the integration tests and most examples. They start PostgreSQL, MySQL and RabbitMQ in containers. The default test run does not need Docker.
- **`lefthook`** and **`cocogitto`** (`cog`), for the git hooks described below. They are recommended, not required to build.

## Clone and build

```bash
git clone https://github.com/nubster-opensources/hexeract.git
cd hexeract

# Installs the pinned toolchain if it is missing and prints it
rustup show

cargo build --workspace --all-features
```

## Run the tests

The default test run covers unit tests, doctests and the integration tests that need no external service:

```bash
cargo test --workspace --all-features
```

Tests that need a broker or a database are marked `#[ignore = "requires Docker"]`. With a running Docker daemon, run them with:

```bash
cargo test --workspace --all-features -- --ignored
```

The examples in `crates/hexeract-examples` check their own output. The first one runs the mediator alone; the others, from `02_outbox_transactional` onwards, need Docker:

```bash
cargo run --example 01_command_handler -p hexeract-examples
cargo run --example 03_bus_pubsub -p hexeract-examples
```

On Windows, the full test run can fail to compile with `os error 1455` because the paging file is too small. Re-run it with `CARGO_BUILD_JOBS=2`.

## Match the CI gate locally

CI rejects a pull request on any of these checks. Run them before you push:

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo test --workspace --all-features
```

`lefthook install` sets them up as a pre-commit hook. The same configuration adds a commit-msg hook that runs `cog verify`, which enforces Conventional Commits.

## Find your way around

| Crate | Role |
| --- | --- |
| `hexeract-core` | Message traits, envelope, errors and the middleware contract |
| `hexeract-mediator` | In-process dispatch of commands, queries and notifications |
| `hexeract-middleware` | Built-in tracing and timeout middlewares |
| `hexeract-macros` | The `#[handler]` attribute macro |
| `hexeract-outbox`, `hexeract-outbox-sql` | Transactional outbox and its SQL stores |
| `hexeract-bus`, `hexeract-bus-rabbitmq` | Message bus, request/reply and the RabbitMQ transport |
| `hexeract-scheduler`, `hexeract-scheduler-sql` | Durable scheduling and its SQL stores |
| `hexeract-cli` | The `hexeract` command-line tool |
| `hexeract` | Facade crate that re-exports the others behind features |

[Workspace overview](architecture/overview.md) shows how the crates depend on one another. The design notes for the [mediator](design/mediator.md) and the [outbox](design/outbox-mvp-requirements.md) record why these features are built the way they are.

Before you open a pull request, read [CONTRIBUTING.md](../CONTRIBUTING.md): until v1.0, design changes are discussed before any code is written. Also read the [SemVer policy](SEMVER_POLICY.md), which states what counts as a breaking change.

## Quick starts

To use Hexeract in a service, start with the feature you need:

- [Mediator quick start](getting-started/mediator-quick-start.md)
- [Outbox quick start](getting-started/outbox-quick-start.md)
- [Bus quick start](getting-started/bus-quick-start.md)
- [Scheduler quick start](getting-started/scheduler-quick-start.md)
