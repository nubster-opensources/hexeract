# Contributing to Hexeract

Hexeract is currently in **alpha** (v0.7.0): Outbox, Bus, Mediator, the durable Scheduler and secure Request/Reply are shipped on crates.io, with Sagas still ahead on the roadmap. The repository is public on [nubster-opensources/hexeract](https://github.com/nubster-opensources/hexeract) and contributions are welcome.

## Conventions

Hexeract follows the Nubster general coding standards documented in [nubster-docs](https://github.com/nubster-opensources/nubster-docs/tree/main/docs/reference/coding-standards). In short:

- **Trunk-Based Development**, feature branches `feature/<issue>-<slug>` from `main`, never commit directly on `main`.
- **Conventional Commits**, all commit messages follow the `type(scope): description` format, enforced by `cog verify` in the commit-msg hook.
- **Rust style**, workspace lints `clippy::all` and `clippy::pedantic` set to `deny`, MSRV pinned in `rust-toolchain.toml` and `Cargo.toml`.
- **No competitor mentions**, the source code, commit messages, pull requests and documentation never name competing tools.
- **English on the public API, French on internal artifacts**, rustdoc comments and public types are written in English; commit messages and issues are written in French; all documentation shipped in the repository is written in English.

## Local setup

```bash
# Pin the Rust toolchain via rustup
rustup show

# Install local git hooks
lefthook install

# Run tests
cargo test --workspace --all-features
```

On Windows, the full test gate can fail during compilation with `os error 1455`: the paging file is too small for the operation. This is a host memory limit, not a test failure, and the same command passes on the same code once the build parallelism is bounded: re-run it with `CARGO_BUILD_JOBS=2`.

## Automated review of pull requests

A pull request opened from a branch of this repository has its diff, title and description sent to an external AI model for review, after a secret scan has passed. Pull requests from forks are not sent. [SECURITY.md](SECURITY.md#ai-assisted-pull-request-review) details what is sent, where, and what to do if a secret slips through. Never put credentials, tokens or private data in a commit or a pull request description.

## Discussion before code

Until v1.0, all design decisions go through a `discussion/` thread on the repository before any pull request is opened. This includes the public traits, the transport abstraction, the outbox schema and the saga state machine.

## Contributor License Agreement

Contributions to this project are governed by the Nubster Contributor License Agreement, hosted at [github.com/nubster-opensources/cla](https://github.com/nubster-opensources/cla).

On your first pull request, the CLA Assistant bot will automatically prompt you to sign the CLA. Once signed, your signature applies to all current and future contributions to any `nubster-opensources` project.

The CLA is a license grant (not a copyright assignment): you keep the copyright on your contributions and grant Nubster a broad license to use, sub-license, and re-license them.

## License

By contributing, you agree that your contributions are dual-licensed under the [MIT License](./LICENSE-MIT) and the [Apache License, Version 2.0](./LICENSE-APACHE), at the user's option.

Copyright © Nubster.
