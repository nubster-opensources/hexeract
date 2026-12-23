# `hexeract` CLI reference

The `hexeract` binary ships in the `hexeract-cli` crate. Install with `cargo install hexeract-cli` (workspace path during development).

```text
hexeract <SUBCOMMAND>
```

Top-level subcommands:

- `outbox`: operate on the outbox storage
- `bus`: operate on the bus broker (RabbitMQ)
- `scheduler`: operate on the scheduler storage

Each top-level subcommand has its own set of actions documented below.

## `hexeract outbox`

### `outbox patch`

Print the canonical PostgreSQL outbox schema SQL templated with the given table name. No network access.

```bash
hexeract outbox patch --table audit_outbox
```

### `outbox apply`

Apply the schema to a target PostgreSQL database. Requires the `--yes-i-know` safety flag because the operation creates a table.

```bash
hexeract outbox apply \
  --conn "$DATABASE_URL" \
  --table audit_outbox \
  --yes-i-know
```

### `outbox check`

Validate that the target table exists in a PostgreSQL database with the expected columns.

```bash
hexeract outbox check --conn "$DATABASE_URL" --table audit_outbox
```

## `hexeract bus`

The bus subcommands accept `--conn AMQP_URL` or the `HEXERACT_BUS_URL` environment variable. Connection strings passed via `--conn` are never echoed back: parsed arguments and connection errors always render `<redacted>` or a host-only form, never the raw credential-bearing string.

**Transport policy.** Since v0.7.0 an `amqp://` URI to a host outside loopback is refused, because the AMQP handshake would send the broker password in cleartext. Use `amqps://`. For a broker that has no TLS listener yet, `bus declare`, `bus peek` and `bus purge` all accept `--insecure-plaintext`, which lifts the refusal for that one invocation. It must be passed every time, and the command prints a warning on stderr (`Warning: --insecure-plaintext is set: ...`) whenever it is set.

### `bus declare`

Apply a topology described in TOML.

```bash
export HEXERACT_BUS_URL=amqp://guest:guest@localhost:5672
hexeract bus declare --topology crates/hexeract-cli/examples/topology.toml
```

The TOML schema:

```toml
[[exchanges]]
name = "orders.exchange"
kind = "topic"          # direct | topic | fanout | headers
durable = true          # default true
auto_delete = false     # default false

[[queues]]
name = "orders.received"
durable = true          # default true
exclusive = false       # default false
auto_delete = false     # default false

[[bindings]]
queue = "orders.received"
exchange = "orders.exchange"
routing_key = "orders.*"
```

Each entry is re-validated through the typed constructors (`Exchange::new`, `Queue::new`, `RoutingKey::new`, `Binding::new`). A malformed value fails with `BusError::InvalidTopology` before the broker is contacted.

### `bus peek`

Dump the first `N` messages of a queue **without consuming them**. Deliveries are fetched and printed one by one, then all released together in a single `basic_nack(multiple=true, requeue=true)` once fetching is done: nacking each message immediately would requeue it before the next `basic_get`, so the same head message would be read again instead of advancing through the queue. The queue is left intact once the batch nack completes.

Payload output is capped at 1 KiB by default so a peek does not dump secrets or PII in full to a terminal, CI log or pipe. Pass `--max-bytes N` to raise the cap, or `--raw` to print the full, untruncated payload (only when every reader of the output is trusted with the whole message body). A truncated preview ends with the marker ` ...<truncated, use --raw or --max-bytes to see more>`.

```bash
hexeract bus peek --queue orders.received --count 5
```

Output (per message):

```text
#1 type=orders.placed message_id=<uuid> correlation_id=<uuid>
    payload: {"order_id":"..."}
```

If the queue is empty, prints `(queue `<name>` is empty)`.

### `bus purge`

Drop every message from a queue. Gated by the `--yes-i-know` safety flag, mirroring `outbox apply`.

```bash
hexeract bus purge --queue orders.received --yes-i-know
```

Output: ``purged <N> message(s) from `<name>` `` (the queue name is printed between backticks).

Without `--yes-i-know`, the command refuses to purge with a non-zero exit, printing `Refusing to purge without --yes-i-know.` and a reminder that purging is irreversible, before opening any connection.

## `hexeract scheduler`

The `list`, `inspect`, `dead-letter list` and `dead-letter replay` subcommands share connection flags: `--conn` (env `DATABASE_URL`; the URL scheme selects the backend, `postgres://`/`postgresql://`, `mysql://` or `sqlite://`) and `--table` (env `HEXERACT_SCHEDULER_TABLE`, default `scheduled_messages`). Of these, only `list`, `inspect` and `dead-letter list` also accept `--format text|json` (default `text`): `dead-letter replay` has no `--format` flag. `scheduler schema` is offline DDL generation: it only accepts `--dialect` and `--table`, no `--conn` or `--format`. `--conn` never echoes its value: neither the flag on the command line nor `DATABASE_URL` read from the environment is printed in `--help` output.

**TLS policy.** For PostgreSQL and MySQL, an unspecified `sslmode`/`ssl-mode`, or an explicit `prefer`/`require` (`preferred`/`required` on MySQL), is raised to `verify-full`/`verify-identity`: the server certificate is validated against the operating-system trust store and its hostname is checked against the URL. An explicit `verify-ca`/`verify_ca` is kept as configured (chain verified, hostname not checked), for a database reached by IP address or through a tunnel. The only opt-out is an explicit `sslmode=disable` / `ssl-mode=disabled` (or `PGSSLMODE=disable` for PostgreSQL), which logs a warning naming the redacted target. `sqlite://` connections carry no transport policy: a local file has no network hop to protect.

### `scheduler schema`

Print the scheduler schema DDL for the selected dialect. No network access.

```bash
hexeract scheduler schema --dialect postgres --table scheduled_messages
```

`--dialect` accepts `postgres` (default), `my-sql` or `sqlite`. This is the CLI dialect token, not a connection URL scheme: `--conn` on the admin subcommands below uses `mysql://`, not `my-sql://`.

### `scheduler list`

List non-terminal (pending and paused) schedules. Accepts `--limit` (default 50).

```bash
hexeract scheduler list --conn "$DATABASE_URL" --format text
```

### `scheduler inspect`

Show the full state of one schedule by id.

```bash
hexeract scheduler inspect <SCHEDULE_ID> --conn "$DATABASE_URL"
```

### `scheduler dead-letter list`

List dead-lettered schedules. Accepts `--limit` (default 50).

```bash
hexeract scheduler dead-letter list --conn "$DATABASE_URL" --limit 50
```

### `scheduler dead-letter replay`

Replay a dead-lettered schedule: reset attempts and make it claimable at once. The occurrence keeps its original due time and its occurrence id, so consumers that already processed it can discard the duplicate.

```bash
hexeract scheduler dead-letter replay <SCHEDULE_ID> --conn "$DATABASE_URL"
```

## Exit codes

| Code | Meaning |
| --- | --- |
| `0` | Success |
| `1` | Generic runtime error (broker unreachable, validation failure, etc.) |
| `2` | clap parse error or safety-flag refusal |

## Environment variables

| Variable | Purpose |
| --- | --- |
| `HEXERACT_BUS_URL` | Default value for `--conn` on every `bus` subcommand |
| `DATABASE_URL` | Default value for `--conn` on every `scheduler` admin subcommand (`list`, `inspect`, `dead-letter`) and on `outbox apply` and `outbox check` |
| `HEXERACT_OUTBOX_TABLE` | Default value for `--table` on `outbox patch`, `outbox apply` and `outbox check` (default `audit_outbox`) |
| `HEXERACT_SCHEDULER_TABLE` | Default value for `--table` on every `scheduler` subcommand |
| `RUST_LOG` | Standard `tracing_subscriber` filter; default is `warn,hexeract_cli=info` |

## Integration tests

The `hexeract-cli` crate ships eight `#[ignore]` integration tests against RabbitMQ and PostgreSQL containers spun up via `testcontainers`. Run them locally with:

```bash
cargo test -p hexeract-cli -- --ignored
```

Docker is required.
