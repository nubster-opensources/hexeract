use std::time::Duration;

use hexeract_outbox::OutboxError;

use crate::validate::validate_table_name;

/// Canonical PostgreSQL schema for an outbox table.
///
/// `{{table}}` is substituted
/// by [`Dialect::schema_ddl`].
const POSTGRES_SCHEMA_SQL: &str = r"
CREATE TABLE IF NOT EXISTS {{table}} (
    id            BIGSERIAL    PRIMARY KEY,
    event_id      UUID         NOT NULL UNIQUE,
    event_type    VARCHAR(64)  NOT NULL,
    payload       JSONB        NOT NULL,
    subject_id    UUID         NULL,
    created_at    TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    attempts      INTEGER      NOT NULL DEFAULT 0,
    last_error    TEXT         NULL,
    next_retry_at TIMESTAMPTZ  NULL,
    delivered_at  TIMESTAMPTZ  NULL
);
CREATE INDEX IF NOT EXISTS idx_{{table}}_pending
    ON {{table}} (created_at)
    WHERE delivered_at IS NULL;
CREATE INDEX IF NOT EXISTS idx_{{table}}_subject
    ON {{table}} (subject_id, id)
    WHERE subject_id IS NOT NULL;
";

/// Canonical MySQL schema for an outbox table (requires MySQL 8.0.13+).
///
/// MySQL supports neither partial indexes nor `CREATE INDEX IF NOT EXISTS`,
/// so the indexes are declared inline in the `CREATE TABLE` statement. UUIDs
/// are stored as `BINARY(16)` and the payload as native `JSON`. Timestamps use
/// `DATETIME(6)` holding UTC, with an expression default `(UTC_TIMESTAMP(6))`
/// that requires MySQL 8.0.13 or later.
const MYSQL_SCHEMA_SQL: &str = r"
CREATE TABLE IF NOT EXISTS {{table}} (
    id            BIGINT       NOT NULL AUTO_INCREMENT PRIMARY KEY,
    event_id      BINARY(16)   NOT NULL UNIQUE,
    event_type    VARCHAR(64)  NOT NULL,
    payload       JSON         NOT NULL,
    subject_id    BINARY(16)   NULL,
    created_at    DATETIME(6)  NOT NULL DEFAULT (UTC_TIMESTAMP(6)),
    attempts      INT          NOT NULL DEFAULT 0,
    last_error    TEXT         NULL,
    next_retry_at DATETIME(6)  NULL,
    delivered_at  DATETIME(6)  NULL,
    INDEX idx_{{table}}_pending (delivered_at, created_at),
    INDEX idx_{{table}}_subject (subject_id, id)
);
";

/// Canonical PostgreSQL dead-letter schema.
///
/// Rows are moved here when `attempts >= max_attempts`. `exhausted_at`
/// defaults to `NOW()` and records when the envelope was declared poison.
/// `{{table}}` is substituted by [`Dialect::dead_letter_schema_ddl`].
///
/// Note: `event_id` is declared `UNIQUE`, which already creates an implicit
/// B-tree index. A separate `idx_{{table}}_dead_letter_event_id` index would
/// be a duplicate and is therefore omitted.
const POSTGRES_DLQ_SCHEMA_SQL: &str = r"
CREATE TABLE IF NOT EXISTS {{table}}_dead_letter (
    id            BIGSERIAL    PRIMARY KEY,
    event_id      UUID         NOT NULL UNIQUE,
    event_type    VARCHAR(64)  NOT NULL,
    payload       JSONB        NOT NULL,
    subject_id    UUID         NULL,
    created_at    TIMESTAMPTZ  NOT NULL,
    attempts      INTEGER      NOT NULL,
    last_error    TEXT         NOT NULL,
    exhausted_at  TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_{{table}}_dead_letter_exhausted_at
    ON {{table}}_dead_letter (exhausted_at);
";

/// Canonical MySQL dead-letter schema (requires MySQL 8.0.13+).
///
/// Mirrors the MySQL outbox schema: UUIDs as `BINARY(16)`, payload as
/// `JSON`, timestamps as `DATETIME(6)` UTC. `{{table}}` is substituted
/// by [`Dialect::dead_letter_schema_ddl`].
///
/// Note: `event_id` is declared `UNIQUE`, which already creates an implicit
/// index. A separate `idx_{{table}}_dead_letter_event_id` index is omitted.
const MYSQL_DLQ_SCHEMA_SQL: &str = r"
CREATE TABLE IF NOT EXISTS {{table}}_dead_letter (
    id            BIGINT       NOT NULL AUTO_INCREMENT PRIMARY KEY,
    event_id      BINARY(16)   NOT NULL UNIQUE,
    event_type    VARCHAR(64)  NOT NULL,
    payload       JSON         NOT NULL,
    subject_id    BINARY(16)   NULL,
    created_at    DATETIME(6)  NOT NULL,
    attempts      INT          NOT NULL,
    last_error    TEXT         NOT NULL,
    exhausted_at  DATETIME(6)  NOT NULL DEFAULT (UTC_TIMESTAMP(6)),
    INDEX idx_{{table}}_dead_letter_exhausted_at (exhausted_at)
);
";

/// Canonical SQLite dead-letter schema.
///
/// Mirrors the SQLite outbox schema: UUIDs as `BLOB`, timestamps as
/// `TEXT` in RFC 3339 form. `{{table}}` is substituted by
/// [`Dialect::dead_letter_schema_ddl`].
///
/// Note: `event_id` is declared `UNIQUE`, which already creates an implicit
/// index. A separate `idx_{{table}}_dead_letter_event_id` index is omitted.
const SQLITE_DLQ_SCHEMA_SQL: &str = r"
CREATE TABLE IF NOT EXISTS {{table}}_dead_letter (
    id            INTEGER  PRIMARY KEY AUTOINCREMENT,
    event_id      BLOB     NOT NULL UNIQUE,
    event_type    TEXT     NOT NULL,
    payload       TEXT     NOT NULL,
    subject_id    BLOB,
    created_at    TEXT     NOT NULL,
    attempts      INTEGER  NOT NULL,
    last_error    TEXT     NOT NULL,
    exhausted_at  TEXT     NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
);
CREATE INDEX IF NOT EXISTS idx_{{table}}_dead_letter_exhausted_at
    ON {{table}}_dead_letter (exhausted_at);
";

/// Canonical SQLite schema for an outbox table.
///
/// SQLite has dynamic typing, so UUIDs are stored as `BLOB` and the payload
/// and timestamps as `TEXT`. The `created_at` default is rendered as RFC 3339
/// (`...T...Z`) so it sorts lexicographically against the bound timestamps.
const SQLITE_SCHEMA_SQL: &str = r"
CREATE TABLE IF NOT EXISTS {{table}} (
    id            INTEGER  PRIMARY KEY AUTOINCREMENT,
    event_id      BLOB     NOT NULL UNIQUE,
    event_type    TEXT     NOT NULL,
    payload       TEXT     NOT NULL,
    subject_id    BLOB,
    created_at    TEXT     NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
    attempts      INTEGER  NOT NULL DEFAULT 0,
    last_error    TEXT,
    next_retry_at TEXT,
    delivered_at  TEXT
);
CREATE INDEX IF NOT EXISTS idx_{{table}}_pending
    ON {{table}} (created_at)
    WHERE delivered_at IS NULL;
CREATE INDEX IF NOT EXISTS idx_{{table}}_subject
    ON {{table}} (subject_id, id)
    WHERE subject_id IS NOT NULL;
";

/// Delay before a row that could not be decoded is read again.
///
/// The store settles such a row itself, without the backoff configured on the
/// worker, which it does not know. The delay is fixed: long enough that a bad
/// row neither occupies a batch slot nor logs on every cycle, short enough that
/// a row unreadable only during a rolling deployment is picked up again soon.
pub(crate) const UNDECODABLE_RETRY_DELAY: Duration = Duration::from_secs(30);

/// SQL dialect differences absorbed by the backend stores.
///
/// A [`Dialect`] knows how to render the four statements the outbox needs
/// (poll, mark-delivered, mark-failed, insert) and the canonical schema DDL
/// for its engine, accounting for placeholder style, row locking, the
/// "current instant" expression and per-engine column types.
///
/// Marked `#[non_exhaustive]` so a future SQL backend can be added in a minor
/// version: downstream `match` arms must include a wildcard `_` arm.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Dialect {
    /// PostgreSQL (`sqlx::Postgres`).
    Postgres,
    /// MySQL 8.0+ (`sqlx::MySql`).
    MySql,
    /// SQLite (`sqlx::Sqlite`).
    Sqlite,
}

impl Dialect {
    /// Whether competing-consumers row skip-locking is available.
    ///
    /// `true` for PostgreSQL and MySQL 8.0+, `false` for SQLite (which
    /// serializes writes through a single writer instead).
    #[must_use]
    pub fn supports_skip_locked(self) -> bool {
        matches!(self, Self::Postgres | Self::MySql)
    }

    /// Render the bind placeholder for the 1-based parameter `index`.
    ///
    /// PostgreSQL uses positional `$1`, `$2`; MySQL and SQLite use `?`.
    ///
    /// Exposed for sibling SQL backend crates (such as the scheduler) that
    /// render their own statements against the same dialects. Not part of the
    /// stable public API.
    #[doc(hidden)]
    #[must_use]
    pub fn placeholder(self, index: usize) -> String {
        match self {
            Self::Postgres => format!("${index}"),
            Self::MySql | Self::Sqlite => "?".to_owned(),
        }
    }

    /// Wraps a validated identifier in this dialect's native quoting.
    ///
    /// PostgreSQL and SQLite use the SQL-standard double quote; MySQL uses
    /// backticks because it does not enable `ANSI_QUOTES` by default, so a
    /// double-quoted identifier is parsed as a string literal and rejected.
    /// Every embedded occurrence of the delimiter is doubled (the
    /// SQL-standard escape), so the quoting is safe on its own rather than
    /// relying solely on the caller having run [`validate_table_name`]
    /// first. Callers are still expected to validate the name up front
    /// (defense in depth, not a replacement for validation): this crate's
    /// own DDL helpers do, and sibling SQL backend crates (such as the
    /// scheduler) are expected to follow the same convention.
    ///
    /// Exposed for sibling SQL backend crates so the injection-safe quoting
    /// rule has a single source of truth. Not part of the stable public API.
    #[doc(hidden)]
    #[must_use]
    pub fn quote_identifier(self, name: &str) -> String {
        match self {
            Self::Postgres | Self::Sqlite => format!("\"{}\"", name.replace('"', "\"\"")),
            Self::MySql => format!("`{}`", name.replace('`', "``")),
        }
    }

    /// SQL expression evaluating to the current instant, in a form
    /// comparable to the stored timestamps.
    ///
    /// Exposed for sibling SQL backend crates (such as the scheduler). Not
    /// part of the stable public API.
    #[doc(hidden)]
    #[must_use]
    pub fn now_expr(self) -> &'static str {
        match self {
            Self::Postgres => "NOW()",
            // UTC_TIMESTAMP(6) is independent of the server session time zone
            // and matches the DATETIME(6) microsecond precision the MySQL store
            // binds, so the poll predicate never skips a sub-second retry.
            Self::MySql => "UTC_TIMESTAMP(6)",
            Self::Sqlite => "strftime('%Y-%m-%dT%H:%M:%fZ', 'now')",
        }
    }

    /// SQL expression evaluating to the database current instant offset by a
    /// bound interval, in a form comparable to the stored timestamps.
    ///
    /// The offset is taken from the bind parameter at `index` and is always
    /// anchored to the **database** clock (`NOW()` / `UTC_TIMESTAMP(6)` /
    /// `strftime('now')`), never the application clock. This keeps lease and
    /// retry comparisons consistent even when the worker host and the database
    /// host disagree on wall-clock time (#230).
    ///
    /// The bound value's unit differs per engine, so each store binds the
    /// matching scalar: PostgreSQL binds seconds as `f64`, MySQL binds whole
    /// microseconds as `i64`, and SQLite binds a `strftime` modifier string
    /// such as `"+1.500 seconds"`.
    ///
    /// Exposed for sibling SQL backend crates (such as the scheduler) so the
    /// database-clock lease anchoring (#230) has a single source of truth. Not
    /// part of the stable public API.
    #[doc(hidden)]
    #[must_use]
    pub fn now_plus_interval_expr(self, index: usize) -> String {
        let ph = self.placeholder(index);
        match self {
            Self::Postgres => {
                format!("(NOW() + (CAST({ph} AS DOUBLE PRECISION) * INTERVAL '1 second'))")
            }
            Self::MySql => format!("(UTC_TIMESTAMP(6) + INTERVAL {ph} MICROSECOND)"),
            Self::Sqlite => format!("strftime('%Y-%m-%dT%H:%M:%fZ', 'now', {ph})"),
        }
    }

    /// `SELECT ... WHERE delivered_at IS NULL ... [FOR UPDATE SKIP LOCKED]`.
    pub(crate) fn poll_sql(self, table: &str) -> String {
        self.poll_statement(table, "<")
    }

    /// Same shape as [`Self::poll_sql`], selecting the rows it excludes:
    /// undelivered rows whose `attempts` reached the bound (parameter 1) and
    /// whose lease has expired, oldest first, at most parameter 2 of them.
    ///
    /// Such a row had its final attempt claimed and was never settled, for
    /// instance because the worker died. The ordinary poll never reads it
    /// again, so this is how it is found to be dead-lettered.
    pub(crate) fn poll_exhausted_sql(self, table: &str) -> String {
        self.poll_statement(table, ">=")
    }

    /// Shared body of the two poll statements; `attempts_comparison` selects
    /// the rows still under the bound (`<`) or at or past it (`>=`).
    fn poll_statement(self, table: &str, attempts_comparison: &str) -> String {
        let qtable = self.quote_identifier(table);
        let max_attempts = self.placeholder(1);
        let limit = self.placeholder(2);
        let now = self.now_expr();
        let lock = if self.supports_skip_locked() {
            " FOR UPDATE SKIP LOCKED"
        } else {
            ""
        };
        format!(
            "SELECT id, event_id, event_type, payload, subject_id, created_at, \
                    attempts, last_error, next_retry_at \
             FROM {qtable} \
             WHERE delivered_at IS NULL \
               AND attempts {attempts_comparison} {max_attempts} \
               AND (next_retry_at IS NULL OR next_retry_at <= {now}) \
             ORDER BY id \
             LIMIT {limit}{lock}"
        )
    }

    /// `UPDATE {qtable} SET delivered_at = {now} WHERE event_id = {p1} AND attempts = {p2} AND delivered_at IS NULL`.
    ///
    /// The equality on `attempts` is the fence: parameter 2 is the attempt
    /// number this caller's claim wrote, and the update applies only while the
    /// stored counter still equals it, so a worker whose lease was taken over
    /// cannot overwrite the newer owner's outcome. `delivered_at IS NULL`
    /// makes the settlement idempotent against a replay by the same worker,
    /// where the fence protects against a different one.
    pub(crate) fn mark_delivered_sql(self, table: &str) -> String {
        let qtable = self.quote_identifier(table);
        let event_id = self.placeholder(1);
        let claimed_attempt = self.placeholder(2);
        let now = self.now_expr();
        format!(
            "UPDATE {qtable} SET delivered_at = {now} \
             WHERE event_id = {event_id} AND attempts = {claimed_attempt} \
               AND delivered_at IS NULL"
        )
    }

    /// `UPDATE {qtable} SET last_error, next_retry_at = {now + interval} ...`.
    ///
    /// `next_retry_at` is derived from the **database** clock plus the bound
    /// backoff interval (parameter 2), not from an application-supplied
    /// timestamp, so retry scheduling is immune to app/DB clock skew (#230).
    ///
    /// The attempt counter is **not** incremented here: it is consumed once
    /// per dispatch attempt by [`Self::claim_sql`] at claim time, so that a
    /// worker that crashes between claim and this call still burns one retry
    /// slot. Incrementing again here would double-count every clean failure.
    ///
    /// It is also what lets parameter 4, the attempt number this caller's claim
    /// wrote, fence the update: a settlement that moved the counter would move
    /// its own fence. The update applies only while the stored `attempts` still
    /// equals it and the envelope is not already delivered.
    pub(crate) fn mark_failed_sql(self, table: &str) -> String {
        let qtable = self.quote_identifier(table);
        let last_error = self.placeholder(1);
        let next_retry_at = self.now_plus_interval_expr(2);
        let event_id = self.placeholder(3);
        let claimed_attempt = self.placeholder(4);
        format!(
            "UPDATE {qtable} \
             SET last_error = {last_error}, next_retry_at = {next_retry_at} \
             WHERE event_id = {event_id} AND attempts = {claimed_attempt} \
               AND delivered_at IS NULL"
        )
    }

    /// Consume one attempt of a row that could not be decoded, and defer it.
    ///
    /// Parameters: the error, the delay, the `id` of the row. The row is
    /// matched on its primary key because its `event_id` may be the very column
    /// that does not decode. Unlike [`Self::mark_failed_sql`] this increments
    /// `attempts`: no claim precedes it, since there is no envelope to claim.
    ///
    /// It carries no fence and must run in the transaction that polled the row,
    /// whose lock (or snapshot, on SQLite) keeps other workers away from it.
    pub(crate) fn fail_undecodable_sql(self, table: &str) -> String {
        let qtable = self.quote_identifier(table);
        let last_error = self.placeholder(1);
        let next_retry_at = self.now_plus_interval_expr(2);
        let id = self.placeholder(3);
        format!(
            "UPDATE {qtable} \
             SET attempts = attempts + 1, last_error = {last_error}, \
                 next_retry_at = {next_retry_at} \
             WHERE id = {id} AND delivered_at IS NULL"
        )
    }

    /// `INSERT INTO {qtable} (event_id, event_type, payload, subject_id) VALUES (...)`.
    pub(crate) fn insert_sql(self, table: &str) -> String {
        let qtable = self.quote_identifier(table);
        let p1 = self.placeholder(1);
        let p2 = self.placeholder(2);
        let p3 = self.placeholder(3);
        let p4 = self.placeholder(4);
        format!(
            "INSERT INTO {qtable} (event_id, event_type, payload, subject_id) \
             VALUES ({p1}, {p2}, {p3}, {p4})"
        )
    }

    /// Idempotent insert: inserts a row keyed on `event_id` and silently
    /// no-ops when the key already exists.
    ///
    /// `subject_id` is hard-coded to `NULL` in the statement because the raw
    /// enqueue path carries no subject.
    ///
    /// Placeholder count and binding order differ by dialect:
    ///
    /// - Postgres: three positional placeholders (`$1` `$2` `$3`), using
    ///   `ON CONFLICT (event_id) DO NOTHING`. `rows_affected` is 1 on insert,
    ///   0 on duplicate.
    /// - SQLite: three `?` placeholders, same `ON CONFLICT` clause.
    /// - MySQL: four `?` placeholders (`event_id` appears twice). The statement
    ///   uses `INSERT INTO ... SELECT ... FROM DUAL WHERE NOT EXISTS (...)` so
    ///   that `rows_affected` is unambiguously 1 on insert and 0 on duplicate,
    ///   independent of `CLIENT_FOUND_ROWS`. `INSERT IGNORE` is intentionally
    ///   avoided because it silently suppresses unrelated errors such as a NOT
    ///   NULL violation.
    ///
    /// Callers must bind `event_id` a second time (as the fourth parameter)
    /// when targeting MySQL. The other two dialects bind three parameters only.
    pub(crate) fn insert_idempotent_sql(self, table: &str) -> String {
        let qtable = self.quote_identifier(table);
        let p1 = self.placeholder(1);
        let p2 = self.placeholder(2);
        let p3 = self.placeholder(3);
        match self {
            Self::Postgres | Self::Sqlite => {
                format!(
                    "INSERT INTO {qtable} (event_id, event_type, payload, subject_id) \
                     VALUES ({p1}, {p2}, {p3}, NULL) ON CONFLICT (event_id) DO NOTHING"
                )
            }
            Self::MySql => {
                let p4 = self.placeholder(4);
                format!(
                    "INSERT INTO {qtable} (event_id, event_type, payload, subject_id) \
                     SELECT {p1}, {p2}, {p3}, NULL FROM DUAL \
                     WHERE NOT EXISTS (SELECT 1 FROM {qtable} WHERE event_id = {p4})"
                )
            }
        }
    }

    /// Canonical schema DDL (table + indexes) rendered for this dialect.
    ///
    /// # Errors
    ///
    /// Returns [`OutboxError::Internal`] if `table` is not a valid
    /// identifier matching `^[a-zA-Z_][a-zA-Z0-9_]*$` or exceeds the
    /// `MAX_IDENTIFIER_LEN` (63 bytes) limit.
    pub fn schema_ddl(self, table: &str) -> Result<String, OutboxError> {
        validate_table_name(table)?;
        let template = match self {
            Self::Postgres => POSTGRES_SCHEMA_SQL,
            Self::MySql => MYSQL_SCHEMA_SQL,
            Self::Sqlite => SQLITE_SCHEMA_SQL,
        };
        Ok(template.replace("{{table}}", table))
    }

    /// Dead-letter schema DDL (table + indexes) rendered for this dialect.
    ///
    /// Creates a table named `{table}_dead_letter`. Envelopes are moved here
    /// when they exhaust `max_attempts`.
    ///
    /// # Errors
    ///
    /// Returns [`OutboxError::Internal`] if `table` is not a valid
    /// identifier matching `^[a-zA-Z_][a-zA-Z0-9_]*$` or exceeds the
    /// `MAX_IDENTIFIER_LEN` (63 bytes) limit.
    pub fn dead_letter_schema_ddl(self, table: &str) -> Result<String, OutboxError> {
        validate_table_name(table)?;
        let template = match self {
            Self::Postgres => POSTGRES_DLQ_SCHEMA_SQL,
            Self::MySql => MYSQL_DLQ_SCHEMA_SQL,
            Self::Sqlite => SQLITE_DLQ_SCHEMA_SQL,
        };
        Ok(template.replace("{{table}}", table))
    }

    /// `INSERT INTO {dlq} (...) SELECT ... FROM {main} WHERE event_id = {p1}`.
    ///
    /// Copies a row from the main outbox table into the dead-letter table.
    /// `exhausted_at` is not listed and gets its `DEFAULT` value (`NOW()` or
    /// equivalent). Called inside the same transaction as `mark_failed`.
    ///
    /// The dead-letter `last_error` column is `NOT NULL`, while a row stranded
    /// on its final attempt may never have recorded a failure: a missing error
    /// is replaced by the caller's reason (parameter 1) instead of failing the
    /// copy. Parameter 2 is the event id; the order follows the text, which is
    /// what positional `?` placeholders bind by.
    pub(crate) fn insert_dead_letter_sql(self, main: &str, dlq: &str) -> String {
        self.copy_to_dead_letter_statement(main, dlq, "event_id")
    }

    /// Same copy as [`Self::insert_dead_letter_sql`], with the row matched on
    /// its primary key (parameter 2): used for a row that does not decode.
    pub(crate) fn insert_undecodable_dead_letter_sql(self, main: &str, dlq: &str) -> String {
        self.copy_to_dead_letter_statement(main, dlq, "id")
    }

    /// Shared body of the two dead-letter copies; `key` is the column that
    /// identifies the row.
    fn copy_to_dead_letter_statement(self, main: &str, dlq: &str, key: &str) -> String {
        let qmain = self.quote_identifier(main);
        let qdlq = self.quote_identifier(dlq);
        let reason = self.placeholder(1);
        let key_value = self.placeholder(2);
        format!(
            "INSERT INTO {qdlq} \
             (event_id, event_type, payload, subject_id, created_at, attempts, last_error) \
             SELECT event_id, event_type, payload, subject_id, created_at, attempts, \
                    COALESCE(last_error, {reason}) \
             FROM {qmain} \
             WHERE {key} = {key_value}"
        )
    }

    /// `DELETE FROM {qtable} WHERE event_id = {p1} AND attempts = {p2} AND delivered_at IS NULL`.
    ///
    /// Removes the row from the main outbox table after it has been copied to
    /// the dead-letter table. Called in the same transaction as
    /// [`Self::insert_dead_letter_sql`].
    ///
    /// This statement carries the fence of a dead-lettering: the departure of
    /// the row from the main table is the fact that counts, and parameter 2 is
    /// the attempt number the caller's claim wrote. The copy into the
    /// dead-letter table is not conditioned and is discarded when this delete
    /// matches nothing.
    pub(crate) fn delete_from_main_sql(self, table: &str) -> String {
        let qtable = self.quote_identifier(table);
        let event_id = self.placeholder(1);
        let claimed_attempt = self.placeholder(2);
        format!(
            "DELETE FROM {qtable} \
             WHERE event_id = {event_id} AND attempts = {claimed_attempt} \
               AND delivered_at IS NULL"
        )
    }

    /// Removes from the main table a row that does not decode, once copied to
    /// the dead-letter table. Parameter 1 is its `id`. Same transaction
    /// requirement as [`Self::fail_undecodable_sql`].
    pub(crate) fn delete_undecodable_sql(self, table: &str) -> String {
        let qtable = self.quote_identifier(table);
        let id = self.placeholder(1);
        format!("DELETE FROM {qtable} WHERE id = {id} AND delivered_at IS NULL")
    }

    /// Claim SQL: one conditional statement for the whole batch.
    ///
    /// Sets a soft lease on the given envelopes so competing workers skip
    /// them until the lease expires, and consumes one retry slot by
    /// incrementing `attempts`. The lease expiry is computed from the
    /// **database** clock plus the bound lease interval (parameter 1), not an
    /// application timestamp, so the lease window is immune to app/DB clock
    /// skew (#230).
    ///
    /// Incrementing `attempts` at claim time (rather than only on failure in
    /// [`Self::mark_failed_sql`]) is what makes a worker crash between claim
    /// and acknowledgement safe: the attempt is already counted, so the
    /// envelope cannot be redelivered forever without ever reaching the
    /// dead-letter threshold.
    ///
    /// The statement matches each envelope on the pair `(event_id, attempts)`
    /// the caller read when it polled. A row whose stored `attempts` has moved
    /// since is left untouched, so two workers that read the same row before
    /// either claimed it cannot both hold it. This is what `FOR UPDATE SKIP
    /// LOCKED` already guarantees on the dialects that support it, enforced on
    /// the write so it holds on every dialect, and it stays one round trip
    /// whatever the batch size.
    ///
    /// Postgres binds the pairs as two parallel arrays (`$2` UUIDs, `$3`
    /// integers), so the bind count is fixed regardless of batch size,
    /// sidestepping the 65,535-parameter limit that an `IN`-list would hit
    /// (#240). MySQL and SQLite bind one `(event_id, attempts)` pair per
    /// envelope. Postgres and SQLite return the identifiers they obtained with
    /// `RETURNING`; MySQL has no equivalent, see
    /// [`Self::claim_candidates_sql`].
    // Every store issues a claim now (postgres/mysql for the competing-consumer
    // lease, sqlite to increment attempts); only a feature-less build leaves it
    // unused.
    #[cfg_attr(
        not(any(feature = "postgres", feature = "mysql", feature = "sqlite")),
        allow(dead_code)
    )]
    pub(crate) fn claim_sql(self, table: &str, n: usize) -> String {
        let qtable = self.quote_identifier(table);
        let lease = self.now_plus_interval_expr(1);
        match self {
            Self::Postgres => {
                // $2 and $3 are bound as arrays, so the bind count is always 3
                // regardless of batch size.
                format!(
                    "UPDATE {qtable} SET next_retry_at = {lease}, attempts = attempts + 1 \
                     FROM UNNEST($2::uuid[], $3::int4[]) \
                         AS claimed(claimed_event_id, claimed_attempts) \
                     WHERE event_id = claimed.claimed_event_id \
                       AND attempts = claimed.claimed_attempts \
                     RETURNING event_id"
                )
            }
            Self::MySql => {
                let pairs = self.claim_pairs_from(2, n);
                format!(
                    "UPDATE {qtable} SET next_retry_at = {lease}, attempts = attempts + 1 \
                     WHERE (event_id, attempts) IN ({pairs})"
                )
            }
            Self::Sqlite => {
                let pairs = self.claim_pairs_from(2, n);
                format!(
                    "UPDATE {qtable} SET next_retry_at = {lease}, attempts = attempts + 1 \
                     WHERE (event_id, attempts) IN (VALUES {pairs}) \
                     RETURNING event_id"
                )
            }
        }
    }

    /// `SELECT event_id FROM {qtable} WHERE (event_id, attempts) IN (...) FOR UPDATE`.
    ///
    /// MySQL has no `RETURNING`, and `rows_affected` cannot say *which* rows of
    /// a batch the claim obtained: a row another claimant took from the same
    /// polled `attempts` carries the very value this claim would have written.
    /// The candidates are therefore selected and locked first, in one
    /// statement, and [`Self::claim_sql`] is then issued for exactly those, so
    /// the identifiers returned are the ones this transaction really updated.
    /// Placeholders start at 1 (no lease parameter).
    #[cfg_attr(not(feature = "mysql"), allow(dead_code))]
    pub(crate) fn claim_candidates_sql(self, table: &str, n: usize) -> String {
        let qtable = self.quote_identifier(table);
        let pairs = self.claim_pairs_from(1, n);
        format!("SELECT event_id FROM {qtable} WHERE (event_id, attempts) IN ({pairs}) FOR UPDATE")
    }

    /// `UPDATE {qtable} SET next_retry_at = NULL, attempts = attempts - 1 WHERE
    /// (event_id, attempts) IN (...)`.
    ///
    /// Undoes [`Self::claim_sql`] for envelopes that were never dispatched: they
    /// become claimable at once and get the attempt back. Each row is matched
    /// on the `attempts` value its claim wrote, so an envelope a newer owner
    /// claimed is left untouched. `attempts > 0` keeps the counter from going
    /// negative on a row that was never claimed.
    ///
    /// Postgres binds two parallel arrays (`$1` UUIDs, `$2` integers); MySQL and
    /// SQLite bind one `(event_id, attempts)` pair per envelope.
    #[cfg_attr(
        not(any(feature = "postgres", feature = "mysql", feature = "sqlite")),
        allow(dead_code)
    )]
    pub(crate) fn release_sql(self, table: &str, n: usize) -> String {
        let qtable = self.quote_identifier(table);
        let update = format!("UPDATE {qtable} SET next_retry_at = NULL, attempts = attempts - 1");
        let unsettled = "attempts > 0 AND delivered_at IS NULL";
        match self {
            Self::Postgres => format!(
                "{update} FROM UNNEST($1::uuid[], $2::int4[]) \
                     AS claimed(claimed_event_id, claimed_attempts) \
                 WHERE event_id = claimed.claimed_event_id \
                   AND attempts = claimed.claimed_attempts \
                   AND {unsettled}"
            ),
            Self::MySql => {
                let pairs = self.claim_pairs_from(1, n);
                format!("{update} WHERE (event_id, attempts) IN ({pairs}) AND {unsettled}")
            }
            Self::Sqlite => {
                let pairs = self.claim_pairs_from(1, n);
                format!("{update} WHERE (event_id, attempts) IN (VALUES {pairs}) AND {unsettled}")
            }
        }
    }

    /// `(?, ?), (?, ?), ...`: `n` placeholder pairs, the first numbered `first`.
    fn claim_pairs_from(self, first: usize, n: usize) -> String {
        (0..n)
            .map(|row| {
                let event_id = self.placeholder(first + row * 2);
                let attempts = self.placeholder(first + row * 2 + 1);
                format!("({event_id}, {attempts})")
            })
            .collect::<Vec<_>>()
            .join(", ")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn skip_locked_support_matches_engine_capabilities() {
        assert!(Dialect::Postgres.supports_skip_locked());
        assert!(Dialect::MySql.supports_skip_locked());
        assert!(!Dialect::Sqlite.supports_skip_locked());
    }

    #[test]
    fn postgres_uses_positional_placeholders() {
        assert_eq!(Dialect::Postgres.placeholder(1), "$1");
        assert_eq!(Dialect::Postgres.placeholder(4), "$4");
    }

    #[test]
    fn mysql_and_sqlite_use_question_mark_placeholders() {
        assert_eq!(Dialect::MySql.placeholder(1), "?");
        assert_eq!(Dialect::Sqlite.placeholder(3), "?");
    }

    #[test]
    fn postgres_poll_sql_locks_rows_and_binds_positionally() {
        let sql = Dialect::Postgres.poll_sql("audit_outbox");
        assert!(sql.contains("FROM \"audit_outbox\""));
        assert!(sql.contains("$1"));
        assert!(sql.contains("$2"));
        assert!(sql.contains("ORDER BY id"));
        assert!(sql.contains("FOR UPDATE SKIP LOCKED"));
        assert!(sql.contains("NOW()"));
    }

    #[test]
    fn poll_sql_quotes_reserved_word_table_name() {
        // A table named "user" is a reserved word in SQL; quoting prevents
        // a runtime syntax error when the table name is embedded in statements.
        let sql = Dialect::Postgres.poll_sql("user");
        assert!(sql.contains("FROM \"user\""));
    }

    #[test]
    fn mysql_poll_sql_locks_rows_with_question_marks() {
        let sql = Dialect::MySql.poll_sql("audit_outbox");
        // MySQL quotes identifiers with backticks, not the SQL-standard double
        // quote (which it reads as a string literal unless ANSI_QUOTES is set).
        assert!(sql.contains("FROM `audit_outbox`"));
        assert!(!sql.contains('"'));
        assert!(sql.contains('?'));
        assert!(sql.contains("FOR UPDATE SKIP LOCKED"));
    }

    #[test]
    fn sqlite_poll_sql_omits_skip_locked() {
        let sql = Dialect::Sqlite.poll_sql("audit_outbox");
        assert!(sql.contains("FROM \"audit_outbox\""));
        assert!(sql.contains('?'));
        assert!(!sql.contains("FOR UPDATE SKIP LOCKED"));
        assert!(sql.contains("strftime"));
    }

    #[test]
    fn postgres_poll_exhausted_sql_selects_expired_exhausted_rows_and_locks_them() {
        let sql = Dialect::Postgres.poll_exhausted_sql("audit_outbox");
        assert!(sql.contains("FROM \"audit_outbox\""));
        assert!(sql.contains("delivered_at IS NULL"));
        assert!(sql.contains("attempts >= $1"));
        assert!(!sql.contains("attempts < "));
        assert!(sql.contains("next_retry_at IS NULL OR next_retry_at <= NOW()"));
        assert!(sql.contains("ORDER BY id"));
        assert!(sql.contains("LIMIT $2"));
        assert!(sql.contains("FOR UPDATE SKIP LOCKED"));
    }

    #[test]
    fn mysql_poll_exhausted_sql_locks_rows_with_question_marks() {
        let sql = Dialect::MySql.poll_exhausted_sql("audit_outbox");
        assert!(sql.contains("FROM `audit_outbox`"));
        assert!(sql.contains("attempts >= ?"));
        assert!(sql.contains("UTC_TIMESTAMP(6)"));
        assert!(sql.contains("FOR UPDATE SKIP LOCKED"));
    }

    #[test]
    fn sqlite_poll_exhausted_sql_omits_skip_locked() {
        let sql = Dialect::Sqlite.poll_exhausted_sql("audit_outbox");
        assert!(sql.contains("FROM \"audit_outbox\""));
        assert!(sql.contains("attempts >= ?"));
        assert!(sql.contains("strftime"));
        assert!(!sql.contains("FOR UPDATE SKIP LOCKED"));
    }

    #[test]
    fn insert_dead_letter_sql_substitutes_the_caller_reason_for_a_missing_last_error() {
        for dialect in [Dialect::Postgres, Dialect::MySql, Dialect::Sqlite] {
            let sql = dialect.insert_dead_letter_sql("audit_outbox", "audit_dead_letter");
            assert!(
                sql.contains(&format!("COALESCE(last_error, {})", dialect.placeholder(1))),
                "{dialect:?} must not copy a NULL into the NOT NULL column: {sql}"
            );
        }
    }

    #[test]
    fn undecodable_rows_are_settled_by_primary_key() {
        for dialect in [Dialect::Postgres, Dialect::MySql, Dialect::Sqlite] {
            let poll = dialect.poll_sql("audit_outbox");
            assert!(poll.starts_with("SELECT id, "), "{dialect:?}: {poll}");

            let fail = dialect.fail_undecodable_sql("audit_outbox");
            assert!(fail.contains("attempts = attempts + 1"), "{fail}");
            assert!(
                fail.contains(&format!("WHERE id = {}", dialect.placeholder(3))),
                "{fail}"
            );
            assert!(fail.contains("delivered_at IS NULL"), "{fail}");

            let copy =
                dialect.insert_undecodable_dead_letter_sql("audit_outbox", "audit_dead_letter");
            assert!(
                copy.ends_with(&format!("WHERE id = {}", dialect.placeholder(2))),
                "{copy}"
            );

            let delete = dialect.delete_undecodable_sql("audit_outbox");
            assert!(
                delete.contains(&format!("WHERE id = {}", dialect.placeholder(1))),
                "{delete}"
            );
            assert!(delete.contains("delivered_at IS NULL"), "{delete}");
        }
    }

    #[test]
    fn postgres_mark_delivered_sets_timestamp_by_event_id() {
        let sql = Dialect::Postgres.mark_delivered_sql("audit_outbox");
        assert!(sql.contains("UPDATE \"audit_outbox\""));
        assert!(sql.contains("delivered_at"));
        assert!(sql.contains("$1"));
    }

    #[test]
    fn postgres_mark_failed_does_not_increment_attempts_with_three_binds() {
        let sql = Dialect::Postgres.mark_failed_sql("audit_outbox");
        // The increment moved to claim_sql so a crash between claim and
        // mark_failed still consumes a retry slot; mark_failed must not
        // double-count.
        assert!(!sql.contains("attempts = attempts + 1"));
        assert!(sql.contains("last_error = $1"));
        // next_retry_at is computed from the DB clock plus the bound interval
        // ($2), never an app timestamp (#230).
        assert!(sql.contains("next_retry_at = (NOW() +"));
        assert!(sql.contains("$2"));
        assert!(sql.contains("WHERE event_id = $3"));
    }

    #[test]
    fn postgres_insert_sql_binds_four_columns() {
        let sql = Dialect::Postgres.insert_sql("audit_outbox");
        assert!(sql.contains("INSERT INTO \"audit_outbox\""));
        assert!(sql.contains("event_id, event_type, payload, subject_id"));
        assert!(sql.contains("$1, $2, $3, $4"));
    }

    #[test]
    fn sqlite_insert_sql_uses_question_marks() {
        let sql = Dialect::Sqlite.insert_sql("audit_outbox");
        assert!(sql.contains("INSERT INTO \"audit_outbox\""));
        assert!(sql.contains("?, ?, ?, ?"));
    }

    #[test]
    fn mysql_insert_sql_quotes_table_with_backticks() {
        // Regression for the cross-dialect quoting bug: MySQL rejects a
        // double-quoted identifier in DML (it reads it as a string literal),
        // so the INSERT must use backticks.
        let sql = Dialect::MySql.insert_sql("audit_outbox");
        assert!(sql.contains("INSERT INTO `audit_outbox`"));
        assert!(!sql.contains('"'));
        assert!(sql.contains("?, ?, ?, ?"));
    }

    #[test]
    fn postgres_insert_idempotent_sql_uses_on_conflict_do_nothing() {
        let sql = Dialect::Postgres.insert_idempotent_sql("audit_outbox");
        assert!(sql.contains("INSERT INTO \"audit_outbox\""));
        assert!(sql.contains("event_id, event_type, payload, subject_id"));
        assert!(sql.contains("$1, $2, $3, NULL"));
        assert!(sql.contains("ON CONFLICT (event_id) DO NOTHING"));
    }

    #[test]
    fn sqlite_insert_idempotent_sql_uses_on_conflict_do_nothing() {
        let sql = Dialect::Sqlite.insert_idempotent_sql("audit_outbox");
        assert!(sql.contains("INSERT INTO \"audit_outbox\""));
        assert!(sql.contains("?, ?, ?, NULL"));
        assert!(sql.contains("ON CONFLICT (event_id) DO NOTHING"));
    }

    #[test]
    fn mysql_insert_idempotent_sql_uses_where_not_exists_and_backticks() {
        let sql = Dialect::MySql.insert_idempotent_sql("audit_outbox");
        assert!(sql.contains("INSERT INTO `audit_outbox`"));
        assert!(!sql.contains('"'));
        // Four ? placeholders: event_id, event_type, payload, event_id (for WHERE NOT EXISTS)
        assert!(sql.contains("FROM DUAL"));
        assert!(sql.contains("WHERE NOT EXISTS"));
        assert!(sql.contains("SELECT 1 FROM `audit_outbox` WHERE event_id = ?"));
        assert!(!sql.contains("INSERT IGNORE"));
        assert!(!sql.contains("ON DUPLICATE KEY"));
    }

    #[test]
    fn quote_identifier_is_dialect_specific() {
        assert_eq!(Dialect::Postgres.quote_identifier("t"), "\"t\"");
        assert_eq!(Dialect::Sqlite.quote_identifier("t"), "\"t\"");
        assert_eq!(Dialect::MySql.quote_identifier("t"), "`t`");
    }

    #[test]
    fn quote_identifier_doubles_an_embedded_double_quote_for_postgres_and_sqlite() {
        // Defense in depth (#359): quote_identifier must be safe on its own,
        // independent of the validate_table_name convention observed by
        // in-crate and sibling-crate callers. Doubling the delimiter is the
        // SQL-standard escape for an embedded quote character.
        assert_eq!(Dialect::Postgres.quote_identifier("a\"b"), "\"a\"\"b\"");
        assert_eq!(Dialect::Sqlite.quote_identifier("a\"b"), "\"a\"\"b\"");
    }

    #[test]
    fn quote_identifier_doubles_an_embedded_backtick_for_mysql() {
        // Same defense-in-depth rule for MySQL's backtick delimiter.
        assert_eq!(Dialect::MySql.quote_identifier("a`b"), "`a``b`");
    }

    #[test]
    fn quote_identifier_is_unchanged_for_names_without_a_delimiter() {
        // The escape must be transparent for the common case (a name that
        // already passed validate_table_name and contains no delimiter),
        // so every existing caller across the workspace keeps working.
        assert_eq!(
            Dialect::Postgres.quote_identifier("audit_outbox"),
            "\"audit_outbox\""
        );
        assert_eq!(
            Dialect::Sqlite.quote_identifier("audit_outbox"),
            "\"audit_outbox\""
        );
        assert_eq!(
            Dialect::MySql.quote_identifier("audit_outbox"),
            "`audit_outbox`"
        );
    }

    #[test]
    fn postgres_schema_ddl_matches_current_canonical_schema() {
        let ddl = Dialect::Postgres.schema_ddl("audit_outbox").unwrap();
        assert!(ddl.contains("CREATE TABLE IF NOT EXISTS audit_outbox"));
        assert!(ddl.contains("BIGSERIAL"));
        assert!(ddl.contains("UUID"));
        assert!(ddl.contains("JSONB"));
        assert!(ddl.contains("TIMESTAMPTZ"));
        assert!(ddl.contains("idx_audit_outbox_pending"));
        assert!(ddl.contains("idx_audit_outbox_subject"));
        assert!(!ddl.contains("{{table}}"));
    }

    #[test]
    fn mysql_schema_ddl_uses_native_types() {
        let ddl = Dialect::MySql.schema_ddl("audit_outbox").unwrap();
        assert!(ddl.contains("CREATE TABLE IF NOT EXISTS audit_outbox"));
        assert!(ddl.contains("AUTO_INCREMENT"));
        assert!(ddl.contains("BINARY(16)"));
        assert!(ddl.contains("JSON"));
        assert!(!ddl.contains("{{table}}"));
    }

    #[test]
    fn sqlite_schema_ddl_uses_portable_text_types() {
        let ddl = Dialect::Sqlite.schema_ddl("audit_outbox").unwrap();
        assert!(ddl.contains("CREATE TABLE IF NOT EXISTS audit_outbox"));
        assert!(ddl.contains("AUTOINCREMENT"));
        assert!(ddl.contains("BLOB"));
        assert!(ddl.contains("strftime"));
        assert!(!ddl.contains("{{table}}"));
    }

    #[test]
    fn schema_ddl_rejects_invalid_table_name() {
        let err = Dialect::Postgres.schema_ddl("bad name; DROP").unwrap_err();
        assert!(matches!(err, OutboxError::Internal(_)));
    }

    #[test]
    fn mysql_poll_compares_against_microsecond_utc() {
        let sql = Dialect::MySql.poll_sql("audit_outbox");
        assert!(sql.contains("UTC_TIMESTAMP(6)"));
        assert!(!sql.contains("UTC_TIMESTAMP()"));
    }

    #[test]
    fn mysql_mark_delivered_uses_microsecond_utc() {
        let sql = Dialect::MySql.mark_delivered_sql("audit_outbox");
        assert!(sql.contains("delivered_at = UTC_TIMESTAMP(6)"));
    }

    #[test]
    fn mysql_schema_ddl_defaults_created_at_to_utc() {
        let ddl = Dialect::MySql.schema_ddl("audit_outbox").unwrap();
        assert!(ddl.contains("UTC_TIMESTAMP(6)"));
    }

    #[test]
    fn postgres_dead_letter_schema_ddl_substitutes_table_name() {
        let ddl = Dialect::Postgres
            .dead_letter_schema_ddl("audit_outbox")
            .unwrap();
        assert!(ddl.contains("CREATE TABLE IF NOT EXISTS audit_outbox_dead_letter"));
        assert!(ddl.contains("exhausted_at"));
        // The redundant event_id index is dropped: event_id is already UNIQUE,
        // which creates an implicit index. Only the exhausted_at index remains.
        assert!(!ddl.contains("idx_audit_outbox_dead_letter_event_id"));
        assert!(ddl.contains("idx_audit_outbox_dead_letter_exhausted_at"));
        assert!(!ddl.contains("{{table}}"));
    }

    #[test]
    fn mysql_dead_letter_schema_ddl_uses_native_types() {
        let ddl = Dialect::MySql
            .dead_letter_schema_ddl("audit_outbox")
            .unwrap();
        assert!(ddl.contains("CREATE TABLE IF NOT EXISTS audit_outbox_dead_letter"));
        assert!(ddl.contains("BINARY(16)"));
        assert!(ddl.contains("UTC_TIMESTAMP(6)"));
        assert!(!ddl.contains("{{table}}"));
    }

    #[test]
    fn sqlite_dead_letter_schema_ddl_uses_portable_text_types() {
        let ddl = Dialect::Sqlite
            .dead_letter_schema_ddl("audit_outbox")
            .unwrap();
        assert!(ddl.contains("CREATE TABLE IF NOT EXISTS audit_outbox_dead_letter"));
        assert!(ddl.contains("strftime"));
        assert!(!ddl.contains("{{table}}"));
    }

    #[test]
    fn dead_letter_schema_ddl_rejects_invalid_table_name() {
        let err = Dialect::Postgres
            .dead_letter_schema_ddl("bad name; DROP")
            .unwrap_err();
        assert!(matches!(err, OutboxError::Internal(_)));
    }

    #[test]
    fn postgres_insert_dead_letter_sql_selects_from_main() {
        let sql =
            Dialect::Postgres.insert_dead_letter_sql("audit_outbox", "audit_outbox_dead_letter");
        assert!(sql.contains("INSERT INTO \"audit_outbox_dead_letter\""));
        assert!(sql.contains("SELECT"));
        assert!(sql.contains("FROM \"audit_outbox\""));
        assert!(sql.contains("$1"));
        assert!(!sql.contains("exhausted_at"));
    }

    #[test]
    fn sqlite_insert_dead_letter_sql_uses_question_mark() {
        let sql = Dialect::Sqlite.insert_dead_letter_sql("audit_outbox", "audit_outbox_dlq");
        assert!(sql.contains("INSERT INTO \"audit_outbox_dlq\""));
        assert!(sql.contains("FROM \"audit_outbox\""));
        assert!(sql.contains('?'));
    }

    #[test]
    fn postgres_delete_from_main_sql_binds_positionally() {
        let sql = Dialect::Postgres.delete_from_main_sql("audit_outbox");
        assert!(sql.contains("DELETE FROM \"audit_outbox\""));
        assert!(sql.contains("$1"));
    }

    #[test]
    fn sqlite_delete_from_main_sql_uses_question_mark() {
        let sql = Dialect::Sqlite.delete_from_main_sql("audit_outbox");
        assert!(sql.contains("DELETE FROM \"audit_outbox\""));
        assert!(sql.contains('?'));
    }

    #[test]
    fn postgres_claim_sql_uses_parallel_arrays_instead_of_in_list() {
        // Two array binds avoid the 65,535 bind-parameter limit that an
        // IN-list of pairs would hit at large batch sizes (#240).
        let sql = Dialect::Postgres.claim_sql("audit_outbox", 3);
        assert!(sql.contains("UPDATE \"audit_outbox\""));
        // Lease anchored to the DB clock plus the bound interval ($1), #230.
        assert!(sql.contains("SET next_retry_at = (NOW() +"));
        assert!(sql.contains("$1"));
        // The candidates and the attempts they were polled at travel as two
        // parallel arrays; no per-row placeholders ($4).
        assert!(sql.contains("UNNEST($2::uuid[], $3::int4[])"));
        assert!(sql.contains("attempts = claimed.claimed_attempts"));
        assert!(sql.contains("RETURNING event_id"));
        assert!(!sql.contains("$4"));
        assert!(!sql.contains("WHERE event_id IN"));
    }

    #[test]
    fn postgres_claim_sql_bind_count_is_independent_of_batch_size() {
        // Regardless of n the Postgres claim SQL has exactly three bind
        // parameters: $1 for the lease interval, $2 for the UUID array and $3
        // for the array of attempts the candidates were polled at.
        for n in [1, 10, 1000] {
            let sql = Dialect::Postgres.claim_sql("audit_outbox", n);
            assert!(
                sql.contains("UNNEST($2::uuid[], $3::int4[])"),
                "n={n}: expected two array binds, got: {sql}"
            );
            assert!(
                !sql.contains("$4"),
                "n={n}: unexpected $4 placeholder, got: {sql}"
            );
        }
    }

    #[test]
    fn mysql_claim_sql_uses_question_marks() {
        let sql = Dialect::MySql.claim_sql("audit_outbox", 2);
        assert!(sql.contains("UPDATE `audit_outbox`"));
        assert!(sql.contains("SET next_retry_at = (UTC_TIMESTAMP(6) + INTERVAL ? MICROSECOND)"));
        assert!(sql.contains("WHERE (event_id, attempts) IN ((?, ?), (?, ?))"));
        assert!(!sql.contains("RETURNING"));
    }

    #[test]
    fn sqlite_claim_sql_uses_question_marks() {
        let sql = Dialect::Sqlite.claim_sql("audit_outbox", 1);
        assert!(sql.contains("UPDATE \"audit_outbox\""));
        assert!(sql.contains("SET next_retry_at = strftime("));
        assert!(sql.contains("'now', ?)"));
        assert!(sql.contains("WHERE (event_id, attempts) IN (VALUES (?, ?))"));
        assert!(sql.contains("RETURNING event_id"));
    }

    #[test]
    fn mysql_claim_candidates_sql_selects_and_locks_the_polled_pairs() {
        let sql = Dialect::MySql.claim_candidates_sql("audit_outbox", 2);
        assert!(sql.starts_with("SELECT event_id FROM `audit_outbox`"));
        assert!(sql.contains("WHERE (event_id, attempts) IN ((?, ?), (?, ?))"));
        assert!(sql.ends_with("FOR UPDATE"));
    }

    #[test]
    fn claim_sql_stays_one_statement_whatever_the_batch_size() {
        for dialect in [Dialect::Postgres, Dialect::MySql, Dialect::Sqlite] {
            for n in [1, 50, 500] {
                let sql = dialect.claim_sql("audit_outbox", n);
                assert_eq!(sql.matches("UPDATE").count(), 1, "{dialect:?} n={n}");
                assert!(!sql.contains(';'), "{dialect:?} n={n}: {sql}");
            }
        }
    }

    #[test]
    fn every_settlement_is_fenced_on_attempts_and_not_yet_delivered() {
        for dialect in [Dialect::Postgres, Dialect::MySql, Dialect::Sqlite] {
            for sql in [
                dialect.mark_delivered_sql("audit_outbox"),
                dialect.mark_failed_sql("audit_outbox"),
                dialect.delete_from_main_sql("audit_outbox"),
            ] {
                assert!(sql.contains("AND attempts = "), "{dialect:?}: {sql}");
                assert!(
                    sql.contains("AND delivered_at IS NULL"),
                    "{dialect:?}: {sql}"
                );
            }
        }
    }

    #[test]
    fn release_sql_gives_the_attempt_back_under_the_claim_fence() {
        for dialect in [Dialect::Postgres, Dialect::MySql, Dialect::Sqlite] {
            let sql = dialect.release_sql("audit_outbox", 2);
            assert!(
                sql.contains("SET next_retry_at = NULL, attempts = attempts - 1"),
                "{dialect:?}: {sql}"
            );
            assert!(
                sql.ends_with("AND attempts > 0 AND delivered_at IS NULL"),
                "{dialect:?}: {sql}"
            );
        }
        assert!(
            Dialect::Postgres
                .release_sql("audit_outbox", 2)
                .contains("attempts = claimed.claimed_attempts")
        );
        assert!(
            Dialect::MySql
                .release_sql("audit_outbox", 2)
                .contains("(event_id, attempts) IN ((?, ?), (?, ?))")
        );
        assert!(
            Dialect::Sqlite
                .release_sql("audit_outbox", 2)
                .contains("(event_id, attempts) IN (VALUES (?, ?), (?, ?))")
        );
    }

    #[test]
    fn now_plus_interval_uses_db_clock_per_dialect() {
        // Regression guard for #230: the lease/retry anchor is the database
        // clock, never an application timestamp bound by the worker.
        assert!(
            Dialect::Postgres
                .now_plus_interval_expr(1)
                .contains("NOW()")
        );
        assert!(
            Dialect::MySql
                .now_plus_interval_expr(1)
                .contains("UTC_TIMESTAMP(6)")
        );
        assert!(Dialect::Sqlite.now_plus_interval_expr(1).contains("'now'"));
    }

    #[test]
    fn claim_sql_increments_attempts_for_every_dialect() {
        // Regression guard for #213: claiming an envelope must consume a
        // retry slot so a crash between claim and mark_failed cannot
        // redeliver a poison row forever.
        for dialect in [Dialect::Postgres, Dialect::MySql, Dialect::Sqlite] {
            let sql = dialect.claim_sql("audit_outbox", 2);
            assert!(
                sql.contains("attempts = attempts + 1"),
                "{dialect:?} claim_sql must increment attempts, got: {sql}"
            );
        }
    }

    #[test]
    fn schema_ddl_rejects_overlength_table_name() {
        // A name of 64 bytes must exceed MAX_IDENTIFIER_LEN (63) and be rejected
        // so that derived index names cannot collide after server-side truncation.
        let long_name = "a".repeat(64);
        for dialect in [Dialect::Postgres, Dialect::MySql, Dialect::Sqlite] {
            let err = dialect.schema_ddl(&long_name).unwrap_err();
            assert!(
                matches!(err, OutboxError::Internal(_)),
                "{dialect:?} must reject a 64-byte table name"
            );
        }
    }

    #[test]
    fn dlq_schema_ddl_does_not_create_redundant_event_id_index() {
        // event_id is UNIQUE in every DLQ DDL, which creates an implicit index.
        // A separate named index would be write overhead for no read benefit.
        for dialect in [Dialect::Postgres, Dialect::MySql, Dialect::Sqlite] {
            let ddl = dialect.dead_letter_schema_ddl("audit_outbox").unwrap();
            assert!(
                !ddl.contains("dead_letter_event_id"),
                "{dialect:?} DLQ DDL must not create a redundant event_id index, got:\n{ddl}"
            );
        }
    }

    #[test]
    fn sql_generation_quotes_identifiers() {
        // All DML helpers must embed the identifier quoted in the dialect's
        // native style so reserved words (e.g. `user`, `order`) are safe
        // without runtime errors. MySQL uses backticks; the others use the
        // SQL-standard double quote.
        for dialect in [Dialect::Postgres, Dialect::MySql, Dialect::Sqlite] {
            let table = "user";
            let quoted = dialect.quote_identifier(table);
            assert!(
                dialect.poll_sql(table).contains(&quoted),
                "{dialect:?} poll_sql must quote the table name"
            );
            assert!(
                dialect.mark_delivered_sql(table).contains(&quoted),
                "{dialect:?} mark_delivered_sql must quote the table name"
            );
            assert!(
                dialect.mark_failed_sql(table).contains(&quoted),
                "{dialect:?} mark_failed_sql must quote the table name"
            );
            assert!(
                dialect.insert_sql(table).contains(&quoted),
                "{dialect:?} insert_sql must quote the table name"
            );
            assert!(
                dialect.claim_sql(table, 1).contains(&quoted),
                "{dialect:?} claim_sql must quote the table name"
            );
            assert!(
                dialect.delete_from_main_sql(table).contains(&quoted),
                "{dialect:?} delete_from_main_sql must quote the table name"
            );
        }
    }
}
