//! Dialect-aware SQL statement generation for the scheduler store.
//!
//! The injection-safe identifier quoting and the database-clock instant
//! expressions are reused from [`hexeract_outbox_sql::Dialect`] so the
//! scheduler shares a single source of truth for those security- and
//! correctness-sensitive rules. The statements themselves are the
//! scheduler's own, because the `scheduled_messages` schema differs from the
//! outbox table.

use hexeract_outbox_sql::Dialect;

/// Columns returned for a claimed occurrence, in a fixed order.
///
/// The store maps a row in this column order onto a
/// [`hexeract_scheduler::ScheduledMessage`] plus its runtime lease state.
pub(crate) const CLAIM_COLUMNS: &str = "schedule_id, event_type, payload, trigger_kind, cron_expr, \
     scheduled_for, target_kind, target_routing_key, attempts, max_attempts, leased_until";

/// The SQL literal for boolean false in this dialect.
///
/// PostgreSQL and MySQL accept `FALSE`; SQLite stores booleans as integers.
fn false_literal(dialect: Dialect) -> &'static str {
    match dialect {
        Dialect::Sqlite => "0",
        _ => "FALSE",
    }
}

/// The SQL literal for boolean true in this dialect.
///
/// PostgreSQL and MySQL accept `TRUE`; SQLite stores booleans as integers.
fn true_literal(dialect: Dialect) -> &'static str {
    match dialect {
        Dialect::Sqlite => "1",
        _ => "TRUE",
    }
}

/// Prefix each comma-separated column in `columns` with the quoted table name.
///
/// PostgreSQL's claim joins the target table against a `due` CTE that also
/// exposes `schedule_id`, so a bare `RETURNING schedule_id` is ambiguous. The
/// columns are qualified to disambiguate them against the CTE.
#[cfg(any(feature = "postgres", feature = "sqlite"))]
fn qualify_columns(qtable: &str, columns: &str) -> String {
    columns
        .split(", ")
        .map(|column| format!("{qtable}.{column}"))
        .collect::<Vec<_>>()
        .join(", ")
}

/// The eligibility predicate shared by every claim variant (without a leading
/// `WHERE`).
///
/// An occurrence is eligible when it is due against the database clock, not
/// terminal (delivered, cancelled or dead-lettered), not paused, still within
/// its attempt budget, and free of an active lease.
fn eligible_predicate(dialect: Dialect) -> String {
    let now = dialect.now_expr();
    let not_paused = false_literal(dialect);
    format!(
        "scheduled_for <= {now} \
           AND delivered_at IS NULL \
           AND cancelled_at IS NULL \
           AND dead_lettered_at IS NULL \
           AND paused = {not_paused} \
           AND attempts < max_attempts \
           AND (leased_until IS NULL OR leased_until <= {now})"
    )
}

/// `INSERT` for a new schedule. Attempts, paused and timestamps use their
/// column defaults; nine columns are bound.
pub(crate) fn insert_sql(dialect: Dialect, table: &str) -> String {
    let qtable = dialect.quote_identifier(table);
    let placeholders = (1..=9)
        .map(|i| dialect.placeholder(i))
        .collect::<Vec<_>>()
        .join(", ");
    format!(
        "INSERT INTO {qtable} \
         (schedule_id, event_type, payload, trigger_kind, cron_expr, scheduled_for, \
          target_kind, target_routing_key, max_attempts) \
         VALUES ({placeholders})"
    )
}

/// Combined claim for PostgreSQL and SQLite, which support
/// `UPDATE ... RETURNING`.
///
/// PostgreSQL locks the due rows with `FOR UPDATE SKIP LOCKED` inside a CTE so
/// competing workers do not contend; SQLite serializes writes through a single
/// writer and omits the lock. Both stamp the lease from the database clock
/// (parameter 1) and consume one attempt, then return the claimed rows.
#[cfg(any(feature = "postgres", feature = "sqlite"))]
pub(crate) fn claim_returning_sql(dialect: Dialect, table: &str) -> String {
    let qtable = dialect.quote_identifier(table);
    let lease = dialect.now_plus_interval_expr(1);
    let limit = dialect.placeholder(2);
    let eligible = eligible_predicate(dialect);
    match dialect {
        Dialect::Postgres => {
            let returning = qualify_columns(&qtable, CLAIM_COLUMNS);
            format!(
                "WITH due AS ( \
                     SELECT schedule_id FROM {qtable} \
                     WHERE {eligible} \
                     ORDER BY scheduled_for \
                     LIMIT {limit} \
                     FOR UPDATE SKIP LOCKED \
                 ) \
                 UPDATE {qtable} SET leased_until = {lease}, attempts = attempts + 1 \
                 FROM due WHERE {qtable}.schedule_id = due.schedule_id \
                 RETURNING {returning}"
            )
        }
        _ => format!(
            "UPDATE {qtable} SET leased_until = {lease}, attempts = attempts + 1 \
             WHERE schedule_id IN ( \
                 SELECT schedule_id FROM {qtable} \
                 WHERE {eligible} \
                 ORDER BY scheduled_for \
                 LIMIT {limit} \
             ) \
             RETURNING {CLAIM_COLUMNS}"
        ),
    }
}

/// MySQL step 1: select and lock the due rows.
///
/// MySQL has no `UPDATE ... RETURNING`, so the store claims in a transaction:
/// this statement selects and locks the eligible rows with
/// `FOR UPDATE SKIP LOCKED`, then [`mysql_claim_update_sql`] leases them and
/// [`mysql_claim_reselect_sql`] reads the leased rows back.
#[cfg(feature = "mysql")]
pub(crate) fn mysql_claim_select_sql(table: &str) -> String {
    let qtable = Dialect::MySql.quote_identifier(table);
    let limit = Dialect::MySql.placeholder(1);
    let eligible = eligible_predicate(Dialect::MySql);
    format!(
        "SELECT {CLAIM_COLUMNS} FROM {qtable} \
         WHERE {eligible} \
         ORDER BY scheduled_for \
         LIMIT {limit} \
         FOR UPDATE SKIP LOCKED"
    )
}

/// MySQL step 2: lease the selected rows and consume one attempt.
///
/// `n` is the number of schedule ids selected in step 1 and must be bounded by
/// the caller (the claim batch size) so the `IN` list stays well under the
/// bind-parameter limit. Parameter 1 is the lease interval; parameters 2..=n+1
/// are the schedule ids.
#[cfg(feature = "mysql")]
pub(crate) fn mysql_claim_update_sql(table: &str, n: usize) -> String {
    let qtable = Dialect::MySql.quote_identifier(table);
    let lease = Dialect::MySql.now_plus_interval_expr(1);
    let ids = (2..=n + 1)
        .map(|i| Dialect::MySql.placeholder(i))
        .collect::<Vec<_>>()
        .join(", ");
    format!(
        "UPDATE {qtable} SET leased_until = {lease}, attempts = attempts + 1 \
         WHERE schedule_id IN ({ids})"
    )
}

/// MySQL step 3: read the leased rows back, with their incremented attempt
/// counter and stamped lease.
#[cfg(feature = "mysql")]
pub(crate) fn mysql_claim_reselect_sql(table: &str, n: usize) -> String {
    let qtable = Dialect::MySql.quote_identifier(table);
    let ids = (1..=n)
        .map(|i| Dialect::MySql.placeholder(i))
        .collect::<Vec<_>>()
        .join(", ");
    format!("SELECT {CLAIM_COLUMNS} FROM {qtable} WHERE schedule_id IN ({ids})")
}

/// Mark a one-shot schedule delivered and release its lease, only if it is
/// not already terminal or cancelled and the row still carries the lease
/// (parameter 2) and the attempt number (parameter 3) of the caller's claim.
///
/// The `leased_until = {lease} AND attempts = {attempts}` fencing predicate is
/// the store-side half of the crash-safety contract: a worker whose lease has
/// since been reclaimed by another worker (see
/// [`crate::postgres::PgScheduleStore::mark_delivered`] and its siblings)
/// updates zero rows instead of clobbering the new owner's state.
pub(crate) fn mark_delivered_sql(dialect: Dialect, table: &str) -> String {
    let qtable = dialect.quote_identifier(table);
    let now = dialect.now_expr();
    let id = dialect.placeholder(1);
    let lease = dialect.placeholder(2);
    let attempts = dialect.placeholder(3);
    format!(
        "UPDATE {qtable} SET delivered_at = {now}, leased_until = NULL \
         WHERE schedule_id = {id} AND leased_until = {lease} AND attempts = {attempts} \
           AND delivered_at IS NULL AND cancelled_at IS NULL AND dead_lettered_at IS NULL"
    )
}

/// Advance a recurring schedule to its next occurrence (parameter 1), reset the
/// attempt counter and release the lease, only if it is not terminal or
/// cancelled and the row still carries the lease (parameter 3) and the attempt
/// number (parameter 4) of the caller's claim. See [`mark_delivered_sql`] for
/// the fencing rationale.
pub(crate) fn reschedule_sql(dialect: Dialect, table: &str) -> String {
    let qtable = dialect.quote_identifier(table);
    let next = dialect.placeholder(1);
    let id = dialect.placeholder(2);
    let lease = dialect.placeholder(3);
    let attempts = dialect.placeholder(4);
    format!(
        "UPDATE {qtable} \
         SET scheduled_for = {next}, attempts = 0, leased_until = NULL, last_error = NULL \
         WHERE schedule_id = {id} AND leased_until = {lease} AND attempts = {attempts} \
           AND delivered_at IS NULL AND cancelled_at IS NULL AND dead_lettered_at IS NULL"
    )
}

/// Defer the next claim of a failed occurrence by pushing `leased_until`
/// forward to the database clock plus a bound retry interval (parameter 1),
/// recording the last error (parameter 2), only if the row still carries the
/// lease (parameter 4) and the attempt number (parameter 5) of the caller's
/// claim.
///
/// Semantics:
/// - Sets `leased_until` to the **database** clock plus the bound interval,
///   never a caller-supplied absolute instant, so the retry deadline is
///   immune to skew between the worker host and the database host (mirroring
///   the claim's own lease anchoring, #230).
/// - Sets `last_error = error` for observability.
/// - Does NOT touch `attempts`, `scheduled_for`, or `status`: the attempt was
///   already counted at claim time, and the schedule stays pending.
/// - Fenced on the claim; see [`mark_delivered_sql`].
/// - Idempotent: a zero-row UPDATE when no pending schedule matches is fine.
pub(crate) fn mark_failed_sql(dialect: Dialect, table: &str) -> String {
    let qtable = dialect.quote_identifier(table);
    let retry_in = dialect.now_plus_interval_expr(1);
    let error = dialect.placeholder(2);
    let id = dialect.placeholder(3);
    let lease = dialect.placeholder(4);
    let attempts = dialect.placeholder(5);
    format!(
        "UPDATE {qtable} \
         SET leased_until = {retry_in}, last_error = {error} \
         WHERE schedule_id = {id} AND leased_until = {lease} AND attempts = {attempts} \
           AND delivered_at IS NULL AND cancelled_at IS NULL AND dead_lettered_at IS NULL"
    )
}

/// Move a schedule to the dead-letter state with the last error (parameter 1),
/// only if it is not already terminal or cancelled and the row still carries
/// the lease (parameter 3) and the attempt number (parameter 4) of the caller's
/// claim. See [`mark_delivered_sql`] for the fencing rationale.
pub(crate) fn mark_dead_lettered_sql(dialect: Dialect, table: &str) -> String {
    let qtable = dialect.quote_identifier(table);
    let now = dialect.now_expr();
    let error = dialect.placeholder(1);
    let id = dialect.placeholder(2);
    let lease = dialect.placeholder(3);
    let attempts = dialect.placeholder(4);
    format!(
        "UPDATE {qtable} SET dead_lettered_at = {now}, last_error = {error}, leased_until = NULL \
         WHERE schedule_id = {id} AND leased_until = {lease} AND attempts = {attempts} \
           AND delivered_at IS NULL AND cancelled_at IS NULL AND dead_lettered_at IS NULL"
    )
}

/// Dead-letter, in one statement, every non-terminal, non-paused schedule
/// whose attempt budget is exhausted and whose lease has expired or was
/// never taken, recording the last error (parameter 1).
///
/// Unlike the four acknowledgements above, this statement carries no lease
/// parameter: it does not fence on a caller-held token, it sweeps whichever
/// rows the eligibility predicate matches. Affected-row count is the sweep
/// count; every backend can read it directly from the `UPDATE` result, no
/// `RETURNING` needed.
pub(crate) fn dead_letter_exhausted_sql(dialect: Dialect, table: &str) -> String {
    let qtable = dialect.quote_identifier(table);
    let now = dialect.now_expr();
    let not_paused = false_literal(dialect);
    let error = dialect.placeholder(1);
    format!(
        "UPDATE {qtable} SET dead_lettered_at = {now}, last_error = {error}, leased_until = NULL \
         WHERE delivered_at IS NULL AND cancelled_at IS NULL AND dead_lettered_at IS NULL \
           AND paused = {not_paused} \
           AND attempts >= max_attempts \
           AND (leased_until IS NULL OR leased_until <= {now})"
    )
}

/// Undo the claim of `n` occurrences that were never dispatched: release the
/// lease and give the attempt back.
///
/// Each row is matched on the `(schedule_id, leased_until, attempts)` triple
/// its claim stamped; see [`mark_delivered_sql`] for the fencing rationale.
/// `attempts > 0` keeps the counter from going negative. PostgreSQL binds three
/// parallel arrays (`$1` UUIDs, `$2` timestamps, `$3` attempts); MySQL and
/// SQLite bind one triple per occurrence.
pub(crate) fn release_sql(dialect: Dialect, table: &str, n: usize) -> String {
    let qtable = dialect.quote_identifier(table);
    let update = format!("UPDATE {qtable} SET leased_until = NULL, attempts = attempts - 1");
    let unsettled = "attempts > 0 \
           AND delivered_at IS NULL AND cancelled_at IS NULL AND dead_lettered_at IS NULL";
    let claims = vec!["(?, ?, ?)"; n].join(", ");
    match dialect {
        Dialect::Postgres => format!(
            "{update} FROM UNNEST($1::uuid[], $2::timestamptz[], $3::integer[]) \
                 AS claimed(claimed_schedule_id, claimed_lease, claimed_attempts) \
             WHERE schedule_id = claimed.claimed_schedule_id \
               AND leased_until = claimed.claimed_lease \
               AND attempts = claimed.claimed_attempts \
               AND {unsettled}"
        ),
        Dialect::Sqlite => {
            format!(
                "{update} WHERE (schedule_id, leased_until, attempts) IN (VALUES {claims}) AND {unsettled}"
            )
        }
        _ => format!(
            "{update} WHERE (schedule_id, leased_until, attempts) IN ({claims}) AND {unsettled}"
        ),
    }
}

/// Cancel a schedule, only if it is not already terminal or cancelled.
///
/// The store treats a zero row count as either "not found" or "already
/// terminal" (disambiguated via the `exists_sql` probe), consistent with the
/// idempotent contract used by [`reschedule_sql`] and the other
/// acknowledgement statements: a schedule that already reached a terminal
/// outcome keeps that outcome instead of being clobbered to `Cancelled`.
pub(crate) fn cancel_sql(dialect: Dialect, table: &str) -> String {
    let qtable = dialect.quote_identifier(table);
    let now = dialect.now_expr();
    let id = dialect.placeholder(1);
    format!(
        "UPDATE {qtable} SET cancelled_at = {now}, leased_until = NULL \
         WHERE schedule_id = {id} \
           AND delivered_at IS NULL AND cancelled_at IS NULL AND dead_lettered_at IS NULL"
    )
}

/// Pause or resume a schedule (parameter 1 is the paused flag). The store
/// treats a zero row count as "not found".
pub(crate) fn set_paused_sql(dialect: Dialect, table: &str) -> String {
    let qtable = dialect.quote_identifier(table);
    let paused = dialect.placeholder(1);
    let id = dialect.placeholder(2);
    format!("UPDATE {qtable} SET paused = {paused} WHERE schedule_id = {id}")
}

/// Unpause a schedule AND realign it to a new occurrence (parameter 1),
/// resetting the attempt counter, clearing the last recorded error and
/// releasing any lease.
///
/// Only acts when the schedule is currently paused and non-terminal
/// (delivered, cancelled and dead-lettered rows are excluded so a stale
/// call cannot revive a finished schedule).
///
/// The store treats a zero-row result as: either "not found" (disambiguated
/// via the `exists_sql` probe) or "not paused / already terminal" (silent
/// no-op).
pub(crate) fn resume_with_next_sql(dialect: Dialect, table: &str) -> String {
    let qtable = dialect.quote_identifier(table);
    let not_paused = false_literal(dialect);
    let next = dialect.placeholder(1);
    let id = dialect.placeholder(2);
    format!(
        "UPDATE {qtable} \
         SET paused = {not_paused}, scheduled_for = {next}, attempts = 0, \
             last_error = NULL, leased_until = NULL \
         WHERE schedule_id = {id} \
           AND paused = {not_paused_inv} \
           AND delivered_at IS NULL AND cancelled_at IS NULL AND dead_lettered_at IS NULL",
        not_paused_inv = true_literal(dialect),
    )
}

/// Unpause a schedule without touching the stored occurrence.
///
/// `leased_until` is left alone: it holds either the lease of a dispatch still
/// in flight, which clearing would let another worker duplicate, or the retry
/// backoff of a failed one.
///
/// Only acts when the schedule is currently paused and non-terminal.
/// The store treats a zero-row result as "not found" (disambiguated via
/// the `exists_sql` probe) or "not paused / already terminal" (silent
/// no-op).
pub(crate) fn resume_only_sql(dialect: Dialect, table: &str) -> String {
    let qtable = dialect.quote_identifier(table);
    let not_paused = false_literal(dialect);
    let id = dialect.placeholder(1);
    format!(
        "UPDATE {qtable} \
         SET paused = {not_paused} \
         WHERE schedule_id = {id} \
           AND paused = {not_paused_inv} \
           AND delivered_at IS NULL AND cancelled_at IS NULL AND dead_lettered_at IS NULL",
        not_paused_inv = true_literal(dialect),
    )
}

/// Columns returned for a schedule snapshot, in a fixed order.
///
/// The store maps a row in this column order onto a
/// `hexeract_scheduler::ScheduleSnapshot`. Shared by [`inspect_sql`] and the
/// admin listing statements so the snapshot shape has one source of truth.
pub(crate) const SNAPSHOT_COLUMNS: &str = "schedule_id, trigger_kind, cron_expr, scheduled_for, attempts, max_attempts, \
     paused, last_error, delivered_at, cancelled_at, dead_lettered_at";

/// Read the columns needed to build a schedule snapshot.
pub(crate) fn inspect_sql(dialect: Dialect, table: &str) -> String {
    let qtable = dialect.quote_identifier(table);
    let id = dialect.placeholder(1);
    format!("SELECT {SNAPSHOT_COLUMNS} FROM {qtable} WHERE schedule_id = {id}")
}

/// List pending (non-terminal) schedules, oldest occurrence first, bounded by
/// a limit (parameter 1).
pub(crate) fn list_pending_sql(dialect: Dialect, table: &str) -> String {
    let qtable = dialect.quote_identifier(table);
    let limit = dialect.placeholder(1);
    format!(
        "SELECT {SNAPSHOT_COLUMNS} FROM {qtable} \
         WHERE delivered_at IS NULL AND cancelled_at IS NULL AND dead_lettered_at IS NULL \
         ORDER BY scheduled_for LIMIT {limit}"
    )
}

/// List dead-lettered schedules, most recently dead-lettered first, bounded
/// by a limit (parameter 1).
pub(crate) fn list_dead_letter_sql(dialect: Dialect, table: &str) -> String {
    let qtable = dialect.quote_identifier(table);
    let limit = dialect.placeholder(1);
    format!(
        "SELECT {SNAPSHOT_COLUMNS} FROM {qtable} \
         WHERE dead_lettered_at IS NOT NULL \
         ORDER BY dead_lettered_at DESC LIMIT {limit}"
    )
}

/// Replay a dead-lettered schedule (parameter 1): reset the attempt counter,
/// release the lease, clear the last error and unpause it, only if it is
/// currently dead-lettered.
///
/// `scheduled_for` is left alone because the occurrence id derives from it: a
/// new instant would hide the replay from consumer deduplication. The row is
/// already past due, so it is claimable at once.
pub(crate) fn replay_sql(dialect: Dialect, table: &str) -> String {
    let qtable = dialect.quote_identifier(table);
    let not_paused = false_literal(dialect);
    let id = dialect.placeholder(1);
    format!(
        "UPDATE {qtable} \
         SET attempts = 0, leased_until = NULL, last_error = NULL, \
             paused = {not_paused}, dead_lettered_at = NULL \
         WHERE schedule_id = {id} AND dead_lettered_at IS NOT NULL"
    )
}

/// Probe a schedule's existence, returning a single constant column when the
/// row is present.
///
/// Used to disambiguate a zero-row acknowledgement: MySQL reports affected
/// (changed) rows rather than matched rows, so a `set_paused` to an unchanged
/// value updates nothing even though the schedule exists. The store falls back
/// to this probe before deciding the schedule is absent.
pub(crate) fn exists_sql(dialect: Dialect, table: &str) -> String {
    let qtable = dialect.quote_identifier(table);
    let id = dialect.placeholder(1);
    format!("SELECT 1 FROM {qtable} WHERE schedule_id = {id}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(feature = "postgres")]
    #[test]
    fn postgres_claim_locks_in_a_cte_and_returns_rows() {
        let sql = claim_returning_sql(Dialect::Postgres, "scheduled_messages");
        assert!(sql.contains("WITH due AS"));
        assert!(sql.contains("FOR UPDATE SKIP LOCKED"));
        assert!(sql.contains("RETURNING"));
        assert!(sql.contains("attempts = attempts + 1"));
        // Lease anchored to the DB clock plus the bound interval ($1), #230.
        assert!(sql.contains("NOW() +"));
        assert!(sql.contains("$1"));
        assert!(sql.contains("LIMIT $2"));
        assert!(sql.contains("FROM \"scheduled_messages\""));
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn sqlite_claim_uses_returning_without_skip_locked() {
        let sql = claim_returning_sql(Dialect::Sqlite, "scheduled_messages");
        assert!(sql.contains("RETURNING"));
        assert!(!sql.contains("FOR UPDATE SKIP LOCKED"));
        assert!(sql.contains("strftime"));
        assert!(sql.contains("paused = 0"));
        assert!(sql.contains('?'));
    }

    #[cfg(feature = "mysql")]
    #[test]
    fn mysql_claim_is_a_three_step_sequence_without_returning() {
        let select = mysql_claim_select_sql("scheduled_messages");
        assert!(select.contains("FROM `scheduled_messages`"));
        assert!(select.contains("FOR UPDATE SKIP LOCKED"));
        assert!(!select.contains('"'));

        let update = mysql_claim_update_sql("scheduled_messages", 3);
        assert!(update.contains("UPDATE `scheduled_messages`"));
        assert!(update.contains("attempts = attempts + 1"));
        assert!(update.contains("UTC_TIMESTAMP(6)"));
        assert!(update.contains("WHERE schedule_id IN (?, ?, ?)"));

        let reselect = mysql_claim_reselect_sql("scheduled_messages", 2);
        assert!(reselect.contains("SELECT"));
        assert!(reselect.contains("WHERE schedule_id IN (?, ?)"));

        // No dialect emits RETURNING for MySQL.
        for sql in [&select, &update, &reselect] {
            assert!(!sql.contains("RETURNING"), "MySQL has no RETURNING: {sql}");
        }
    }

    #[test]
    fn eligible_predicate_excludes_terminal_paused_and_leased() {
        let predicate = eligible_predicate(Dialect::Postgres);
        assert!(predicate.contains("delivered_at IS NULL"));
        assert!(predicate.contains("cancelled_at IS NULL"));
        assert!(predicate.contains("dead_lettered_at IS NULL"));
        assert!(predicate.contains("paused = FALSE"));
        assert!(predicate.contains("attempts < max_attempts"));
        assert!(predicate.contains("leased_until IS NULL OR leased_until <="));
    }

    #[test]
    fn sqlite_eligible_predicate_uses_integer_false() {
        assert!(eligible_predicate(Dialect::Sqlite).contains("paused = 0"));
    }

    #[test]
    fn insert_binds_nine_columns_quoted_per_dialect() {
        let pg = insert_sql(Dialect::Postgres, "scheduled_messages");
        assert!(pg.contains("INSERT INTO \"scheduled_messages\""));
        assert!(pg.contains("$1, $2, $3, $4, $5, $6, $7, $8, $9"));

        let mysql = insert_sql(Dialect::MySql, "scheduled_messages");
        assert!(mysql.contains("INSERT INTO `scheduled_messages`"));
        assert!(!mysql.contains('"'));
        assert!(mysql.contains("?, ?, ?, ?, ?, ?, ?, ?, ?"));
    }

    #[test]
    fn acknowledgement_statements_guard_against_terminal_states() {
        for dialect in [Dialect::Postgres, Dialect::MySql, Dialect::Sqlite] {
            for sql in [
                mark_delivered_sql(dialect, "scheduled_messages"),
                reschedule_sql(dialect, "scheduled_messages"),
                mark_dead_lettered_sql(dialect, "scheduled_messages"),
                mark_failed_sql(dialect, "scheduled_messages"),
                cancel_sql(dialect, "scheduled_messages"),
            ] {
                assert!(
                    sql.contains("delivered_at IS NULL")
                        && sql.contains("cancelled_at IS NULL")
                        && sql.contains("dead_lettered_at IS NULL"),
                    "{dialect:?} ack must not revive a terminal or cancelled schedule: {sql}"
                );
            }
        }
    }

    #[test]
    fn release_gives_the_attempt_back_under_the_lease_fence() {
        for dialect in [Dialect::Postgres, Dialect::MySql, Dialect::Sqlite] {
            let sql = release_sql(dialect, "scheduled_messages", 2);
            assert!(
                sql.contains("SET leased_until = NULL, attempts = attempts - 1"),
                "{dialect:?}: {sql}"
            );
            assert!(
                sql.contains("attempts > 0")
                    && sql.contains("delivered_at IS NULL")
                    && sql.contains("cancelled_at IS NULL")
                    && sql.contains("dead_lettered_at IS NULL"),
                "{dialect:?}: {sql}"
            );
            let fence = match dialect {
                Dialect::Postgres => {
                    "leased_until = claimed.claimed_lease AND attempts = claimed.claimed_attempts"
                }
                Dialect::Sqlite => {
                    "(schedule_id, leased_until, attempts) IN (VALUES (?, ?, ?), (?, ?, ?))"
                }
                _ => "(schedule_id, leased_until, attempts) IN ((?, ?, ?), (?, ?, ?))",
            };
            assert!(sql.contains(fence), "{dialect:?}: {sql}");
        }
    }

    #[test]
    fn the_four_acknowledgements_fence_on_the_caller_held_claim() {
        // #352: an ack must only apply while the row still carries the
        // lease and the attempt number of the caller's claim (#698), so a
        // zombie worker
        // whose lease was reclaimed cannot clobber the new owner's state.
        for dialect in [Dialect::Postgres, Dialect::MySql, Dialect::Sqlite] {
            let ph = |i| dialect.placeholder(i);
            assert!(
                mark_delivered_sql(dialect, "scheduled_messages").contains(&format!(
                    "leased_until = {} AND attempts = {}",
                    ph(2),
                    ph(3)
                )),
                "{dialect:?} mark_delivered must fence on the claim"
            );
            assert!(
                reschedule_sql(dialect, "scheduled_messages").contains(&format!(
                    "leased_until = {} AND attempts = {}",
                    ph(3),
                    ph(4)
                )),
                "{dialect:?} reschedule must fence on the claim"
            );
            assert!(
                mark_failed_sql(dialect, "scheduled_messages").contains(&format!(
                    "leased_until = {} AND attempts = {}",
                    ph(4),
                    ph(5)
                )),
                "{dialect:?} mark_failed must fence on the claim"
            );
            assert!(
                mark_dead_lettered_sql(dialect, "scheduled_messages").contains(&format!(
                    "leased_until = {} AND attempts = {}",
                    ph(3),
                    ph(4)
                )),
                "{dialect:?} mark_dead_lettered must fence on the claim"
            );
        }
    }

    #[test]
    fn mark_failed_anchors_the_new_lease_on_the_database_clock_plus_a_bound_interval() {
        // #355: retry scheduling must never bind a caller-supplied absolute
        // instant; the backend derives it from its own clock.
        let pg = mark_failed_sql(Dialect::Postgres, "scheduled_messages");
        assert!(
            pg.contains("leased_until = (NOW() +"),
            "must defer via the DB-clock interval expression: {pg}"
        );
        assert!(pg.contains("last_error = $2"), "must record error: {pg}");
        let (assignments, _) = pg.split_once("WHERE").expect("a WHERE clause");
        assert!(
            !assignments.contains("attempts"),
            "must not modify attempts: {pg}"
        );
        assert!(
            !pg.contains("scheduled_for"),
            "must not modify scheduled_for: {pg}"
        );
        assert!(
            pg.contains("WHERE schedule_id = $3"),
            "must filter by schedule_id: {pg}"
        );
        assert!(pg.contains("leased_until = $4"), "must fence: {pg}");

        let mysql = mark_failed_sql(Dialect::MySql, "scheduled_messages");
        assert!(mysql.contains("UTC_TIMESTAMP(6) + INTERVAL"));
        let sqlite = mark_failed_sql(Dialect::Sqlite, "scheduled_messages");
        assert!(sqlite.contains("strftime("));
    }

    #[test]
    fn reschedule_resets_attempts_and_clears_lease() {
        let sql = reschedule_sql(Dialect::Postgres, "scheduled_messages");
        assert!(sql.contains("attempts = 0"));
        assert!(sql.contains("leased_until = NULL"));
        assert!(sql.contains("scheduled_for = $1"));
        assert!(sql.contains("WHERE schedule_id = $2"));
        assert!(sql.contains("leased_until = $3"));
    }

    #[test]
    fn resume_statements_only_revive_a_paused_non_terminal_schedule() {
        for dialect in [Dialect::Postgres, Dialect::MySql, Dialect::Sqlite] {
            let paused_true = true_literal(dialect);
            let paused_false = false_literal(dialect);
            for sql in [
                resume_with_next_sql(dialect, "scheduled_messages"),
                resume_only_sql(dialect, "scheduled_messages"),
            ] {
                assert!(
                    sql.contains(&format!("paused = {paused_true}")),
                    "{dialect:?} resume must only act on a paused schedule: {sql}"
                );
                assert!(
                    sql.contains(&format!("SET paused = {paused_false}")),
                    "{dialect:?} resume must clear the paused flag: {sql}"
                );
                assert!(
                    sql.contains("delivered_at IS NULL")
                        && sql.contains("cancelled_at IS NULL")
                        && sql.contains("dead_lettered_at IS NULL"),
                    "{dialect:?} resume must not revive a terminal schedule: {sql}"
                );
            }
        }
    }

    #[test]
    fn resume_with_next_realigns_and_resets_attempts() {
        let sql = resume_with_next_sql(Dialect::Postgres, "scheduled_messages");
        assert!(sql.contains("scheduled_for = $1"), "must realign: {sql}");
        assert!(sql.contains("attempts = 0"), "must reset attempts: {sql}");
        assert!(sql.contains("last_error = NULL"), "must clear error: {sql}");
        assert!(
            sql.contains("leased_until = NULL"),
            "must release any lease: {sql}"
        );
        assert!(sql.contains("WHERE schedule_id = $2"), "must filter: {sql}");
    }

    #[test]
    fn resume_only_leaves_the_occurrence_untouched() {
        let sql = resume_only_sql(Dialect::Postgres, "scheduled_messages");
        assert!(
            !sql.contains("scheduled_for"),
            "must not touch the occurrence: {sql}"
        );
        assert!(
            !sql.contains("attempts"),
            "must not touch the attempt counter: {sql}"
        );
        assert!(
            !sql.contains("leased_until"),
            "must not touch the lease or the retry backoff: {sql}"
        );
        assert!(sql.contains("WHERE schedule_id = $1"), "must filter: {sql}");
    }

    #[test]
    fn cancel_and_set_paused_quote_identifiers() {
        for dialect in [Dialect::Postgres, Dialect::MySql, Dialect::Sqlite] {
            let quoted = dialect.quote_identifier("scheduled_messages");
            assert!(cancel_sql(dialect, "scheduled_messages").contains(&quoted));
            assert!(set_paused_sql(dialect, "scheduled_messages").contains(&quoted));
        }
    }

    #[test]
    fn statements_quote_reserved_word_table_names() {
        // A table named `order` is a reserved word; every statement must embed
        // it quoted so it does not raise a syntax error at runtime.
        for dialect in [Dialect::Postgres, Dialect::MySql, Dialect::Sqlite] {
            let quoted = dialect.quote_identifier("order");
            assert!(insert_sql(dialect, "order").contains(&quoted));
            assert!(mark_delivered_sql(dialect, "order").contains(&quoted));
            assert!(inspect_sql(dialect, "order").contains(&quoted));
        }
    }

    #[test]
    fn dead_letter_exhausted_sweeps_by_column_comparison_with_no_lease_parameter() {
        // #331: the sweeper matches crash-exhausted rows purely on their own
        // attempts/max_attempts columns; unlike the four acknowledgements, it
        // carries no caller-supplied lease to fence on.
        for dialect in [Dialect::Postgres, Dialect::MySql, Dialect::Sqlite] {
            let sql = dead_letter_exhausted_sql(dialect, "scheduled_messages");
            assert!(
                sql.contains("attempts >= max_attempts"),
                "{dialect:?} must compare the row's own attempts to its own budget: {sql}"
            );
            assert!(
                sql.contains("leased_until IS NULL OR leased_until <="),
                "{dialect:?} must only sweep an expired or never-taken lease: {sql}"
            );
            assert!(
                sql.contains("delivered_at IS NULL")
                    && sql.contains("cancelled_at IS NULL")
                    && sql.contains("dead_lettered_at IS NULL"),
                "{dialect:?} must exclude terminal rows: {sql}"
            );
            assert!(
                sql.contains(&format!("paused = {}", false_literal(dialect))),
                "{dialect:?} must exclude paused rows: {sql}"
            );
            assert!(
                sql.contains("dead_lettered_at ="),
                "{dialect:?} must move the row to the dead-letter state: {sql}"
            );
            assert!(
                sql.contains("leased_until = NULL"),
                "{dialect:?} must release the lease: {sql}"
            );
        }
    }

    #[test]
    fn dead_letter_exhausted_binds_only_the_error_message() {
        // Exactly one bind parameter (the error text); everything else in the
        // predicate is a bare column comparison or a dialect literal.
        let pg = dead_letter_exhausted_sql(Dialect::Postgres, "scheduled_messages");
        assert!(pg.contains("last_error = $1"), "{pg}");
        assert!(!pg.contains("$2"), "must bind no parameter beyond $1: {pg}");

        let mysql = dead_letter_exhausted_sql(Dialect::MySql, "scheduled_messages");
        assert_eq!(
            mysql.matches('?').count(),
            1,
            "MySQL must bind exactly one ?: {mysql}"
        );

        let sqlite = dead_letter_exhausted_sql(Dialect::Sqlite, "scheduled_messages");
        assert_eq!(
            sqlite.matches('?').count(),
            1,
            "SQLite must bind exactly one ?: {sqlite}"
        );
    }
}

#[cfg(test)]
mod admin_tests {
    use super::*;
    use hexeract_outbox_sql::Dialect;

    #[test]
    fn list_pending_selects_non_terminal_ordered_and_limited() {
        let sql = list_pending_sql(Dialect::Postgres, "scheduled_messages");
        assert!(sql.contains("delivered_at IS NULL"));
        assert!(sql.contains("cancelled_at IS NULL"));
        assert!(sql.contains("dead_lettered_at IS NULL"));
        assert!(sql.contains("ORDER BY scheduled_for"));
        assert!(sql.contains("LIMIT $1"));
    }

    #[test]
    fn list_dead_letter_selects_dead_ordered_desc_and_limited() {
        let sql = list_dead_letter_sql(Dialect::Postgres, "scheduled_messages");
        assert!(sql.contains("dead_lettered_at IS NOT NULL"));
        assert!(sql.contains("ORDER BY dead_lettered_at DESC"));
        assert!(sql.contains("LIMIT $1"));
    }

    #[test]
    fn replay_clears_dead_letter_and_resets_guarded() {
        let sql = replay_sql(Dialect::Postgres, "scheduled_messages");
        assert!(sql.contains("dead_lettered_at = NULL"));
        assert!(sql.contains("attempts = 0"));
        assert!(sql.contains("last_error = NULL"));
        assert!(sql.contains("WHERE schedule_id = $1"));
        assert!(sql.contains("dead_lettered_at IS NOT NULL"));
        assert!(
            !sql.contains("scheduled_for"),
            "must keep the occurrence identity: {sql}"
        );
    }
}
