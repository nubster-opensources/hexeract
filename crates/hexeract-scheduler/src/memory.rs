use std::collections::HashMap;
use std::sync::Mutex;
use std::sync::MutexGuard;
use std::time::Duration;
use std::time::SystemTime;

use uuid::Uuid;

use crate::error::SchedulerError;
use crate::lease::ClaimToken;
use crate::lease::LeasedOccurrence;
use crate::schedule::ScheduledMessage;
use crate::snapshot::ScheduleSnapshot;
use crate::snapshot::ScheduleStatus;
use crate::store::ScheduleStore;

/// Stored row backing one schedule in the in-memory store.
pub(crate) struct StoredSchedule {
    pub(crate) message: ScheduledMessage,
    pub(crate) max_attempts: u32,
    pub(crate) attempts: u32,
    pub(crate) leased_until: Option<SystemTime>,
    pub(crate) status: ScheduleStatus,
    pub(crate) last_error: Option<String>,
    /// Instant the schedule was moved to [`ScheduleStatus::DeadLettered`].
    ///
    /// Not exposed on [`ScheduleSnapshot`]; it exists solely so
    /// `ScheduleAdmin::list_dead_letter` can order rows most-recent-first,
    /// matching the `dead_lettered_at DESC` ordering used by the SQL
    /// backends.
    pub(crate) dead_lettered_at: Option<SystemTime>,
}

impl StoredSchedule {
    pub(crate) fn to_snapshot(&self) -> ScheduleSnapshot {
        ScheduleSnapshot::new(
            self.message.schedule_id,
            self.status,
            self.message.scheduled_for,
            self.attempts,
            self.max_attempts,
            self.message.trigger.clone(),
            self.last_error.clone(),
        )
    }
}

/// Look up a schedule and return a mutable borrow only when it is not terminal
/// and still carries the lease deadline and attempt number of `claim`.
///
/// A paused schedule qualifies: pausing excludes it from future claims, it does
/// not revoke the claim of a dispatch already in flight.
///
/// This is the in-memory mirror of the `WHERE ... AND leased_until = ? AND
/// attempts = ?` fencing every SQL backend applies to the acknowledgement
/// statements: a caller holding a stale token (its occurrence was reclaimed by another
/// worker in the meantime) gets `None` rather than a mutable handle onto a
/// row it no longer owns.
fn fenced_unsettled_mut(
    schedules: &mut HashMap<Uuid, StoredSchedule>,
    schedule_id: Uuid,
    claim: ClaimToken,
) -> Option<&mut StoredSchedule> {
    let stored = schedules.get_mut(&schedule_id)?;
    if matches!(
        stored.status,
        ScheduleStatus::Pending | ScheduleStatus::Paused
    ) && stored.leased_until == Some(claim.leased_until())
        && stored.attempts == claim.attempts()
    {
        Some(stored)
    } else {
        None
    }
}

/// An in-memory [`ScheduleStore`] for tests and the worker test harness.
///
/// It implements the full claim and lease contract in process, with no
/// database, and is the reference the worker is exercised against. Every
/// operation is synchronous under a mutex, so the returned futures resolve
/// immediately; it is not tuned for production throughput.
#[derive(Default)]
pub struct InMemoryScheduleStore {
    schedules: Mutex<HashMap<Uuid, StoredSchedule>>,
}

impl InMemoryScheduleStore {
    /// Create an empty store.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    pub(crate) fn lock(
        &self,
    ) -> Result<MutexGuard<'_, HashMap<Uuid, StoredSchedule>>, SchedulerError> {
        self.schedules
            .lock()
            .map_err(|_| SchedulerError::internal("schedule store mutex poisoned"))
    }
}

impl ScheduleStore for InMemoryScheduleStore {
    async fn insert(
        &self,
        message: &ScheduledMessage,
        max_attempts: u32,
    ) -> Result<(), SchedulerError> {
        let mut schedules = self.lock()?;
        schedules.insert(
            message.schedule_id,
            StoredSchedule {
                message: message.clone(),
                max_attempts,
                attempts: 0,
                leased_until: None,
                status: ScheduleStatus::Pending,
                last_error: None,
                dead_lettered_at: None,
            },
        );
        Ok(())
    }

    async fn claim_due(
        &self,
        now: SystemTime,
        batch_size: usize,
        lease: Duration,
    ) -> Result<Vec<LeasedOccurrence>, SchedulerError> {
        let leased_until = now
            .checked_add(lease)
            .ok_or_else(|| SchedulerError::internal("lease deadline overflow"))?;
        let mut schedules = self.lock()?;
        let mut due: Vec<&mut StoredSchedule> = schedules
            .values_mut()
            .filter(|stored| {
                stored.status == ScheduleStatus::Pending
                    && stored.message.scheduled_for <= now
                    && stored.leased_until.is_none_or(|until| until <= now)
                    && stored.attempts < stored.max_attempts
            })
            .collect();
        due.sort_unstable_by_key(|stored| stored.message.scheduled_for);
        let claimed = due
            .into_iter()
            .take(batch_size)
            .map(|stored| {
                stored.attempts += 1;
                stored.leased_until = Some(leased_until);
                LeasedOccurrence::new(
                    stored.message.clone(),
                    stored.attempts,
                    stored.max_attempts,
                    leased_until,
                )
            })
            .collect();
        Ok(claimed)
    }

    async fn mark_delivered(
        &self,
        schedule_id: Uuid,
        claim: ClaimToken,
    ) -> Result<bool, SchedulerError> {
        let mut schedules = self.lock()?;
        let Some(stored) = fenced_unsettled_mut(&mut schedules, schedule_id, claim) else {
            return Ok(false);
        };
        stored.status = ScheduleStatus::Delivered;
        stored.leased_until = None;
        Ok(true)
    }

    async fn reschedule(
        &self,
        schedule_id: Uuid,
        next: SystemTime,
        claim: ClaimToken,
    ) -> Result<bool, SchedulerError> {
        let mut schedules = self.lock()?;
        let Some(stored) = fenced_unsettled_mut(&mut schedules, schedule_id, claim) else {
            return Ok(false);
        };
        stored.message.scheduled_for = next;
        stored.attempts = 0;
        stored.leased_until = None;
        stored.last_error = None;
        Ok(true)
    }

    async fn mark_failed(
        &self,
        schedule_id: Uuid,
        retry_in: Duration,
        error: &str,
        claim: ClaimToken,
    ) -> Result<bool, SchedulerError> {
        let mut schedules = self.lock()?;
        let Some(stored) = fenced_unsettled_mut(&mut schedules, schedule_id, claim) else {
            return Ok(false);
        };
        let retry_at = SystemTime::now()
            .checked_add(retry_in)
            .ok_or_else(|| SchedulerError::internal("retry deadline overflow"))?;
        stored.leased_until = Some(retry_at);
        stored.last_error = Some(error.to_owned());
        Ok(true)
    }

    async fn mark_dead_lettered(
        &self,
        schedule_id: Uuid,
        error: &str,
        claim: ClaimToken,
    ) -> Result<bool, SchedulerError> {
        let mut schedules = self.lock()?;
        let Some(stored) = fenced_unsettled_mut(&mut schedules, schedule_id, claim) else {
            return Ok(false);
        };
        stored.status = ScheduleStatus::DeadLettered;
        stored.leased_until = None;
        stored.last_error = Some(error.to_owned());
        stored.dead_lettered_at = Some(SystemTime::now());
        Ok(true)
    }

    async fn dead_letter_exhausted(&self) -> Result<u64, SchedulerError> {
        let mut schedules = self.lock()?;
        let now = SystemTime::now();
        let mut swept = 0u64;
        for stored in schedules.values_mut() {
            let is_exhausted = stored.attempts >= stored.max_attempts;
            let lease_free = stored.leased_until.is_none_or(|until| until <= now);
            if stored.status == ScheduleStatus::Pending && is_exhausted && lease_free {
                stored.status = ScheduleStatus::DeadLettered;
                stored.leased_until = None;
                stored.last_error = Some(crate::store::DEAD_LETTER_EXHAUSTED_MESSAGE.to_owned());
                stored.dead_lettered_at = Some(now);
                swept += 1;
            }
        }
        Ok(swept)
    }

    async fn release(&self, claims: &[(Uuid, ClaimToken)]) -> Result<u64, SchedulerError> {
        let mut schedules = self.lock()?;
        let mut released = 0u64;
        for (schedule_id, claim) in claims {
            if let Some(stored) = fenced_unsettled_mut(&mut schedules, *schedule_id, *claim) {
                stored.attempts = stored.attempts.saturating_sub(1);
                stored.leased_until = None;
                released += 1;
            }
        }
        Ok(released)
    }

    async fn cancel(&self, schedule_id: Uuid) -> Result<(), SchedulerError> {
        let mut schedules = self.lock()?;
        let stored = schedules
            .get_mut(&schedule_id)
            .ok_or_else(|| SchedulerError::schedule_not_found(schedule_id))?;
        let is_terminal = matches!(
            stored.status,
            ScheduleStatus::Delivered | ScheduleStatus::Cancelled | ScheduleStatus::DeadLettered
        );
        if !is_terminal {
            stored.status = ScheduleStatus::Cancelled;
            stored.leased_until = None;
        }
        Ok(())
    }

    async fn set_paused(&self, schedule_id: Uuid, paused: bool) -> Result<(), SchedulerError> {
        let mut schedules = self.lock()?;
        let stored = schedules
            .get_mut(&schedule_id)
            .ok_or_else(|| SchedulerError::schedule_not_found(schedule_id))?;
        match (paused, stored.status) {
            (true, ScheduleStatus::Pending) => stored.status = ScheduleStatus::Paused,
            (false, ScheduleStatus::Paused) => stored.status = ScheduleStatus::Pending,
            _ => {}
        }
        Ok(())
    }

    async fn inspect(&self, schedule_id: Uuid) -> Result<Option<ScheduleSnapshot>, SchedulerError> {
        let schedules = self.lock()?;
        Ok(schedules.get(&schedule_id).map(StoredSchedule::to_snapshot))
    }

    async fn resume(
        &self,
        schedule_id: Uuid,
        next: Option<SystemTime>,
    ) -> Result<(), SchedulerError> {
        let mut schedules = self.lock()?;
        let stored = schedules
            .get_mut(&schedule_id)
            .ok_or_else(|| SchedulerError::schedule_not_found(schedule_id))?;
        if stored.status != ScheduleStatus::Paused {
            return Ok(());
        }
        stored.status = ScheduleStatus::Pending;
        if let Some(next_time) = next {
            stored.message.scheduled_for = next_time;
            stored.attempts = 0;
            stored.last_error = None;
            stored.leased_until = None;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::InMemoryScheduleStore;
    use crate::error::SchedulerError;
    use crate::lease::ClaimToken;
    use crate::schedule::ScheduledMessage;
    use crate::snapshot::ScheduleStatus;
    use crate::store::ScheduleStore;
    use crate::target::Target;
    use hexeract_outbox::Event;
    use serde::{Deserialize, Serialize};
    use std::time::{Duration, SystemTime, UNIX_EPOCH};
    use uuid::Uuid;

    #[derive(Debug, Serialize, Deserialize)]
    struct ReminderDue;

    impl Event for ReminderDue {
        const EVENT_TYPE: &'static str = "reminders.due";
    }

    const LEASE: Duration = Duration::from_secs(30);

    fn base() -> SystemTime {
        UNIX_EPOCH + Duration::from_secs(1_000)
    }

    fn delay_message(at: SystemTime) -> ScheduledMessage {
        ScheduledMessage::delay(Target::mediator(), at, &ReminderDue).expect("serializes")
    }

    async fn insert_delay(
        store: &InMemoryScheduleStore,
        at: SystemTime,
        max_attempts: u32,
    ) -> Uuid {
        let message = delay_message(at);
        let schedule_id = message.schedule_id;
        store
            .insert(&message, max_attempts)
            .await
            .expect("insert succeeds");
        schedule_id
    }

    #[tokio::test]
    async fn insert_then_inspect_reports_pending() {
        let store = InMemoryScheduleStore::default();
        let schedule_id = insert_delay(&store, base(), 5).await;
        let snapshot = store
            .inspect(schedule_id)
            .await
            .expect("inspect succeeds")
            .expect("schedule exists");
        assert_eq!(snapshot.status, ScheduleStatus::Pending);
        assert_eq!(snapshot.scheduled_for, base());
        assert_eq!(snapshot.attempts, 0);
        assert_eq!(snapshot.max_attempts, 5);
    }

    #[tokio::test]
    async fn claim_due_returns_due_schedules_and_increments_attempts() {
        let store = InMemoryScheduleStore::default();
        let schedule_id = insert_delay(&store, base(), 5).await;
        let claimed = store
            .claim_due(base(), 10, LEASE)
            .await
            .expect("claim succeeds");
        assert_eq!(claimed.len(), 1);
        assert_eq!(claimed[0].attempts, 1);
        assert_eq!(claimed[0].leased_until, base() + LEASE);
        let snapshot = store.inspect(schedule_id).await.unwrap().unwrap();
        assert_eq!(snapshot.attempts, 1);
    }

    #[tokio::test]
    async fn claim_due_excludes_not_yet_due() {
        let store = InMemoryScheduleStore::default();
        insert_delay(&store, base() + Duration::from_secs(100), 5).await;
        let claimed = store.claim_due(base(), 10, LEASE).await.unwrap();
        assert!(claimed.is_empty());
    }

    #[tokio::test]
    async fn claim_due_excludes_paused() {
        let store = InMemoryScheduleStore::default();
        let schedule_id = insert_delay(&store, base(), 5).await;
        store.set_paused(schedule_id, true).await.unwrap();
        let claimed = store.claim_due(base(), 10, LEASE).await.unwrap();
        assert!(claimed.is_empty());
    }

    #[tokio::test]
    async fn claim_due_excludes_cancelled() {
        let store = InMemoryScheduleStore::default();
        let schedule_id = insert_delay(&store, base(), 5).await;
        store.cancel(schedule_id).await.unwrap();
        let claimed = store.claim_due(base(), 10, LEASE).await.unwrap();
        assert!(claimed.is_empty());
    }

    #[tokio::test]
    async fn claim_due_excludes_an_active_lease() {
        let store = InMemoryScheduleStore::default();
        insert_delay(&store, base(), 5).await;
        let first = store.claim_due(base(), 10, LEASE).await.unwrap();
        assert_eq!(first.len(), 1);
        let second = store
            .claim_due(base() + Duration::from_secs(10), 10, LEASE)
            .await
            .unwrap();
        assert!(second.is_empty());
    }

    #[tokio::test]
    async fn an_expired_lease_is_reclaimed_as_the_same_occurrence() {
        let store = InMemoryScheduleStore::default();
        insert_delay(&store, base(), 5).await;
        let first = store.claim_due(base(), 10, LEASE).await.unwrap();
        assert_eq!(first.len(), 1);
        assert_eq!(first[0].attempts, 1);
        let blocked = store
            .claim_due(base() + Duration::from_secs(10), 10, LEASE)
            .await
            .unwrap();
        assert!(blocked.is_empty());
        let reclaimed = store
            .claim_due(base() + Duration::from_secs(31), 10, LEASE)
            .await
            .unwrap();
        assert_eq!(reclaimed.len(), 1);
        assert_eq!(reclaimed[0].attempts, 2);
        assert_eq!(reclaimed[0].occurrence_id(), first[0].occurrence_id());
    }

    #[tokio::test]
    async fn claim_due_excludes_delivered_schedules() {
        let store = InMemoryScheduleStore::default();
        let schedule_id = insert_delay(&store, base(), 5).await;
        let first = store.claim_due(base(), 10, LEASE).await.unwrap();
        let applied = store
            .mark_delivered(schedule_id, first[0].claim_token())
            .await
            .unwrap();
        assert!(applied);
        let claimed = store
            .claim_due(base() + Duration::from_secs(60), 10, LEASE)
            .await
            .unwrap();
        assert!(claimed.is_empty());
        let snapshot = store.inspect(schedule_id).await.unwrap().unwrap();
        assert_eq!(snapshot.status, ScheduleStatus::Delivered);
    }

    #[tokio::test]
    async fn claim_due_respects_the_batch_size() {
        let store = InMemoryScheduleStore::default();
        for _ in 0..3 {
            insert_delay(&store, base(), 5).await;
        }
        let claimed = store.claim_due(base(), 2, LEASE).await.unwrap();
        assert_eq!(claimed.len(), 2);
    }

    #[tokio::test]
    async fn claim_due_takes_the_oldest_occurrences_first() {
        let store = InMemoryScheduleStore::default();
        let mut ids = Vec::new();
        for age in [3, 9, 1, 7, 5, 8, 2, 6, 4] {
            let at = base() - Duration::from_secs(age);
            ids.push((age, insert_delay(&store, at, 5).await));
        }
        ids.sort_unstable_by_key(|(age, _)| std::cmp::Reverse(*age));
        let oldest_first: Vec<Uuid> = ids.into_iter().map(|(_, id)| id).collect();

        let mut claimed = Vec::new();
        for _ in 0..3 {
            let batch = store.claim_due(base(), 3, LEASE).await.unwrap();
            claimed.extend(batch.iter().map(|o| o.message.schedule_id));
        }

        assert_eq!(claimed, oldest_first);
    }

    #[tokio::test]
    async fn reschedule_advances_and_resets_attempts() {
        let store = InMemoryScheduleStore::default();
        let message =
            ScheduledMessage::cron(Target::outbox(), "0 0 * * *", base(), &ReminderDue).unwrap();
        let schedule_id = message.schedule_id;
        store.insert(&message, 5).await.unwrap();
        let claimed = store.claim_due(base(), 10, LEASE).await.unwrap();

        let next = base() + Duration::from_secs(86_400);
        let applied = store
            .reschedule(schedule_id, next, claimed[0].claim_token())
            .await
            .unwrap();
        assert!(applied);
        let snapshot = store.inspect(schedule_id).await.unwrap().unwrap();
        assert_eq!(snapshot.status, ScheduleStatus::Pending);
        assert_eq!(snapshot.scheduled_for, next);
        assert_eq!(snapshot.attempts, 0);

        let too_early = store.claim_due(base(), 10, LEASE).await.unwrap();
        assert!(too_early.is_empty());
        let claimed = store.claim_due(next, 10, LEASE).await.unwrap();
        assert_eq!(claimed.len(), 1);
        assert_eq!(claimed[0].attempts, 1);
    }

    /// `mark_failed` anchors the new lease on the store's own clock plus the
    /// relative `retry_in`, not on a caller-supplied absolute instant: the
    /// occurrence is unreclaimable before `retry_in` elapses and reclaimable
    /// once it has, observed against the real clock (`SystemTime::now`), not
    /// the synthetic `base()` used elsewhere in this file for `claim_due`.
    #[tokio::test]
    async fn mark_failed_defers_reclaim_until_retry_in_elapses() {
        let store = InMemoryScheduleStore::default();
        let due = SystemTime::now() - Duration::from_secs(60);
        let schedule_id = insert_delay(&store, due, 5).await;
        let first = store.claim_due(SystemTime::now(), 10, LEASE).await.unwrap();
        assert_eq!(first.len(), 1);
        assert_eq!(first[0].attempts, 1);

        let retry_in = Duration::from_millis(300);
        let applied = store
            .mark_failed(schedule_id, retry_in, "boom", first[0].claim_token())
            .await
            .unwrap();
        assert!(applied);

        let early = store.claim_due(SystemTime::now(), 10, LEASE).await.unwrap();
        assert!(
            early.is_empty(),
            "must not be reclaimable before retry_in elapses"
        );

        tokio::time::sleep(retry_in + Duration::from_millis(150)).await;

        let reclaimed = store.claim_due(SystemTime::now(), 10, LEASE).await.unwrap();
        assert_eq!(reclaimed.len(), 1);
        assert_eq!(reclaimed[0].attempts, 2);
        assert_eq!(reclaimed[0].occurrence_id(), first[0].occurrence_id());

        let snapshot = store.inspect(schedule_id).await.unwrap().unwrap();
        assert_eq!(snapshot.last_error.as_deref(), Some("boom"));
        assert_eq!(snapshot.status, ScheduleStatus::Pending);
    }

    #[tokio::test]
    async fn mark_dead_lettered_excludes_and_reports() {
        let store = InMemoryScheduleStore::default();
        let schedule_id = insert_delay(&store, base(), 5).await;
        let claimed = store.claim_due(base(), 10, LEASE).await.unwrap();
        let applied = store
            .mark_dead_lettered(schedule_id, "boom", claimed[0].claim_token())
            .await
            .unwrap();
        assert!(applied);
        let after = store.claim_due(base(), 10, LEASE).await.unwrap();
        assert!(after.is_empty());
        let snapshot = store.inspect(schedule_id).await.unwrap().unwrap();
        assert_eq!(snapshot.status, ScheduleStatus::DeadLettered);
        assert_eq!(snapshot.last_error.as_deref(), Some("boom"));
    }

    #[tokio::test]
    async fn cancel_unknown_schedule_errors() {
        let store = InMemoryScheduleStore::default();
        let error = store.cancel(Uuid::from_u128(123)).await.unwrap_err();
        assert!(matches!(error, SchedulerError::ScheduleNotFound { .. }));
    }

    #[tokio::test]
    async fn cancel_does_not_clobber_a_delivered_schedule() {
        let store = InMemoryScheduleStore::default();
        let schedule_id = insert_delay(&store, base(), 5).await;
        let claimed = store.claim_due(base(), 10, LEASE).await.unwrap();
        store
            .mark_delivered(schedule_id, claimed[0].claim_token())
            .await
            .unwrap();

        store.cancel(schedule_id).await.unwrap();

        let snapshot = store.inspect(schedule_id).await.unwrap().unwrap();
        assert_eq!(
            snapshot.status,
            ScheduleStatus::Delivered,
            "cancel must not overwrite a terminal Delivered status"
        );
    }

    #[tokio::test]
    async fn cancel_does_not_clobber_a_dead_lettered_schedule() {
        let store = InMemoryScheduleStore::default();
        let schedule_id = insert_delay(&store, base(), 5).await;
        let claimed = store.claim_due(base(), 10, LEASE).await.unwrap();
        store
            .mark_dead_lettered(schedule_id, "boom", claimed[0].claim_token())
            .await
            .unwrap();

        store.cancel(schedule_id).await.unwrap();

        let snapshot = store.inspect(schedule_id).await.unwrap().unwrap();
        assert_eq!(
            snapshot.status,
            ScheduleStatus::DeadLettered,
            "cancel must not overwrite a terminal DeadLettered status"
        );
    }

    #[tokio::test]
    async fn cancel_is_idempotent_on_an_already_cancelled_schedule() {
        let store = InMemoryScheduleStore::default();
        let schedule_id = insert_delay(&store, base(), 5).await;
        store.cancel(schedule_id).await.unwrap();

        store.cancel(schedule_id).await.unwrap();

        let snapshot = store.inspect(schedule_id).await.unwrap().unwrap();
        assert_eq!(snapshot.status, ScheduleStatus::Cancelled);
    }

    #[tokio::test]
    async fn cancel_still_cancels_a_pending_schedule() {
        let store = InMemoryScheduleStore::default();
        let schedule_id = insert_delay(&store, base(), 5).await;

        store.cancel(schedule_id).await.unwrap();

        let snapshot = store.inspect(schedule_id).await.unwrap().unwrap();
        assert_eq!(snapshot.status, ScheduleStatus::Cancelled);
    }

    #[tokio::test]
    async fn cancel_still_cancels_a_paused_schedule() {
        let store = InMemoryScheduleStore::default();
        let schedule_id = insert_delay(&store, base(), 5).await;
        store.set_paused(schedule_id, true).await.unwrap();

        store.cancel(schedule_id).await.unwrap();

        let snapshot = store.inspect(schedule_id).await.unwrap().unwrap();
        assert_eq!(snapshot.status, ScheduleStatus::Cancelled);
    }

    #[tokio::test]
    async fn set_paused_unknown_schedule_errors() {
        let store = InMemoryScheduleStore::default();
        let error = store
            .set_paused(Uuid::from_u128(123), true)
            .await
            .unwrap_err();
        assert!(matches!(error, SchedulerError::ScheduleNotFound { .. }));
    }

    #[tokio::test]
    async fn resume_makes_a_schedule_claimable_again() {
        let store = InMemoryScheduleStore::default();
        let schedule_id = insert_delay(&store, base(), 5).await;
        store.set_paused(schedule_id, true).await.unwrap();
        assert!(store.claim_due(base(), 10, LEASE).await.unwrap().is_empty());
        store.set_paused(schedule_id, false).await.unwrap();
        let claimed = store.claim_due(base(), 10, LEASE).await.unwrap();
        assert_eq!(claimed.len(), 1);
    }

    #[tokio::test]
    async fn resume_with_next_realigns_occurrence_and_resets_attempts() {
        let store = InMemoryScheduleStore::default();
        let schedule_id = insert_delay(&store, base(), 5).await;
        // Consume one attempt and record an error so we can verify they are reset.
        let claimed = store.claim_due(base(), 10, LEASE).await.unwrap();
        store
            .mark_failed(
                schedule_id,
                Duration::from_secs(60),
                "previous failure",
                claimed[0].claim_token(),
            )
            .await
            .unwrap();
        store.set_paused(schedule_id, true).await.unwrap();

        let next = base() + Duration::from_secs(3_600);
        store.resume(schedule_id, Some(next)).await.unwrap();

        let snapshot = store.inspect(schedule_id).await.unwrap().unwrap();
        assert_eq!(snapshot.status, ScheduleStatus::Pending);
        assert_eq!(snapshot.scheduled_for, next);
        assert_eq!(snapshot.attempts, 0);
        assert!(snapshot.last_error.is_none());
    }

    #[tokio::test]
    async fn resume_with_none_unpauses_without_touching_occurrence() {
        let store = InMemoryScheduleStore::default();
        let schedule_id = insert_delay(&store, base(), 5).await;
        store.set_paused(schedule_id, true).await.unwrap();

        store.resume(schedule_id, None).await.unwrap();

        let snapshot = store.inspect(schedule_id).await.unwrap().unwrap();
        assert_eq!(snapshot.status, ScheduleStatus::Pending);
        assert_eq!(
            snapshot.scheduled_for,
            base(),
            "scheduled_for must be unchanged"
        );
    }

    #[tokio::test]
    async fn resume_of_non_paused_is_a_no_op() {
        let store = InMemoryScheduleStore::default();
        let schedule_id = insert_delay(&store, base(), 5).await;
        // Status is Pending, not Paused: resume must be a no-op.
        store.resume(schedule_id, None).await.unwrap();
        let snapshot = store.inspect(schedule_id).await.unwrap().unwrap();
        assert_eq!(
            snapshot.status,
            ScheduleStatus::Pending,
            "status must remain Pending"
        );
    }

    #[tokio::test]
    async fn resume_of_unknown_schedule_errors() {
        let store = InMemoryScheduleStore::default();
        let error = store.resume(Uuid::from_u128(999), None).await.unwrap_err();
        assert!(matches!(error, SchedulerError::ScheduleNotFound { .. }));
    }

    #[tokio::test]
    async fn inspect_unknown_schedule_returns_none() {
        let store = InMemoryScheduleStore::default();
        let snapshot = store.inspect(Uuid::from_u128(123)).await.unwrap();
        assert!(snapshot.is_none());
    }

    #[tokio::test]
    async fn claim_due_excludes_exhausted_schedules() {
        let store = InMemoryScheduleStore::default();
        insert_delay(&store, base(), 1).await;
        let first = store.claim_due(base(), 10, LEASE).await.unwrap();
        assert_eq!(first.len(), 1);
        assert!(first[0].is_exhausted());
        let after_expiry = store
            .claim_due(base() + Duration::from_secs(31), 10, LEASE)
            .await
            .unwrap();
        assert!(after_expiry.is_empty());
    }

    // --- Fencing: a stale lease token must not apply an acknowledgement ---

    #[tokio::test]
    async fn mark_delivered_with_a_stale_lease_is_a_no_op() {
        let store = InMemoryScheduleStore::default();
        let schedule_id = insert_delay(&store, base(), 5).await;
        let claimed = store.claim_due(base(), 10, LEASE).await.unwrap();
        let stale = ClaimToken::new(
            claimed[0].leased_until + Duration::from_secs(1),
            claimed[0].attempts,
        );

        let applied = store.mark_delivered(schedule_id, stale).await.unwrap();

        assert!(!applied, "a stale token must not apply");
        let snapshot = store.inspect(schedule_id).await.unwrap().unwrap();
        assert_eq!(snapshot.status, ScheduleStatus::Pending);
    }

    #[tokio::test]
    async fn reschedule_with_a_stale_lease_is_a_no_op() {
        let store = InMemoryScheduleStore::default();
        let message =
            ScheduledMessage::cron(Target::outbox(), "0 0 * * *", base(), &ReminderDue).unwrap();
        let schedule_id = message.schedule_id;
        store.insert(&message, 5).await.unwrap();
        let claimed = store.claim_due(base(), 10, LEASE).await.unwrap();
        let stale = ClaimToken::new(
            claimed[0].leased_until + Duration::from_secs(1),
            claimed[0].attempts,
        );

        let applied = store
            .reschedule(schedule_id, base() + Duration::from_secs(86_400), stale)
            .await
            .unwrap();

        assert!(!applied, "a stale token must not apply");
        let snapshot = store.inspect(schedule_id).await.unwrap().unwrap();
        assert_eq!(
            snapshot.scheduled_for,
            base(),
            "the occurrence must be untouched by a stale reschedule"
        );
    }

    #[tokio::test]
    async fn mark_failed_with_a_stale_lease_is_a_no_op() {
        let store = InMemoryScheduleStore::default();
        let schedule_id = insert_delay(&store, base(), 5).await;
        let claimed = store.claim_due(base(), 10, LEASE).await.unwrap();
        let stale = ClaimToken::new(
            claimed[0].leased_until + Duration::from_secs(1),
            claimed[0].attempts,
        );

        let applied = store
            .mark_failed(schedule_id, Duration::from_secs(60), "stale", stale)
            .await
            .unwrap();

        assert!(!applied, "a stale token must not apply");
        let snapshot = store.inspect(schedule_id).await.unwrap().unwrap();
        assert!(snapshot.last_error.is_none());
    }

    #[tokio::test]
    async fn mark_dead_lettered_with_a_stale_lease_is_a_no_op() {
        let store = InMemoryScheduleStore::default();
        let schedule_id = insert_delay(&store, base(), 5).await;
        let claimed = store.claim_due(base(), 10, LEASE).await.unwrap();
        let stale = ClaimToken::new(
            claimed[0].leased_until + Duration::from_secs(1),
            claimed[0].attempts,
        );

        let applied = store
            .mark_dead_lettered(schedule_id, "stale", stale)
            .await
            .unwrap();

        assert!(!applied, "a stale token must not apply");
        let snapshot = store.inspect(schedule_id).await.unwrap().unwrap();
        assert_eq!(snapshot.status, ScheduleStatus::Pending);
    }

    /// #698: two claims can carry the same deadline, here with an empty lease.
    /// The attempt number still tells them apart.
    #[tokio::test]
    async fn a_claim_sharing_the_deadline_of_the_current_one_is_a_no_op() {
        let store = InMemoryScheduleStore::default();
        let schedule_id = insert_delay(&store, base(), 5).await;
        let stale = store.claim_due(base(), 10, Duration::ZERO).await.unwrap();
        let current = store.claim_due(base(), 10, Duration::ZERO).await.unwrap();
        assert_eq!(stale[0].leased_until, current[0].leased_until);

        let stale_applied = store
            .mark_delivered(schedule_id, stale[0].claim_token())
            .await
            .unwrap();
        assert!(!stale_applied, "a superseded claim must not apply");
        let current_applied = store
            .mark_delivered(schedule_id, current[0].claim_token())
            .await
            .unwrap();
        assert!(current_applied, "the current claim must apply");
    }

    /// Zombie scenario: worker A claims with a short lease and stalls past
    /// its expiry; worker B reclaims the same occurrence and delivers
    /// successfully (a cron schedule advances to T+1). A's late
    /// acknowledgements, carrying its now-stale token, must not touch the row
    /// B already settled: T+1 stays intact and the schedule never reaches the
    /// dead-letter state through A's mistake.
    #[tokio::test]
    async fn a_stale_lease_cannot_corrupt_state_written_by_the_worker_that_reclaimed_it() {
        let store = InMemoryScheduleStore::default();
        let message =
            ScheduledMessage::cron(Target::outbox(), "0 0 * * *", base(), &ReminderDue).unwrap();
        let schedule_id = message.schedule_id;
        store.insert(&message, 5).await.unwrap();

        let short_lease = Duration::from_secs(1);
        let claimed_by_a = store.claim_due(base(), 10, short_lease).await.unwrap();
        assert_eq!(claimed_by_a.len(), 1);
        let a_token = claimed_by_a[0].claim_token();

        // A's lease has since expired; B reclaims the same occurrence with a
        // fresh token.
        let reclaim_at = base() + Duration::from_secs(2);
        let claimed_by_b = store.claim_due(reclaim_at, 10, LEASE).await.unwrap();
        assert_eq!(claimed_by_b.len(), 1);
        let b_token = claimed_by_b[0].claim_token();
        assert_ne!(a_token, b_token, "B must hold a token distinct from A's");

        // B delivers successfully: the cron schedule advances to T+1.
        let next = reclaim_at + Duration::from_secs(86_400);
        let b_applied = store.reschedule(schedule_id, next, b_token).await.unwrap();
        assert!(b_applied, "B's fresh token must apply");

        // A, unaware it was reclaimed, now tries to settle with its stale token.
        let a_marked_failed = store
            .mark_failed(
                schedule_id,
                Duration::from_secs(60),
                "A's late failure",
                a_token,
            )
            .await
            .unwrap();
        assert!(!a_marked_failed, "A's stale token must not apply");
        let a_marked_dead = store
            .mark_dead_lettered(schedule_id, "A's late crash", a_token)
            .await
            .unwrap();
        assert!(
            !a_marked_dead,
            "A's stale token must not dead-letter B's occurrence"
        );

        let snapshot = store.inspect(schedule_id).await.unwrap().unwrap();
        assert_eq!(
            snapshot.status,
            ScheduleStatus::Pending,
            "B's successful reschedule must stand"
        );
        assert_eq!(
            snapshot.scheduled_for, next,
            "T+1 must be intact, untouched by A's stale acknowledgements"
        );
        assert!(
            snapshot.last_error.is_none(),
            "A's late failure must not be recorded"
        );
    }

    // --- dead_letter_exhausted: the crash-recovery sweeper ---

    #[tokio::test]
    async fn dead_letter_exhausted_sweeps_only_pending_exhausted_rows_with_an_expired_lease() {
        let store = InMemoryScheduleStore::default();
        let due = SystemTime::now() - Duration::from_secs(60);

        // Exhausted, lease expired (simulating a crashed worker): must be swept.
        let exhausted_id = insert_delay(&store, due, 1).await;
        store
            .claim_due(SystemTime::now(), 10, Duration::from_millis(10))
            .await
            .unwrap();

        // Exhausted, but still actively leased: must NOT be swept.
        let still_leased_id = insert_delay(&store, due, 1).await;
        store
            .claim_due(SystemTime::now(), 10, Duration::from_secs(3_600))
            .await
            .unwrap();

        // Within its attempt budget: must NOT be swept.
        let not_exhausted_id = insert_delay(&store, due, 5).await;
        store
            .claim_due(SystemTime::now(), 10, Duration::from_millis(10))
            .await
            .unwrap();

        // Exhausted and lease-expired, but paused: must NOT be swept.
        let paused_id = insert_delay(&store, due, 1).await;
        store
            .claim_due(SystemTime::now(), 10, Duration::from_millis(10))
            .await
            .unwrap();
        store.set_paused(paused_id, true).await.unwrap();

        // Let the short leases above actually expire against the real clock.
        tokio::time::sleep(Duration::from_millis(100)).await;

        let swept = store.dead_letter_exhausted().await.unwrap();
        assert_eq!(
            swept, 1,
            "only the exhausted, unleased, non-paused row is swept"
        );

        let exhausted_snapshot = store.inspect(exhausted_id).await.unwrap().unwrap();
        assert_eq!(exhausted_snapshot.status, ScheduleStatus::DeadLettered);
        assert_eq!(
            exhausted_snapshot.last_error.as_deref(),
            Some(crate::store::DEAD_LETTER_EXHAUSTED_MESSAGE)
        );

        assert_eq!(
            store
                .inspect(still_leased_id)
                .await
                .unwrap()
                .unwrap()
                .status,
            ScheduleStatus::Pending,
            "a still-leased exhausted row must not be swept"
        );
        assert_eq!(
            store
                .inspect(not_exhausted_id)
                .await
                .unwrap()
                .unwrap()
                .status,
            ScheduleStatus::Pending,
            "a row within its attempt budget must not be swept"
        );
        assert_eq!(
            store.inspect(paused_id).await.unwrap().unwrap().status,
            ScheduleStatus::Paused,
            "a paused row must not be swept even if exhausted"
        );

        let swept_again = store.dead_letter_exhausted().await.unwrap();
        assert_eq!(swept_again, 0, "sweeping must be idempotent");
    }
}
