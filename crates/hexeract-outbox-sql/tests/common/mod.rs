//! Backend-agnostic scenarios exercised by every dialect integration test.
//!
//! Each scenario drives a freshly set up outbox through the [`hexeract_outbox`]
//! contracts only, so the same behaviour is asserted identically against
//! Postgres, MySQL and SQLite. A dialect test file owns its container or file
//! setup, implements [`Backend`], and instantiates these functions.
//!
//! Scenarios never sleep for a fixed duration. They wait for the worker to
//! report progress, either through [`Recorder`] or by probing the database,
//! and fail with a named timeout when that progress never comes. A scenario
//! that asserts an absence publishes a witness event and waits for it, which
//! proves the worker completed a full poll cycle rather than assuming a delay
//! was long enough.

#![allow(dead_code)]

use std::collections::HashMap;
use std::future::Future;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use hexeract_core::HandlerContext;
use hexeract_outbox::ErasedHandler;
use hexeract_outbox::Event;
use hexeract_outbox::Handler;
use hexeract_outbox::IdempotentOutboxEnqueue;
use hexeract_outbox::OutboxEnvelope;
use hexeract_outbox::OutboxError;
use hexeract_outbox::OutboxPublisher;
use hexeract_outbox::OutboxStore;
use hexeract_outbox::OutboxWorker;
use hexeract_outbox::OutboxWorkerConfig;
use hexeract_outbox::TypedHandler;
use serde::Deserialize;
use serde::Serialize;
use tokio::sync::Notify;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

/// Outbox table every dialect test file creates.
pub(crate) const TABLE: &str = "audit_outbox";

/// Upper bound on any wait for the worker to make progress. Generous enough
/// for a loaded continuous integration runner, since a healthy run never
/// spends it: the wait ends as soon as the expected progress is observed.
const PROGRESS_TIMEOUT: Duration = Duration::from_secs(10);

/// Delay between two probes of the database while waiting for a condition.
const PROBE_INTERVAL: Duration = Duration::from_millis(20);

/// Sample event persisted by the scenarios.
#[derive(Debug, Serialize, Deserialize, PartialEq)]
pub(crate) struct UserRegistered {
    pub(crate) user_id: Uuid,
    pub(crate) email: String,
}

impl Event for UserRegistered {
    const EVENT_TYPE: &'static str = "users.registered";
}

/// What a dialect test file provides so the shared scenarios can run against
/// it. Everything dialect specific lives behind this trait: the pool type,
/// transaction handling, and the verification queries.
pub(crate) trait Backend
where
    for<'tx> <Self::Store as OutboxStore>::Tx<'tx>: Send,
{
    /// Store under test, already bound to [`TABLE`].
    type Store: OutboxStore + Clone;

    /// Publisher under test, already bound to [`TABLE`].
    type Publisher: OutboxPublisher + IdempotentOutboxEnqueue;

    /// A store over the same database as every other handle this backend hands
    /// out. Called more than once by scenarios that run competing workers.
    fn store(&self) -> Self::Store;

    /// A publisher over the same database as [`Backend::store`].
    fn publisher(&self) -> Self::Publisher;

    /// Publish `event` inside a transaction, roll that transaction back, and
    /// return the identifier the publisher assigned.
    async fn publish_then_rollback(&self, event: &UserRegistered) -> Uuid;

    /// Rows carrying `event_id`, delivered or not.
    async fn row_count(&self, event_id: Uuid) -> i64;

    /// Rows carrying `event_id` whose `delivered_at` is set.
    async fn delivered_count(&self, event_id: Uuid) -> i64;

    /// Every delivered row in the table, whatever its identifier.
    async fn total_delivered(&self) -> i64;

    /// Current `attempts` for `event_id`.
    async fn attempts(&self, event_id: Uuid) -> i64;

    /// Whether `next_retry_at` is set for `event_id`.
    async fn has_next_retry_at(&self, event_id: Uuid) -> bool;

    /// Push `next_retry_at` for `event_id` one day into the future, using the
    /// clock of the database itself rather than the clock of the test process.
    async fn defer_next_retry_by_one_day(&self, event_id: Uuid);

    /// A store over the same database as [`Backend::store`], with the
    /// dead-letter table configured.
    fn store_with_dead_letter(&self) -> Self::Store;

    /// Rows in the dead-letter table carrying `event_id`.
    async fn dead_letter_count(&self, event_id: Uuid) -> i64;

    /// The `last_error` recorded for `event_id`, if any.
    async fn last_error(&self, event_id: Uuid) -> Option<String>;

    /// Whether `next_retry_at` for `event_id` lies in the future, measured on
    /// the clock of the database itself.
    async fn is_retry_deferred(&self, event_id: Uuid) -> bool;

    /// Move `next_retry_at` for `event_id` one hour into the past, measured on
    /// the clock of the database itself, so the lease it carries has expired.
    async fn expire_lease(&self, event_id: Uuid);

    /// Corrupt the stored row for `event_id` so that the store can no longer
    /// decode it into an envelope, while the dead-letter table still accepts a
    /// copy of it.
    async fn make_undecodable(&self, event_id: Uuid);

    /// Occupy `event_id` in the dead-letter table, so that copying the outbox
    /// row there violates its unique constraint.
    async fn occupy_dead_letter(&self, event_id: Uuid);
}

/// Handler that records the events it saw and lets a scenario await progress
/// instead of sleeping for a fixed duration.
#[derive(Clone, Default)]
pub(crate) struct Recorder {
    seen: Arc<Mutex<Vec<UserRegistered>>>,
    progress: Arc<Notify>,
}

impl Recorder {
    /// A recorder that has seen nothing yet.
    fn new() -> Self {
        Self::default()
    }

    /// Events handled so far.
    fn count(&self) -> usize {
        self.seen.lock().expect("recorder mutex").len()
    }

    /// Events handled so far whose address is `email`.
    fn count_for(&self, email: &str) -> usize {
        self.seen
            .lock()
            .expect("recorder mutex")
            .iter()
            .filter(|event| event.email == email)
            .count()
    }

    /// Wait until at least `expected` events have been handled.
    ///
    /// # Panics
    ///
    /// Panics when the worker fails to reach `expected` within
    /// [`PROGRESS_TIMEOUT`].
    async fn await_count(&self, expected: usize) {
        let wait = async {
            loop {
                // Register the waiter before reading the count, so a
                // notification fired between the two is not lost. `notified()`
                // alone only builds the future: it does not enqueue the waiter
                // until first polled, so `enable()` is what closes the window.
                let notified = self.progress.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                if self.count() >= expected {
                    return;
                }
                notified.await;
            }
        };
        let outcome = tokio::time::timeout(PROGRESS_TIMEOUT, wait).await;
        assert!(
            outcome.is_ok(),
            "timed out waiting for {expected} handled event(s), saw {}",
            self.count()
        );
    }
}

impl Handler<UserRegistered> for Recorder {
    type Error = OutboxError;

    async fn handle(
        &self,
        event: UserRegistered,
        _ctx: &HandlerContext,
    ) -> Result<(), Self::Error> {
        self.seen.lock().expect("recorder mutex").push(event);
        self.progress.notify_waiters();
        Ok(())
    }
}

/// Handler that always fails, so a scenario can observe the failure path.
///
/// It carries no counter of its own: the scenarios assert against the row the
/// worker writes (`attempts`, `next_retry_at`), which is the behaviour under
/// test. A second, in-memory counter would only restate what the handler was
/// told to do.
#[derive(Clone, Copy)]
struct FailingHandler;

impl Handler<UserRegistered> for FailingHandler {
    type Error = OutboxError;

    async fn handle(
        &self,
        _event: UserRegistered,
        _ctx: &HandlerContext,
    ) -> Result<(), Self::Error> {
        Err(OutboxError::Internal("forced failure".to_owned()))
    }
}

/// A worker running in the background for the duration of a scenario.
struct RunningWorker {
    cancel: CancellationToken,
    join: JoinHandle<Result<(), OutboxError>>,
}

impl RunningWorker {
    /// Spawn a worker dispatching [`UserRegistered`] to `handler`.
    fn spawn<S, H>(store: S, handler: H, config: OutboxWorkerConfig) -> Self
    where
        S: OutboxStore,
        for<'tx> S::Tx<'tx>: Send,
        H: Handler<UserRegistered>,
    {
        let cancel = CancellationToken::new();
        let worker = OutboxWorker::new(store, registry_with(handler), config);
        let join = tokio::spawn(worker.run(cancel.clone()));
        Self { cancel, join }
    }

    /// Stop the worker and propagate whatever it returned.
    ///
    /// # Panics
    ///
    /// Panics when the worker task died or its run returned an error.
    async fn shutdown(self) {
        self.cancel.cancel();
        self.join
            .await
            .expect("worker task must not panic")
            .expect("worker run must succeed");
    }
}

/// A worker configuration that polls often enough for a scenario to observe
/// progress promptly, and never retries within the life of that scenario.
fn eager_polling() -> OutboxWorkerConfig {
    OutboxWorkerConfig {
        poll_interval: Duration::from_millis(20),
        ..OutboxWorkerConfig::default()
    }
}

/// Wait until `probe` reports true.
///
/// # Panics
///
/// Panics when `probe` never reports true within [`PROGRESS_TIMEOUT`], naming
/// `expectation` so the failure reads as a missing behaviour rather than as a
/// bare timeout.
async fn await_condition<P, F>(expectation: &str, mut probe: P)
where
    P: FnMut() -> F,
    F: Future<Output = bool>,
{
    let wait = async {
        loop {
            if probe().await {
                return;
            }
            tokio::time::sleep(PROBE_INTERVAL).await;
        }
    };
    let outcome = tokio::time::timeout(PROGRESS_TIMEOUT, wait).await;
    assert!(
        outcome.is_ok(),
        "timed out after {PROGRESS_TIMEOUT:?} waiting for {expectation}"
    );
}

/// A registry routing [`UserRegistered`] to `handler`.
fn registry_with<H>(handler: H) -> HashMap<&'static str, Arc<dyn ErasedHandler>>
where
    H: Handler<UserRegistered>,
{
    let mut map = HashMap::new();
    let erased: Arc<dyn ErasedHandler> = Arc::new(TypedHandler::new(handler));
    map.insert(erased.event_type(), erased);
    map
}

/// An event addressed to `email`.
pub(crate) fn sample(email: &str) -> UserRegistered {
    UserRegistered {
        user_id: Uuid::now_v7(),
        email: email.to_owned(),
    }
}

/// Publish a witness event and wait for it to be handled.
///
/// A scenario asserting that some event is *not* dispatched cannot wait for
/// something that must never happen. It publishes a witness instead: once the
/// witness has been handled, the worker has completed a full poll cycle, so an
/// unwanted dispatch would already have been recorded.
async fn drive_one_full_cycle<B: Backend>(backend: &B, recorder: &Recorder)
where
    for<'tx> <B::Store as OutboxStore>::Tx<'tx>: Send,
{
    const WITNESS: &str = "witness@example.com";

    let before = recorder.count();
    backend
        .publisher()
        .publish(&sample(WITNESS))
        .await
        .expect("witness must publish");
    recorder.await_count(before + 1).await;
    assert_eq!(
        recorder.count_for(WITNESS),
        1,
        "the witness event must be the one that completed the cycle"
    );
}

/// A transaction rolled back after a publish leaves no row behind.
pub(crate) async fn publish_in_tx_rollback_discards_the_insert<B: Backend>(backend: &B)
where
    for<'tx> <B::Store as OutboxStore>::Tx<'tx>: Send,
{
    let event_id = backend
        .publish_then_rollback(&sample("rollback@example.com"))
        .await;

    assert_eq!(
        backend.row_count(event_id).await,
        0,
        "a rolled back transaction must leave no outbox row"
    );
}

/// A published event reaches its handler and its row is marked delivered.
pub(crate) async fn worker_dispatches_published_event_and_marks_delivered<B: Backend>(backend: &B)
where
    for<'tx> <B::Store as OutboxStore>::Tx<'tx>: Send,
{
    let event_id = backend
        .publisher()
        .publish(&sample("alice@example.com"))
        .await
        .expect("publish must succeed");

    let recorder = Recorder::new();
    let worker = RunningWorker::spawn(backend.store(), recorder.clone(), eager_polling());

    recorder.await_count(1).await;
    await_condition("the delivered row to be marked", || async {
        backend.delivered_count(event_id).await == 1
    })
    .await;

    worker.shutdown().await;
    assert_eq!(
        recorder.count(),
        1,
        "the event must be handled exactly once"
    );
}

/// A failing handler leaves the row undelivered, consumes an attempt, and
/// schedules a retry.
pub(crate) async fn worker_marks_failed_and_increments_attempts_on_handler_error<B: Backend>(
    backend: &B,
) where
    for<'tx> <B::Store as OutboxStore>::Tx<'tx>: Send,
{
    let event_id = backend
        .publisher()
        .publish(&sample("bob@example.com"))
        .await
        .expect("publish must succeed");

    // A retry delay longer than the scenario keeps the failure to a single
    // attempt, so the assertions below observe a settled state.
    let config = OutboxWorkerConfig {
        poll_interval: Duration::from_millis(20),
        retry_base_delay: Duration::from_secs(60),
        retry_max_delay: Duration::from_secs(60),
        jitter: false,
        ..OutboxWorkerConfig::default()
    };
    let worker = RunningWorker::spawn(backend.store(), FailingHandler, config);

    await_condition("the failed attempt to be recorded", || async {
        backend.attempts(event_id).await >= 1
    })
    .await;
    await_condition("the retry to be scheduled", || async {
        backend.has_next_retry_at(event_id).await
    })
    .await;

    worker.shutdown().await;
    assert_eq!(
        backend.delivered_count(event_id).await,
        0,
        "a failed event must not be marked delivered"
    );
}

/// An event whose retry is scheduled in the future stays out of the poll.
pub(crate) async fn future_next_retry_at_excludes_event_from_poll<B: Backend>(backend: &B)
where
    for<'tx> <B::Store as OutboxStore>::Tx<'tx>: Send,
{
    const DEFERRED: &str = "carol@example.com";

    let event_id = backend
        .publisher()
        .publish(&sample(DEFERRED))
        .await
        .expect("publish must succeed");
    backend.defer_next_retry_by_one_day(event_id).await;

    let recorder = Recorder::new();
    let worker = RunningWorker::spawn(backend.store(), recorder.clone(), eager_polling());

    drive_one_full_cycle(backend, &recorder).await;

    worker.shutdown().await;
    assert_eq!(
        recorder.count_for(DEFERRED),
        0,
        "an event scheduled in the future must not be dispatched"
    );
    assert_eq!(
        backend.delivered_count(event_id).await,
        0,
        "an event scheduled in the future must not be marked delivered"
    );
}

/// Enqueuing the same identifier twice inserts a single row.
pub(crate) async fn enqueue_idempotent_twice_inserts_one_row<B: Backend>(backend: &B)
where
    for<'tx> <B::Store as OutboxStore>::Tx<'tx>: Send,
{
    let publisher = backend.publisher();
    let event_id = Uuid::now_v7();

    let inserted = publisher
        .enqueue_idempotent(event_id, "x.due", b"{\"k\":1}")
        .await
        .expect("first enqueue must succeed");
    assert!(inserted, "first enqueue must insert a new row");

    let duplicate = publisher
        .enqueue_idempotent(event_id, "x.due", b"{\"k\":1}")
        .await
        .expect("second enqueue must succeed");
    assert!(
        !duplicate,
        "second enqueue with the same event_id must be a no-op"
    );

    assert_eq!(
        backend.row_count(event_id).await,
        1,
        "exactly one row must exist after two enqueues"
    );
}

/// An event enqueued twice under one identifier is dispatched once.
pub(crate) async fn idempotent_enqueue_delivered_once_by_worker<B: Backend>(backend: &B)
where
    for<'tx> <B::Store as OutboxStore>::Tx<'tx>: Send,
{
    const IDEMPOTENT: &str = "idem@example.com";

    let publisher = backend.publisher();
    let event_id = Uuid::now_v7();
    let payload = format!(
        "{{\"user_id\":\"00000000-0000-0000-0000-000000000001\",\"email\":\"{IDEMPOTENT}\"}}"
    );
    for _ in 0..2 {
        publisher
            .enqueue_idempotent(event_id, UserRegistered::EVENT_TYPE, payload.as_bytes())
            .await
            .expect("enqueue must succeed");
    }

    let recorder = Recorder::new();
    let worker = RunningWorker::spawn(backend.store(), recorder.clone(), eager_polling());

    recorder.await_count(1).await;
    await_condition("the delivered row to be marked", || async {
        backend.delivered_count(event_id).await == 1
    })
    .await;
    // A second dispatch would happen on a later cycle, so let one elapse
    // before concluding that it never comes.
    drive_one_full_cycle(backend, &recorder).await;

    worker.shutdown().await;
    assert_eq!(
        recorder.count_for(IDEMPOTENT),
        1,
        "the event must be dispatched exactly once despite two enqueues"
    );
    assert_eq!(
        backend.row_count(event_id).await,
        1,
        "two enqueues must leave a single row"
    );
}

/// Smoke test: two real workers draining one table dispatch each event once.
///
/// Not a safety proof: it observes whatever interleaving the scheduler
/// produced, and stayed green against a claim without its `attempts` guard
/// (#611). The guard is proven by
/// [`claim_serves_only_one_of_two_claimants_that_read_the_same_attempts`].
pub(crate) async fn competing_workers_smoke_dispatch_each_event_once<B: Backend>(backend: &B)
where
    for<'tx> <B::Store as OutboxStore>::Tx<'tx>: Send,
{
    const EVENT_COUNT: usize = 20;

    let publisher = backend.publisher();
    for index in 0..EVENT_COUNT {
        publisher
            .publish(&sample(&format!("user{index}@example.com")))
            .await
            .expect("publish must succeed");
    }

    let competing = || OutboxWorkerConfig {
        poll_interval: Duration::from_millis(20),
        batch_size: 5,
        ..OutboxWorkerConfig::default()
    };
    let recorder_a = Recorder::new();
    let recorder_b = Recorder::new();
    let worker_a = RunningWorker::spawn(backend.store(), recorder_a.clone(), competing());
    let worker_b = RunningWorker::spawn(backend.store(), recorder_b.clone(), competing());

    let expected = i64::try_from(EVENT_COUNT).expect("event count fits in i64");
    await_condition("every event to be delivered", || async {
        backend.total_delivered().await == expected
    })
    .await;

    worker_a.shutdown().await;
    worker_b.shutdown().await;

    assert_eq!(
        recorder_a.count() + recorder_b.count(),
        EVENT_COUNT,
        "each event must be dispatched exactly once across competing workers"
    );
}

/// Claiming a batch consumes a retry slot on its own.
///
/// #213: `attempts` is incremented at claim time rather than only on failure,
/// so a worker that dies between the claim and the acknowledgement has already
/// burnt an attempt. Without it, a poison row would be redelivered forever
/// instead of reaching the dead-letter threshold. [`OutboxStore::claim`] has a
/// no-op default implementation, so a backend that forgets to override it
/// compiles and silently loses this protection.
pub(crate) async fn claim_consumes_a_retry_slot_even_without_a_clean_failure<B: Backend>(
    backend: &B,
) where
    for<'tx> <B::Store as OutboxStore>::Tx<'tx>: Send,
{
    let event_id = backend
        .publisher()
        .publish(&sample("erin@example.com"))
        .await
        .expect("publish must succeed");

    // Claim directly, with no dispatch, to simulate a worker that dies between
    // the claim and the acknowledgement.
    let store = backend.store();
    let mut client = store.acquire().await.expect("acquire must succeed");
    let mut tx = store.begin(&mut client).await.expect("begin must succeed");
    store
        .claim(&mut tx, &[(event_id, 0)], Duration::from_secs(30))
        .await
        .expect("claim must succeed");
    store.commit(tx).await.expect("commit must succeed");

    assert_eq!(
        backend.attempts(event_id).await,
        1,
        "claiming alone must consume one retry slot (crash safety, #213)"
    );
}

/// Claim `claims` in a transaction of their own and return what was obtained.
async fn claim_once<S>(store: &S, claims: &[(Uuid, u32)]) -> Result<Vec<Uuid>, OutboxError>
where
    S: OutboxStore,
    for<'tx> S::Tx<'tx>: Send,
{
    let mut client = store.acquire().await?;
    let mut tx = store.begin(&mut client).await?;
    let claimed = store
        .claim(&mut tx, claims, Duration::from_secs(30))
        .await?;
    store.commit(tx).await?;
    Ok(claimed)
}

/// Settle a delivery in a transaction of its own.
async fn deliver_once<S>(
    store: &S,
    event_id: Uuid,
    claimed_attempt: u32,
) -> Result<bool, OutboxError>
where
    S: OutboxStore,
    for<'tx> S::Tx<'tx>: Send,
{
    let mut client = store.acquire().await?;
    let mut tx = store.begin(&mut client).await?;
    let applied = store
        .mark_delivered(&mut tx, event_id, claimed_attempt)
        .await?;
    store.commit(tx).await?;
    Ok(applied)
}

/// Settle a failure in a transaction of its own.
async fn fail_once<S>(
    store: &S,
    event_id: Uuid,
    error: &str,
    retry_in: Duration,
    claimed_attempt: u32,
) -> Result<bool, OutboxError>
where
    S: OutboxStore,
    for<'tx> S::Tx<'tx>: Send,
{
    let mut client = store.acquire().await?;
    let mut tx = store.begin(&mut client).await?;
    let applied = store
        .mark_failed(&mut tx, event_id, error, retry_in, claimed_attempt)
        .await?;
    store.commit(tx).await?;
    Ok(applied)
}

/// Move an envelope to the dead-letter store in a transaction of its own.
async fn dead_letter_once<S>(
    store: &S,
    event_id: Uuid,
    error: &str,
    claimed_attempt: u32,
) -> Result<bool, OutboxError>
where
    S: OutboxStore,
    for<'tx> S::Tx<'tx>: Send,
{
    let mut client = store.acquire().await?;
    let mut tx = store.begin(&mut client).await?;
    let applied = store
        .mark_dead_lettered(&mut tx, event_id, error, claimed_attempt)
        .await?;
    store.commit(tx).await?;
    Ok(applied)
}

/// One hour, long enough that a deferred retry stays deferred for the whole
/// life of a scenario.
const LONG_RETRY: Duration = Duration::from_secs(3600);

/// Publish an event, let worker A claim it, let it stall past its lease, and
/// let worker B claim it again. Returns the identifier; A holds attempt 1 and
/// B holds attempt 2, the value now stored.
async fn event_taken_over_by_a_second_claimant<S>(
    store: &S,
    publisher: &impl OutboxPublisher,
    email: &str,
) -> Uuid
where
    S: OutboxStore,
    for<'tx> S::Tx<'tx>: Send,
{
    let event_id = publisher
        .publish(&sample(email))
        .await
        .expect("publish must succeed");
    let first = claim_once(store, &[(event_id, 0)])
        .await
        .expect("first claim must succeed");
    assert_eq!(first, vec![event_id], "the first claimant must be served");
    let second = claim_once(store, &[(event_id, 1)])
        .await
        .expect("second claim must succeed");
    assert_eq!(
        second,
        vec![event_id],
        "the second claimant read the bumped attempts and must be served"
    );
    event_id
}

/// Criterion 1. A delivery carrying a stale `claimed_attempt` is refused and
/// changes nothing: the failure the current owner recorded survives.
///
/// This is the real defect: a worker suspended past its lease wakes up and
/// overwrites a newer failure with a late delivery, so the retry is dropped
/// and the event is never sent again.
pub(crate) async fn stale_delivery_is_refused_and_leaves_the_current_owner_outcome_intact<
    B: Backend,
>(
    backend: &B,
) where
    for<'tx> <B::Store as OutboxStore>::Tx<'tx>: Send,
{
    let store = backend.store();
    let event_id = event_taken_over_by_a_second_claimant(
        &store,
        &backend.publisher(),
        "stale-delivery@example.com",
    )
    .await;
    let recorded = fail_once(&store, event_id, "owner failure", LONG_RETRY, 2)
        .await
        .expect("the current owner must be able to record its failure");
    assert!(recorded, "the current owner's failure must apply");

    let applied = deliver_once(&store, event_id, 1)
        .await
        .expect("a lost lease is not an error");

    assert!(
        !applied,
        "a stale delivery must report that it did not apply"
    );
    assert_eq!(backend.delivered_count(event_id).await, 0);
    assert_eq!(backend.attempts(event_id).await, 2);
    assert_eq!(
        backend.last_error(event_id).await.as_deref(),
        Some("owner failure"),
        "the owner's recorded failure must survive a late delivery"
    );
    assert!(
        backend.is_retry_deferred(event_id).await,
        "the owner's retry schedule must survive a late delivery"
    );

    let owner_applied = deliver_once(&store, event_id, 2)
        .await
        .expect("the current owner delivers");
    assert!(
        owner_applied,
        "the current owner must still be able to deliver"
    );
    assert_eq!(backend.delivered_count(event_id).await, 1);
}

/// Criterion 2. A failure carrying a stale `claimed_attempt` is refused:
/// `attempts`, `last_error` and `next_retry_at` are left as they were.
pub(crate) async fn stale_failure_is_refused_and_leaves_the_current_owner_outcome_intact<
    B: Backend,
>(
    backend: &B,
) where
    for<'tx> <B::Store as OutboxStore>::Tx<'tx>: Send,
{
    let store = backend.store();
    let event_id = event_taken_over_by_a_second_claimant(
        &store,
        &backend.publisher(),
        "stale-failure@example.com",
    )
    .await;
    let recorded = fail_once(&store, event_id, "owner failure", LONG_RETRY, 2)
        .await
        .expect("the current owner must be able to record its failure");
    assert!(recorded, "the current owner's failure must apply");

    let applied = fail_once(&store, event_id, "stale failure", Duration::ZERO, 1)
        .await
        .expect("a lost lease is not an error");

    assert!(
        !applied,
        "a stale failure must report that it did not apply"
    );
    assert_eq!(backend.attempts(event_id).await, 2);
    assert_eq!(
        backend.last_error(event_id).await.as_deref(),
        Some("owner failure"),
        "a stale failure must not overwrite the owner's error"
    );
    assert!(
        backend.is_retry_deferred(event_id).await,
        "a stale failure must not pull the owner's retry forward"
    );
    assert_eq!(backend.delivered_count(event_id).await, 0);

    let owner_applied = fail_once(&store, event_id, "owner failure again", LONG_RETRY, 2)
        .await
        .expect("the current owner records again");
    assert!(
        owner_applied,
        "the current owner must still be able to fail"
    );
    assert_eq!(
        backend.last_error(event_id).await.as_deref(),
        Some("owner failure again")
    );
}

/// Criterion 3. A dead-lettering carrying a stale `claimed_attempt` is
/// refused: the row stays in the main table and nothing reaches the
/// dead-letter table.
pub(crate) async fn stale_dead_lettering_is_refused_and_leaves_the_row_in_place<B: Backend>(
    backend: &B,
) where
    for<'tx> <B::Store as OutboxStore>::Tx<'tx>: Send,
{
    let store = backend.store_with_dead_letter();
    let event_id = event_taken_over_by_a_second_claimant(
        &store,
        &backend.publisher(),
        "stale-dead-letter@example.com",
    )
    .await;
    let recorded = fail_once(&store, event_id, "owner failure", LONG_RETRY, 2)
        .await
        .expect("the current owner must be able to record its failure");
    assert!(recorded, "the current owner's failure must apply");

    let applied = dead_letter_once(&store, event_id, "owner failure", 1)
        .await
        .expect("a lost lease is not an error");

    assert!(
        !applied,
        "a stale dead-lettering must report that it did not apply"
    );
    assert_eq!(
        backend.row_count(event_id).await,
        1,
        "the row must stay in the main table"
    );
    assert_eq!(
        backend.dead_letter_count(event_id).await,
        0,
        "nothing may reach the dead-letter table"
    );

    let owner_applied = dead_letter_once(&store, event_id, "owner failure", 2)
        .await
        .expect("the current owner dead-letters");
    assert!(
        owner_applied,
        "the current owner must still be able to dead-letter"
    );
    assert_eq!(backend.row_count(event_id).await, 0);
    assert_eq!(backend.dead_letter_count(event_id).await, 1);
}

/// Criterion 5. Two claimants that read the same row at the same `attempts`
/// are not both served, and the stored counter moves once.
///
/// Without this, two workers on a dialect with no read lock each increment the
/// counter, both believe they hold attempt 1, and the fence rejects both.
pub(crate) async fn claim_serves_only_one_of_two_claimants_that_read_the_same_attempts<B: Backend>(
    backend: &B,
) where
    for<'tx> <B::Store as OutboxStore>::Tx<'tx>: Send,
{
    let publisher = backend.publisher();
    let contested = publisher
        .publish(&sample("contested@example.com"))
        .await
        .expect("publish must succeed");
    let uncontested = publisher
        .publish(&sample("uncontested@example.com"))
        .await
        .expect("publish must succeed");
    let store = backend.store();

    let first = claim_once(&store, &[(contested, 0)])
        .await
        .expect("first claim must succeed");
    let second = claim_once(&store, &[(contested, 0), (uncontested, 0)])
        .await
        .expect("second claim must succeed");

    assert_eq!(first, vec![contested], "the first claimant must be served");
    assert_eq!(
        second,
        vec![uncontested],
        "the second claimant must only get the row nobody else claimed"
    );
    assert_eq!(
        backend.attempts(contested).await,
        1,
        "the contested row's counter must have moved exactly once"
    );
    assert_eq!(backend.attempts(uncontested).await, 1);
}

/// Criterion 12. A `claimed_attempt` the `INTEGER` column cannot hold is an
/// error on every operation that binds it, never a silent saturation that
/// would let the fence match the wrong value.
pub(crate) async fn fence_beyond_the_integer_column_is_an_error_not_a_saturation<B: Backend>(
    backend: &B,
) where
    for<'tx> <B::Store as OutboxStore>::Tx<'tx>: Send,
{
    let store = backend.store_with_dead_letter();
    let event_id = backend
        .publisher()
        .publish(&sample("overflow@example.com"))
        .await
        .expect("publish must succeed");
    let largest_storable = u32::try_from(i32::MAX).expect("i32::MAX fits in u32");

    for value in [largest_storable + 1, u32::MAX] {
        assert!(
            matches!(
                claim_once(&store, &[(event_id, value)]).await,
                Err(OutboxError::Internal(_))
            ),
            "claim must reject attempts {value}"
        );
        assert!(
            matches!(
                deliver_once(&store, event_id, value).await,
                Err(OutboxError::Internal(_))
            ),
            "mark_delivered must reject claimed_attempt {value}"
        );
        assert!(
            matches!(
                fail_once(&store, event_id, "error", Duration::ZERO, value).await,
                Err(OutboxError::Internal(_))
            ),
            "mark_failed must reject claimed_attempt {value}"
        );
        assert!(
            matches!(
                dead_letter_once(&store, event_id, "error", value).await,
                Err(OutboxError::Internal(_))
            ),
            "mark_dead_lettered must reject claimed_attempt {value}"
        );
    }

    assert_eq!(backend.attempts(event_id).await, 0);
    assert_eq!(backend.delivered_count(event_id).await, 0);
    assert_eq!(backend.row_count(event_id).await, 1);
    assert_eq!(backend.dead_letter_count(event_id).await, 0);

    let applied = deliver_once(&store, event_id, largest_storable)
        .await
        .expect("the largest storable value is a valid fence");
    assert!(
        !applied,
        "the largest storable value matches no stored attempt, so nothing applies"
    );
}

/// Poll exhausted envelopes in a transaction of their own.
async fn poll_exhausted_once<S>(
    store: &S,
    max_attempts: u32,
) -> Result<Vec<OutboxEnvelope>, OutboxError>
where
    S: OutboxStore,
    for<'tx> S::Tx<'tx>: Send,
{
    let mut client = store.acquire().await?;
    let mut tx = store.begin(&mut client).await?;
    let envelopes = store.poll_exhausted(&mut tx, 10, max_attempts).await?;
    store.commit(tx).await?;
    Ok(envelopes)
}

/// Publish an event whose only attempt was claimed and whose lease then
/// expired with no settlement: what a worker dying on its final attempt leaves
/// behind when `max_attempts` is 1.
async fn strand_on_final_attempt<B: Backend>(backend: &B, email: &str) -> Uuid
where
    for<'tx> <B::Store as OutboxStore>::Tx<'tx>: Send,
{
    let event_id = backend
        .publisher()
        .publish(&sample(email))
        .await
        .expect("publish must succeed");
    let claimed = claim_once(&backend.store(), &[(event_id, 0)])
        .await
        .expect("claim must succeed");
    assert_eq!(claimed, vec![event_id], "the claim must be served");
    backend.expire_lease(event_id).await;
    event_id
}

/// An envelope whose final attempt was claimed and never settled is moved to
/// the dead-letter table by the next worker cycle, and never dispatched again.
pub(crate) async fn exhausted_envelope_with_expired_lease_is_dead_lettered_on_the_next_cycle<
    B: Backend,
>(
    backend: &B,
) where
    for<'tx> <B::Store as OutboxStore>::Tx<'tx>: Send,
{
    let event_id = strand_on_final_attempt(backend, "stranded@example.com").await;

    let config = OutboxWorkerConfig {
        max_attempts: 1,
        ..eager_polling()
    };
    let recorder = Recorder::new();
    let worker = RunningWorker::spawn(backend.store_with_dead_letter(), recorder.clone(), config);

    await_condition("the stranded envelope to be dead-lettered", || async {
        backend.dead_letter_count(event_id).await == 1
    })
    .await;

    worker.shutdown().await;
    assert_eq!(
        backend.row_count(event_id).await,
        0,
        "the stranded envelope must leave the main table"
    );
    assert_eq!(
        recorder.count(),
        0,
        "an exhausted envelope must not be dispatched again"
    );
    assert_eq!(backend.delivered_count(event_id).await, 0);
}

/// The sweep moves an envelope only while its attempt counter still equals the
/// value the sweep read.
pub(crate) async fn exhausted_sweep_is_fenced_on_the_attempts_it_read<B: Backend>(backend: &B)
where
    for<'tx> <B::Store as OutboxStore>::Tx<'tx>: Send,
{
    let store = backend.store_with_dead_letter();
    let event_id = strand_on_final_attempt(backend, "fenced-sweep@example.com").await;

    let polled = poll_exhausted_once(&store, 1)
        .await
        .expect("the sweep poll must succeed");
    assert_eq!(polled.len(), 1, "the stranded envelope must be polled");
    assert_eq!(polled[0].event_id, event_id);
    assert_eq!(polled[0].attempts, 1);

    // Another owner claims the envelope between the sweep's read and its move.
    let taken_over = claim_once(&store, &[(event_id, polled[0].attempts)])
        .await
        .expect("the takeover claim must succeed");
    assert_eq!(taken_over, vec![event_id]);

    let moved = dead_letter_once(&store, event_id, "sweep", polled[0].attempts)
        .await
        .expect("a lost lease is not an error");

    assert!(!moved, "a stale sweep must report that it did not apply");
    assert_eq!(backend.row_count(event_id).await, 1);
    assert_eq!(backend.dead_letter_count(event_id).await, 0);
    assert_eq!(backend.attempts(event_id).await, 2);
}

/// An envelope with budget left, or exhausted but still under an unexpired
/// lease, is not returned by the sweep and is left untouched.
pub(crate) async fn exhausted_sweep_ignores_envelopes_that_are_not_stranded<B: Backend>(backend: &B)
where
    for<'tx> <B::Store as OutboxStore>::Tx<'tx>: Send,
{
    let store = backend.store_with_dead_letter();
    let publisher = backend.publisher();
    let fresh = publisher
        .publish(&sample("fresh@example.com"))
        .await
        .expect("publish must succeed");
    let leased = publisher
        .publish(&sample("leased@example.com"))
        .await
        .expect("publish must succeed");
    let claimed = claim_once(&store, &[(leased, 0)])
        .await
        .expect("claim must succeed");
    assert_eq!(claimed, vec![leased]);

    let polled = poll_exhausted_once(&store, 1)
        .await
        .expect("the sweep poll must succeed");

    assert!(
        polled.is_empty(),
        "neither an unclaimed envelope nor one under an unexpired lease is stranded"
    );
    assert_eq!(backend.attempts(fresh).await, 0);
    assert_eq!(backend.attempts(leased).await, 1);
    assert_eq!(backend.row_count(fresh).await, 1);
    assert_eq!(backend.row_count(leased).await, 1);
    assert_eq!(backend.dead_letter_count(leased).await, 0);

    let still_budgeted = poll_exhausted_once(&store, 2)
        .await
        .expect("the sweep poll must succeed");
    assert!(
        still_budgeted.is_empty(),
        "an envelope below max_attempts is not exhausted"
    );
}

/// Without a dead-letter table, an exhausted row stays in the main table by
/// design: the sweep must read nothing, or it would report it every cycle.
pub(crate) async fn exhausted_sweep_without_dead_letter_table_returns_nothing_and_keeps_the_row<
    B: Backend,
>(
    backend: &B,
) where
    for<'tx> <B::Store as OutboxStore>::Tx<'tx>: Send,
{
    let event_id = strand_on_final_attempt(backend, "no-dead-letter@example.com").await;

    let without = poll_exhausted_once(&backend.store(), 1)
        .await
        .expect("the sweep poll must succeed");
    assert!(
        without.is_empty(),
        "a store with no dead-letter table must not sweep"
    );
    assert_eq!(backend.row_count(event_id).await, 1);

    let with = poll_exhausted_once(&backend.store_with_dead_letter(), 1)
        .await
        .expect("the sweep poll must succeed");
    assert_eq!(
        with.len(),
        1,
        "the same row is stranded once a dead-letter table is configured"
    );
}

/// Poll at most `batch_size` envelopes in a transaction of their own, without
/// claiming them.
async fn poll_once<S>(
    store: &S,
    batch_size: usize,
    max_attempts: u32,
) -> Result<Vec<OutboxEnvelope>, OutboxError>
where
    S: OutboxStore,
    for<'tx> S::Tx<'tx>: Send,
{
    let mut client = store.acquire().await?;
    let mut tx = store.begin(&mut client).await?;
    let envelopes = store.poll(&mut tx, batch_size, max_attempts).await?;
    store.commit(tx).await?;
    Ok(envelopes)
}

/// Publish an event, then corrupt its row.
async fn publish_undecodable<B: Backend>(backend: &B, email: &str) -> Uuid
where
    for<'tx> <B::Store as OutboxStore>::Tx<'tx>: Send,
{
    let event_id = backend
        .publisher()
        .publish(&sample(email))
        .await
        .expect("publish must succeed");
    backend.make_undecodable(event_id).await;
    event_id
}

/// #330: undecodable rows filling a whole batch at the head of the queue burn
/// an attempt and are deferred, so the next poll reaches the row behind them.
pub(crate) async fn undecodable_rows_consume_an_attempt_and_stop_blocking_the_queue<B: Backend>(
    backend: &B,
) where
    for<'tx> <B::Store as OutboxStore>::Tx<'tx>: Send,
{
    let store = backend.store();
    let poison = publish_undecodable(backend, "poison@example.com").await;
    let healthy = backend
        .publisher()
        .publish(&sample("healthy@example.com"))
        .await
        .expect("publish must succeed");

    let blocked = poll_once(&store, 1, 5).await.expect("poll must succeed");
    assert!(blocked.is_empty(), "the head row cannot be decoded");
    assert_eq!(backend.attempts(poison).await, 1);
    assert!(backend.is_retry_deferred(poison).await);
    assert!(
        backend.last_error(poison).await.is_some(),
        "the decode failure must be recorded on the row"
    );

    let unblocked = poll_once(&store, 1, 5).await.expect("poll must succeed");
    assert_eq!(unblocked.len(), 1, "the row behind must now be reachable");
    assert_eq!(unblocked[0].event_id, healthy);
    assert_eq!(
        backend.attempts(poison).await,
        1,
        "a deferred row must not burn another attempt before its delay elapses"
    );
}

/// #330: an undecodable row that spent its budget is moved to the dead-letter
/// table by the sweep, although no envelope can be built from it.
pub(crate) async fn exhausted_undecodable_row_is_dead_lettered_by_the_sweep<B: Backend>(backend: &B)
where
    for<'tx> <B::Store as OutboxStore>::Tx<'tx>: Send,
{
    let store = backend.store_with_dead_letter();
    let poison = publish_undecodable(backend, "poison@example.com").await;
    poll_once(&store, 10, 1).await.expect("poll must succeed");
    assert_eq!(backend.attempts(poison).await, 1);
    backend.expire_lease(poison).await;

    let swept = poll_exhausted_once(&store, 1)
        .await
        .expect("the sweep poll must succeed");

    assert!(swept.is_empty(), "there is no envelope to hand back");
    assert_eq!(backend.dead_letter_count(poison).await, 1);
    assert_eq!(backend.row_count(poison).await, 0);
}

/// #330: when the dead-letter table refuses an undecodable row, the row stays
/// in place and is deferred, and the sweep still serves the others.
pub(crate) async fn refused_dead_letter_copy_defers_the_row_and_the_sweep_continues<B: Backend>(
    backend: &B,
) where
    for<'tx> <B::Store as OutboxStore>::Tx<'tx>: Send,
{
    let store = backend.store_with_dead_letter();
    let poison = publish_undecodable(backend, "poison@example.com").await;
    poll_once(&store, 10, 1).await.expect("poll must succeed");
    backend.expire_lease(poison).await;
    backend.occupy_dead_letter(poison).await;
    let stranded = strand_on_final_attempt(backend, "stranded@example.com").await;

    let swept = poll_exhausted_once(&store, 1)
        .await
        .expect("a refused copy must not fail the sweep");

    assert_eq!(swept.len(), 1, "the other stranded row must be served");
    assert_eq!(swept[0].event_id, stranded);
    assert_eq!(
        backend.row_count(poison).await,
        1,
        "a row that could not be copied must not be deleted"
    );
    assert!(
        backend.is_retry_deferred(poison).await,
        "the refused row must not be swept again on every cycle"
    );
}

/// Release `claims` in a transaction of its own.
async fn release_once<S>(store: &S, claims: &[(Uuid, u32)]) -> Result<u64, OutboxError>
where
    S: OutboxStore,
    for<'tx> S::Tx<'tx>: Send,
{
    let mut client = store.acquire().await?;
    let mut tx = store.begin(&mut client).await?;
    let released = store.release(&mut tx, claims).await?;
    store.commit(tx).await?;
    Ok(released)
}

/// #729: a released envelope is claimable at once with its attempt given back,
/// even when it had been claimed for its last attempt.
pub(crate) async fn released_envelope_is_claimable_at_once_with_its_attempt_given_back<B: Backend>(
    backend: &B,
) where
    for<'tx> <B::Store as OutboxStore>::Tx<'tx>: Send,
{
    let publisher = backend.publisher();
    let store = backend.store_with_dead_letter();
    let mut claims = Vec::new();
    for email in ["first@example.com", "second@example.com"] {
        let event_id = publisher
            .publish(&sample(email))
            .await
            .expect("publish must succeed");
        claims.push((event_id, 0));
    }
    let claimed = claim_once(&store, &claims).await.expect("claim");
    assert_eq!(claimed.len(), 2);
    assert!(poll_once(&store, 10, 1).await.expect("poll").is_empty());

    let held: Vec<(Uuid, u32)> = claimed.iter().map(|event_id| (*event_id, 1)).collect();
    let released = release_once(&store, &held).await.expect("release");

    assert_eq!(released, 2);
    assert!(
        poll_exhausted_once(&store, 1)
            .await
            .expect("sweep")
            .is_empty(),
        "a released envelope must not be swept as exhausted"
    );
    let polled = poll_once(&store, 10, 1).await.expect("poll");
    assert_eq!(polled.len(), 2, "both envelopes must be claimable at once");
    assert!(polled.iter().all(|envelope| envelope.attempts == 0));
}

/// #729: a release is fenced like a settlement, so it touches neither a newer
/// owner's claim, nor a delivered envelope, nor one that was never claimed.
pub(crate) async fn release_leaves_envelopes_it_does_not_hold_untouched<B: Backend>(backend: &B)
where
    for<'tx> <B::Store as OutboxStore>::Tx<'tx>: Send,
{
    let publisher = backend.publisher();
    let store = backend.store();
    let taken_over =
        event_taken_over_by_a_second_claimant(&store, &publisher, "taken@example.com").await;
    let delivered = publisher
        .publish(&sample("delivered@example.com"))
        .await
        .expect("publish must succeed");
    claim_once(&store, &[(delivered, 0)]).await.expect("claim");
    assert!(deliver_once(&store, delivered, 1).await.expect("deliver"));
    let unclaimed = publisher
        .publish(&sample("unclaimed@example.com"))
        .await
        .expect("publish must succeed");

    let released = release_once(&store, &[(taken_over, 1), (delivered, 1), (unclaimed, 0)])
        .await
        .expect("release");

    assert_eq!(released, 0);
    assert_eq!(backend.attempts(taken_over).await, 2);
    assert!(
        backend.is_retry_deferred(taken_over).await,
        "the newer owner must keep its lease"
    );
    assert_eq!(backend.attempts(delivered).await, 1);
    assert_eq!(backend.attempts(unclaimed).await, 0);
}
