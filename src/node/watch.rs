//! Publish applied views and Watch event batches to local watch streams.
//!
//! A send to the streams wakes each stream that waits, so it costs O(streams). A fan-out task
//! does these sends. The Raft owner only queues each view and batch, so its loop does not grow
//! with the number of Watch streams.

use std::sync::Arc;
use std::time::Instant;

use tokio::sync::{broadcast, mpsc, oneshot, watch};

use crate::watch::{Batch, FeedBudget, FeedBytes, FeedState, Subscription};

/// A job of the fan-out task, in owner order.
enum Job {
    Publish(FeedState, Option<Arc<Batch>>),
    Subscribe(oneshot::Sender<Subscription>),
    /// A Watch barrier. It answers after the batches of the jobs before it are on the feed.
    Release(oneshot::Sender<()>),
}

/// The owner side of the feed. A drop ends the fan-out task after it sends the queued jobs, and
/// then the streams see a closed feed.
pub(super) struct Publisher {
    /// Unbounded, so that the owner never waits. `budget` bounds the bytes of the queued batches.
    jobs: mpsc::UnboundedSender<(Instant, Job)>,
    budget: Arc<FeedBudget>,
}

impl Publisher {
    /// Start the fan-out task on the current runtime: the member runtime, because the node
    /// opens in the start task of the member.
    pub(super) fn new(state: FeedState) -> Self {
        Self::with_limit(state, crate::watch::FEED_BYTES)
    }

    /// Like `new`, with a limit for the bytes of the queued and held batches together.
    fn with_limit(state: FeedState, limit: usize) -> Self {
        let (jobs, queue) = mpsc::unbounded_channel();
        let budget = Arc::new(FeedBudget::new(limit));
        tokio::spawn(FanOut::new(state, limit, budget.clone()).run(queue));
        Self { jobs, budget }
    }

    /// Both receivers start at the applied view of the last published job. Later batches
    /// follow that view. The subscription arrives after the jobs that the owner queued before.
    pub(super) fn subscribe(&self, response: oneshot::Sender<Subscription>) {
        let _ = self.jobs.send((Instant::now(), Job::Subscribe(response)));
    }

    /// Answer a Watch barrier once the batches that the owner queued before are on the feed.
    pub(super) fn release(&self, response: oneshot::Sender<()>) {
        let _ = self.jobs.send((Instant::now(), Job::Release(response)));
    }

    /// Queue a new view and the event batch that it covers. A batch that would pass the byte
    /// limit of the feed goes without rows, and the streams read its revisions from storage.
    pub(super) fn publish(&self, state: FeedState, batch: Option<Arc<Batch>>) {
        let batch = batch.map(|batch| self.budget.admit(batch));
        let _ = self.jobs.send((Instant::now(), Job::Publish(state, batch)));
    }
}

struct FanOut {
    events: broadcast::Sender<Arc<Batch>>,
    state: watch::Sender<FeedState>,
    bytes: FeedBytes,
    budget: Arc<FeedBudget>,
}

impl FanOut {
    fn new(state: FeedState, limit: usize, budget: Arc<FeedBudget>) -> Self {
        Self {
            events: broadcast::channel(crate::watch::FEED_BATCHES).0,
            state: watch::channel(state).0,
            bytes: FeedBytes::new(crate::watch::FEED_BATCHES, limit),
            budget,
        }
    }

    async fn run(mut self, mut queue: mpsc::UnboundedReceiver<(Instant, Job)>) {
        let mut jobs = Vec::new();
        let (mut view, mut batches) = (None, Vec::new());
        while queue.recv_many(&mut jobs, crate::watch::FEED_BATCHES).await > 0 {
            for (queued, job) in jobs.drain(..) {
                crate::lock::queued(&crate::lock::METERS.watch_queue, queued);
                match job {
                    Job::Publish(state, batch) => {
                        view = Some(state);
                        batches.extend(batch);
                    }
                    Job::Subscribe(response) => {
                        self.send(view.take(), &mut batches);
                        let _ = response.send(Subscription {
                            events: self.events.subscribe(),
                            state: self.state.subscribe(),
                        });
                    }
                    Job::Release(response) => {
                        self.send(view.take(), &mut batches);
                        let _ = response.send(());
                    }
                }
            }
            self.send(view.take(), &mut batches);
        }
    }

    /// Publish the newest view, then the batches in order. One wake of the streams covers the
    /// views of all queued jobs. The view is at least as new as each batch, so a stream that sees
    /// a batch can read its storage rows.
    fn send(&mut self, view: Option<FeedState>, batches: &mut Vec<Arc<Batch>>) {
        if let Some(state) = view {
            self.state.send_if_modified(|current| {
                let changed = !Arc::ptr_eq(&current.view, &state.view)
                    || current.header != state.header
                    || current.leader != state.leader;
                if changed {
                    *current = state;
                }
                changed
            });
        }
        for batch in batches.drain(..) {
            let bytes = batch.bytes();
            self.bytes.send(&self.events, batch);
            self.budget.sent(bytes, self.bytes.held(&self.events));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proto::etcdserverpb::ResponseHeader;

    async fn view(dir: &std::path::Path) -> Arc<crate::state::ReadView> {
        crate::state::StateMachine::open_test(dir)
            .await
            .unwrap()
            .read_view()
    }

    fn state(view: &Arc<crate::state::ReadView>, revision: i64) -> FeedState {
        FeedState {
            view: view.clone(),
            header: ResponseHeader {
                revision,
                ..Default::default()
            },
            leader: 1,
        }
    }

    fn batch(revision: i64) -> Option<Arc<Batch>> {
        crate::watch::Capture::default()
            .take(revision - 1, revision)
            .map(Arc::new)
    }

    /// A batch with one journal row of `bytes` bytes.
    fn rows(revision: i64, bytes: usize) -> Arc<Batch> {
        let mut capture = crate::watch::Capture::default();
        let key = bytes::Bytes::from(crate::watch::key(revision));
        capture.record(&key, Some(&bytes::Bytes::from(vec![0; bytes])));
        Arc::new(capture.take(revision - 1, revision).unwrap())
    }

    async fn subscribe(publisher: &Publisher) -> Subscription {
        let (response, subscription) = oneshot::channel();
        publisher.subscribe(response);
        subscription.await.unwrap()
    }

    /// A subscription starts at the view of the last job queued before it, and receives the
    /// batches queued after it in order. A drop of the publisher closes the feed after them.
    #[tokio::test]
    async fn a_subscription_starts_after_the_jobs_queued_before_it() {
        let dir = tempfile::tempdir().unwrap();
        let view = view(dir.path()).await;
        let publisher = Publisher::new(state(&view, 0));
        for revision in 1..=50 {
            publisher.publish(state(&view, revision), batch(revision));
        }
        let (response, subscription) = oneshot::channel();
        publisher.subscribe(response);
        for revision in 51..=100 {
            publisher.publish(state(&view, revision), batch(revision));
        }
        drop(publisher);
        let mut subscription = subscription.await.unwrap();
        for revision in 51..=100 {
            let batch = subscription.events.recv().await.unwrap();
            assert_eq!((batch.previous, batch.revision), (revision - 1, revision));
        }
        assert!(matches!(
            subscription.events.recv().await,
            Err(broadcast::error::RecvError::Closed)
        ));
        assert_eq!(subscription.state.borrow().header.revision, 100);
    }

    /// The owner's publish only queues. The fan-out task then wakes the streams once for all
    /// queued views, with the newest view, and sends every queued batch in order.
    #[tokio::test]
    async fn queued_views_wake_the_streams_once() {
        let dir = tempfile::tempdir().unwrap();
        let view = view(dir.path()).await;
        let publisher = Publisher::new(state(&view, 0));
        let mut subscription = subscribe(&publisher).await;
        // The test runtime has one thread, so the fan-out task waits until this test yields.
        for revision in 1..=10 {
            publisher.publish(state(&view, revision), batch(revision));
        }
        assert!(!subscription.state.has_changed().unwrap());
        assert!(subscription.events.is_empty());
        subscription.state.changed().await.unwrap();
        assert_eq!(subscription.state.borrow_and_update().header.revision, 10);
        for revision in 1..=10 {
            assert_eq!(subscription.events.recv().await.unwrap().revision, revision);
        }
        assert!(!subscription.state.has_changed().unwrap());
    }

    /// A Watch barrier answers after the batches that the owner queued before it are on the
    /// feed, so a create after the barrier starts after them.
    #[tokio::test]
    async fn a_barrier_answers_after_the_batches_queued_before_it() {
        let dir = tempfile::tempdir().unwrap();
        let view = view(dir.path()).await;
        let publisher = Publisher::new(state(&view, 0));
        let mut subscription = subscribe(&publisher).await;
        for revision in 1..=5 {
            publisher.publish(state(&view, revision), batch(revision));
        }
        let (response, barrier) = oneshot::channel();
        publisher.release(response);
        publisher.publish(state(&view, 6), batch(6));
        barrier.await.unwrap();
        assert!(subscription.state.borrow_and_update().header.revision >= 5);
        for revision in 1..=5 {
            assert_eq!(subscription.events.try_recv().unwrap().revision, revision);
        }
    }

    /// While the fan-out task waits for a worker, the owner queues batches past the byte limit
    /// without rows, so the queue stays bounded. The streams still get each revision in order,
    /// and the batches without rows send them to storage.
    #[tokio::test]
    async fn a_stalled_fan_out_queues_batches_past_the_limit_without_rows() {
        let dir = tempfile::tempdir().unwrap();
        let view = view(dir.path()).await;
        let publisher = Publisher::with_limit(state(&view, 0), 2500);
        let mut subscription = subscribe(&publisher).await;
        // The test runtime has one thread, so the fan-out task waits until this test yields.
        for revision in 1..=5 {
            publisher.publish(state(&view, revision), Some(rows(revision, 1000)));
        }
        assert!(subscription.events.is_empty());
        let mut complete = vec![];
        for revision in 1..=5 {
            let batch = subscription.events.recv().await.unwrap();
            assert_eq!((batch.previous, batch.revision), (revision - 1, revision));
            complete.push(batch.bytes() > 0);
        }
        assert_eq!(complete, [true, true, false, false, false]);
        // The stream read the batches. The task counts the held bytes again when it sends the
        // next batch, so the batch after it fits.
        for revision in 6..=7 {
            publisher.publish(state(&view, revision), Some(rows(revision, 1000)));
            tokio::task::yield_now().await;
        }
        assert_eq!(subscription.events.recv().await.unwrap().revision, 6);
        assert!(subscription.events.recv().await.unwrap().bytes() > 0);
    }
}
