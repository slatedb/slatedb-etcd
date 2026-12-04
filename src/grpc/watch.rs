use super::*;
use crate::watch::{Batch, FeedState, PAGE_REVISIONS};
use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};
use std::sync::Arc;
use tokio::sync::{broadcast, watch};
use tokio_stream::wrappers::ReceiverStream;
use watch_request::RequestUnion;
use watch_server::Watch;

/// Longest interval between token expiry checks. Events do not use it.
const CHECK_INTERVAL: Duration = Duration::from_secs(1);
/// Creates that wait behind a progress reply or an apply barrier. One more ends the stream with
/// a retryable error, and the client resumes each watch on a new stream. The stream reads every
/// request as it arrives, so a client that pipelines creates needs room for its pipeline.
#[cfg(not(test))]
const MAX_WAITING_CREATES: usize = 16_384;
/// Encoded bytes of the creates that wait, also rejected ones. One more ends the stream as the
/// count does. The old limit of 64 creates of up to 64 KiB held 4 MiB.
const MAX_WAITING_CREATE_BYTES: usize = 4 << 20;
#[cfg(test)]
pub(crate) const MAX_WAITING_CREATES: usize = 1024;

struct Watcher {
    _active: Option<crate::metrics::Active>,
    /// The create request. `Stream` keeps its start revision in `start`.
    request: WatchCreateRequest,
    /// The start revision that the client asked for. Zero or less means the next revision.
    requested: i64,
    /// The next revision that this watcher can receive.
    /// `None` means `position + 1` of the stream: the watcher follows the feed.
    start: Option<i64>,
    progress: tokio::time::Instant,
}

type Output = mpsc::Sender<Result<WatchResponse, Status>>;

/// A create request with its decision. An empty `reason` creates the watcher.
struct Create {
    request: WatchCreateRequest,
    reason: &'static str,
}

/// A request that waits behind a progress reply. A Cancel does not wait. See `Stream::cancel`.
enum Waiting {
    Create(Create),
    Progress,
}

/// The state of one watch stream.
///
/// The stream has received every feed batch through `position`.
/// A watcher with a start revision above `position` is synced and takes events from the feed.
/// Other watchers read the journal from a pinned view until they pass that view.
/// Each journal revision reaches a watcher once because delivery advances its start revision.
///
/// Most synced watchers follow the feed: their start revision is `position + 1`. They do not
/// store it, so a feed batch does not visit them one by one. Only watchers in `pinned` store a
/// start revision.
struct Stream {
    tx: Output,
    require_leader: bool,
    credentials: crate::auth::Credentials,
    meters: Option<Arc<crate::metrics::WatchMeters>>,
    state: watch::Receiver<FeedState>,
    progress_interval: Duration,
    checked_auth: Arc<crate::auth::Store>,
    position: i64,
    watchers: BTreeMap<i64, Watcher>,
    /// Single-key watchers by key. A batch visits only the watchers that its events can match.
    keys: HashMap<Vec<u8>, BTreeSet<i64>>,
    /// Watchers of a key range.
    ranges: BTreeSet<i64>,
    /// Watchers that store their start revision.
    pinned: BTreeSet<i64>,
    next_id: i64,
    /// Storage reads that stopped a page in a row. See `Stream::storage_stopped`.
    storage_stops: u32,
    /// The next storage catch-up waits until this time.
    retry_at: tokio::time::Instant,
    /// The goal revision of the progress request that the stream serves. It stays fixed until
    /// the reply.
    progress: Option<i64>,
    /// Creates and progress requests that arrived while a progress reply waited, in request
    /// order. See `Stream::hold_create`.
    waiting: VecDeque<Waiting>,
    /// A group of feed batches whose delivery goes on in later turns of the stream loop.
    carry: Option<Carry>,
    /// A received batch or feed error that waits for the carried group to end.
    next: Option<Result<Arc<Batch>, broadcast::error::RecvError>>,
    /// Creates that wait for the apply barrier of the stream loop, in request order. One
    /// barrier serves every create that the stream read before it started.
    barrier: Vec<Create>,
    /// The IDs of the accepted creates that wait in `waiting` or `barrier`.
    held_ids: HashSet<i64>,
    /// The creates in `waiting`, also the rejected ones that still need their reply.
    waiting_creates: usize,
    /// The encoded bytes of the creates in `waiting` and `barrier`.
    waiting_bytes: usize,
    /// Runs once after the next journal scan, before the responses take a new view.
    #[cfg(test)]
    after_scan: Option<Box<dyn FnOnce() + Send>>,
}

/// The first wait after storage reads stopped two pages in a row. It doubles to `RETRY_CAP`.
const RETRY_FIRST: Duration = Duration::from_millis(100);
const RETRY_CAP: Duration = Duration::from_secs(5);

/// Return true when a Watch read can succeed on a new view: the store failed, an object is
/// gone, or the pin expired. Corrupt stored data ends the stream with `DataLoss`.
fn retryable(status: &Status) -> bool {
    status.code() == tonic::Code::Unavailable
}

fn unavailable() -> Status {
    Status::unavailable("etcdserver: node unavailable")
}

fn now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

// A stream error ends the stream, so its size does not matter.
#[allow(clippy::result_large_err)]
impl Stream {
    fn new(
        tx: Output,
        require_leader: bool,
        credentials: crate::auth::Credentials,
        meters: Option<Arc<crate::metrics::WatchMeters>>,
        state: watch::Receiver<FeedState>,
        progress_interval: Duration,
    ) -> Self {
        let (position, checked_auth) = {
            let current = state.borrow();
            (current.view.revision, current.view.auth.clone())
        };
        Self {
            tx,
            require_leader,
            credentials,
            meters,
            state,
            progress_interval,
            checked_auth,
            position,
            watchers: BTreeMap::new(),
            keys: HashMap::new(),
            ranges: BTreeSet::new(),
            pinned: BTreeSet::new(),
            next_id: 0,
            storage_stops: 0,
            retry_at: tokio::time::Instant::now(),
            progress: None,
            waiting: VecDeque::new(),
            carry: None,
            next: None,
            barrier: vec![],
            held_ids: HashSet::new(),
            waiting_creates: 0,
            waiting_bytes: 0,
            #[cfg(test)]
            after_scan: None,
        }
    }

    /// A storage read stopped a page, and the watchers resume on a new view. The first retry
    /// runs at once, as for an expired pin. Each later stop in a row doubles the wait from
    /// `RETRY_FIRST` to `RETRY_CAP`, so a failing store gets no busy loop.
    fn storage_stopped(&mut self) {
        let wait = match self.storage_stops {
            0 => Duration::ZERO,
            stops => RETRY_FIRST
                .saturating_mul(1 << (stops - 1).min(16))
                .min(RETRY_CAP),
        };
        self.storage_stops += 1;
        self.retry_at = tokio::time::Instant::now() + wait;
    }

    /// Return the newest state. A leader-required stream fails without a leader.
    /// Background checks pass `idle` and fail only while the stream has watchers.
    fn current(&self, idle: bool) -> Result<FeedState, Status> {
        let state = self.state.borrow().clone();
        if self.require_leader && state.leader == 0 && !(idle && self.watchers.is_empty()) {
            return Err(Status::unavailable("etcdserver: no leader"));
        }
        Ok(state)
    }

    fn credentials(&self) -> crate::auth::Credentials {
        crate::auth::Credentials {
            time: now(),
            ..self.credentials.clone()
        }
    }

    /// Return the next revision that `watcher` can receive.
    fn start(&self, watcher: &Watcher) -> i64 {
        watcher.start.unwrap_or(self.position + 1)
    }

    fn unsynced(&self) -> bool {
        // A following watcher starts after `position`, so only pinned watchers can be unsynced.
        let bound = self.position.min(self.state.borrow().view.revision);
        self.pinned
            .iter()
            .any(|id| self.watchers[id].start.is_some_and(|start| start <= bound))
    }

    /// Store `position + 1` in every following watcher. Call it before `position` moves past
    /// revisions that the following watchers did not receive.
    fn pin_all(&mut self) {
        let start = self.position + 1;
        for (&id, watcher) in &mut self.watchers {
            if watcher.start.is_none() {
                watcher.start = Some(start);
                self.pinned.insert(id);
            }
        }
    }

    /// Let pinned watchers with start revision `position + 1` follow the feed.
    fn unpin(&mut self) {
        let next = self.position + 1;
        let watchers = &mut self.watchers;
        self.pinned.retain(|id| {
            let watcher = watchers.get_mut(id).expect("pinned watcher");
            if watcher.start == Some(next) {
                watcher.start = None;
                false
            } else {
                true
            }
        });
    }

    /// Add a watcher that starts at `start`.
    fn insert(&mut self, mut watcher: Watcher, start: i64) {
        let id = watcher.request.watch_id;
        if start == self.position + 1 {
            watcher.start = None;
        } else {
            watcher.start = Some(start);
            self.pinned.insert(id);
        }
        if watcher.request.range_end.is_empty() {
            self.keys
                .entry(watcher.request.key.clone())
                .or_default()
                .insert(id);
        } else {
            self.ranges.insert(id);
        }
        self.watchers.insert(id, watcher);
    }

    fn remove(&mut self, id: i64) -> Option<Watcher> {
        let watcher = self.watchers.remove(&id)?;
        self.pinned.remove(&id);
        if watcher.request.range_end.is_empty() {
            if let Some(ids) = self.keys.get_mut(&watcher.request.key) {
                ids.remove(&id);
                if ids.is_empty() {
                    self.keys.remove(&watcher.request.key);
                }
            }
        } else {
            self.ranges.remove(&id);
        }
        Some(watcher)
    }

    /// Put the IDs of the watchers that can match an event of `journal` in `ids`, in ID order.
    /// The caller still filters by revision, key range, and event type.
    fn candidates(&self, journal: &crate::proto::state::Journal, ids: &mut Vec<i64>) {
        ids.clear();
        ids.extend(self.ranges.iter().copied());
        for event in &journal.events {
            if let Some(found) = event.kv.as_ref().and_then(|kv| self.keys.get(&kv.key)) {
                ids.extend(found.iter().copied());
            }
        }
        ids.sort_unstable();
        ids.dedup();
    }

    /// Recheck identity and range permission for every watcher.
    fn check_all(&mut self, state: &FeedState) -> Result<(), Status> {
        let auth = &state.view.auth;
        self.checked_auth = auth.clone();
        if !auth.enabled {
            return Ok(());
        }
        let credentials = self.credentials();
        for watcher in self.watchers.values() {
            permit(auth, &credentials, &watcher.request)?;
        }
        Ok(())
    }

    /// Check the leader and any auth change after the node publishes a new state.
    fn state_changed(&mut self) -> Result<(), Status> {
        let state = self.current(true)?;
        if !Arc::ptr_eq(&state.view.auth, &self.checked_auth) {
            self.check_all(&state)?;
        }
        Ok(())
    }

    /// Deliver one feed batch to the synced watchers that it covers.
    #[cfg(test)]
    async fn batch(&mut self, batch: &Arc<Batch>) -> Result<(), Status> {
        self.deliver(vec![batch.clone()]).await
    }

    /// Deliver a group of feed batches to the end. See `Stream::begin`.
    async fn deliver(&mut self, group: Vec<Arc<Batch>>) -> Result<(), Status> {
        self.begin(group)?;
        self.finish_carry().await
    }

    /// Run the carried group to its end.
    async fn finish_carry(&mut self) -> Result<(), Status> {
        while self.carry.is_some() {
            self.turn().await?;
        }
        Ok(())
    }

    /// Start the delivery of contiguous feed batches to the synced watchers that they cover.
    /// Every batch of a group of more than one is complete. `Stream::turn` delivers it.
    ///
    /// Each watcher gets its events of the group in revision order, in responses of whole
    /// revisions up to `MERGE_BYTES`, as etcd sends to a watcher that catches up. A turn sends
    /// at most `MAX_DELIVER_BYTES`; the rest stays in `Stream::carry` for later turns of the
    /// stream loop, which serve Cancels and the other work in between. The carry refers only to
    /// the group's batches, which the feed holds in memory anyway: at most `MAX_GROUP` batches
    /// of at most `FEED_BATCH_BYTES` of journals each. Only a storage error sends a watcher to
    /// catch-up.
    #[allow(clippy::result_large_err)]
    fn begin(&mut self, group: Vec<Arc<Batch>>) -> Result<(), Status> {
        debug_assert!(self.carry.is_none());
        let previous = group[0].previous;
        let last = group[group.len() - 1].revision;
        let state = self.current(true)?;
        if !Arc::ptr_eq(&state.view.auth, &self.checked_auth) {
            self.check_all(&state)?;
        }
        let complete = group[0].journals().is_some();
        // Following watchers start at `position + 1`. If this batch does not deliver that
        // revision, they must keep it as a pinned start and catch up from storage.
        let follows = last <= self.position || (complete && previous <= self.position);
        if !follows {
            self.pin_all();
        }
        // A missing or incomplete batch leaves the covered watchers for storage catch-up.
        if !complete {
            self.position = self.position.max(last);
            self.unpin();
            return Ok(());
        }
        self.carry = Some(Carry {
            group,
            previous,
            last,
            cursor: Cursor {
                first: 0,
                end: None,
                at: (i64::MIN, 0),
            },
            stopped: HashMap::new(),
            failed: HashSet::new(),
            storage: false,
        });
        Ok(())
    }

    /// Deliver the carried group from its cursor until it ends or a turn sent
    /// `MAX_DELIVER_BYTES`. The responses read on a view go out after the view is gone, so a
    /// slow client holds no pin. A new view after a send still holds the history of these
    /// revisions unless a compaction removed it; `select` then omits `prev_kv` at or below the
    /// compact revision, as etcd does.
    async fn turn(&mut self) -> Result<(), Status> {
        let mut carry = self.carry.take().expect("a carried group");
        let mut rows = vec![];
        for batch in &carry.group {
            rows.extend(batch.journals().expect("complete batch"));
        }
        let state = self.current(true)?;
        if !Arc::ptr_eq(&state.view.auth, &self.checked_auth) {
            self.check_all(&state)?;
        }
        let mut credentials = self.credentials();
        let reads = state.view.read_state();
        // The view and its reads. Sends run with neither, so a slow client holds no pin.
        let mut view = Some((state, reads));
        let mut prepared = Prepare::default();
        let mut ids = vec![];
        let mut sent = 0;
        let previous = carry.previous;
        'chunks: while carry.cursor.first < rows.len() {
            let first = carry.cursor.first;
            // `(watcher, row)` for each row that the watcher's events can match, sorted by watcher
            // and then row. A stable sort keeps each watcher's rows in order. A chunk keeps the
            // end row that it first had, so a Cancel between turns cannot move it.
            let mut plan: Vec<(i64, usize)> = vec![];
            let mut end = first;
            while end < rows.len()
                && carry.cursor.end.is_none_or(|fixed| end < fixed)
                && (end == first || plan.len() < MAX_PLAN || carry.cursor.end.is_some())
            {
                let (revision, journal) = &rows[end];
                self.candidates(journal, &mut ids);
                for id in &ids {
                    let start = self.start(&self.watchers[id]);
                    if start > previous && start <= *revision && !carry.stopped.contains_key(id) {
                        plan.push((*id, end));
                    }
                }
                end += 1;
            }
            carry.cursor.end = Some(end);
            plan.sort_by_key(|&(id, _)| id);
            // Skip what earlier turns delivered.
            let mut at = plan.partition_point(|&entry| entry < carry.cursor.at);
            while at < plan.len() {
                let id = plan[at].0;
                let stop = at + plan[at..].iter().take_while(|entry| entry.0 == id).count();
                // The events of this watcher that are read but not yet added, and a bound of their
                // encoded size: the sum of the per-revision responses.
                let mut response: Option<Prepared> = None;
                let mut size = 0;
                for &(_, row) in &plan[at..stop] {
                    let (revision, journal) = &rows[row];
                    // A turn ends at a revision once it sent `MAX_DELIVER_BYTES`. Nothing is held
                    // at a turn's first revision, so each turn makes progress.
                    if sent + prepared.bytes + size >= MAX_DELIVER_BYTES {
                        if let Some(response) = response {
                            self.add_prepared(
                                &mut prepared,
                                &mut view,
                                &mut credentials,
                                id,
                                response,
                            )
                            .await?;
                        }
                        carry.cursor.at = (id, row);
                        break 'chunks;
                    }
                    let watcher = &self.watchers[&id];
                    // Above the compact revision the event needs its stored previous value; at
                    // or below it, `select` omits `prev_kv` and reads nothing.
                    let compacted = view
                        .as_ref()
                        .is_some_and(|(state, _)| *revision <= state.view.compact_revision);
                    if watcher.request.prev_kv
                        && !compacted
                        && !carry.failed.is_empty()
                        && journal.events.iter().any(|event| {
                            takes(&watcher.request, event)
                                && event
                                    .kv
                                    .as_ref()
                                    .is_some_and(|kv| carry.failed.contains(&(row, kv.key.clone())))
                        })
                    {
                        carry.stopped.insert(id, *revision);
                        break;
                    }
                    let (state, reads) = view.as_ref().expect("a view");
                    let read =
                        prepare(state, reads, &credentials, watcher, *revision, journal).await;
                    let more = match read {
                        Ok(Some(more)) => more,
                        Ok(None) => continue,
                        Err(status) if retryable(&status) => {
                            // The events that this watcher already read go out below; it
                            // resumes at the failed row through catch-up.
                            carry.storage = true;
                            // When this watcher read one stored previous value in the row, that
                            // read failed, and later watchers that need it stop without it. With
                            // several, the failed one is unknown, and each watcher reads its own.
                            let stored: Vec<&[u8]> = journal
                                .events
                                .iter()
                                .enumerate()
                                .filter(|&(position, event)| {
                                    journal
                                        .prev_revisions
                                        .get(position)
                                        .is_some_and(|&previous| previous > 0)
                                        && takes(&watcher.request, event)
                                })
                                .filter_map(|(_, event)| event.kv.as_ref())
                                .map(|kv| kv.key.as_slice())
                                .collect();
                            if let [key] = stored[..] {
                                carry.failed.insert((row, key.to_vec()));
                            }
                            carry.stopped.insert(id, *revision);
                            break;
                        }
                        Err(status) => return Err(status),
                    };
                    // A response holds whole revisions up to `MERGE_BYTES`. One revision alone
                    // may exceed it.
                    let more_size = more.response.encoded_len();
                    if let Some(merged) = response.take_if(|_| size + more_size > MERGE_BYTES) {
                        sent += self
                            .add_prepared(&mut prepared, &mut view, &mut credentials, id, merged)
                            .await?;
                        size = 0;
                    }
                    match response.as_mut() {
                        Some(response) => {
                            size += more_size;
                            response.append(more);
                        }
                        None => {
                            size = more_size;
                            response = Some(more);
                        }
                    }
                }
                if let Some(response) = response {
                    sent += self
                        .add_prepared(&mut prepared, &mut view, &mut credentials, id, response)
                        .await?;
                }
                at = stop;
            }
            carry.cursor = Cursor {
                first: end,
                end: None,
                at: (i64::MIN, 0),
            };
        }
        // Release the view before any send. A slow client cannot hold the pin.
        drop(view);
        self.send_all(prepared).await?;
        if carry.cursor.first < rows.len() {
            self.carry = Some(carry);
            return Ok(());
        }
        if carry.storage {
            self.storage_stopped();
        }
        // Pinned watchers that this group covers start after it.
        let last = carry.last;
        for id in &self.pinned {
            let start = self.watchers.get_mut(id).expect("pinned watcher");
            let start = start.start.as_mut().expect("pinned start");
            if *start > previous && *start <= last {
                *start = last + 1;
            }
        }
        // A stopped watcher has every event before its failed row, and resumes there. A
        // Cancel may have ended it.
        for (id, revision) in carry.stopped {
            if let Some(watcher) = self.watchers.get_mut(&id) {
                watcher.start = Some(revision);
                self.pinned.insert(id);
            }
        }
        self.position = self.position.max(last);
        self.unpin();
        Ok(())
    }

    /// Add `response` of watcher `id` to the budget, and return the bytes that it sent. A full
    /// budget goes out first, and the
    /// stream reads the next responses on a new view with fresh credentials: a slow client can
    /// hold a send past a token expiry. A changed auth store rechecks every watcher.
    async fn add_prepared(
        &mut self,
        prepared: &mut Prepare,
        view: &mut Option<(FeedState, crate::state::view::StateView)>,
        credentials: &mut crate::auth::Credentials,
        id: i64,
        response: Prepared,
    ) -> Result<usize, Status> {
        let Err(response) = prepared.push(id, response) else {
            return Ok(0);
        };
        // Release the view before the sends.
        drop(view.take());
        let sent = prepared.bytes;
        self.send_all(std::mem::take(prepared)).await?;
        let state = self.current(true)?;
        *credentials = self.credentials();
        if !Arc::ptr_eq(&state.view.auth, &self.checked_auth) {
            self.check_all(&state)?;
        } else {
            // The permissions did not change, but time alone can expire a token.
            state
                .view
                .auth
                .authenticated(credentials)
                .map_err(|e| e.status())?;
        }
        let reads = state.view.read_state();
        *view = Some((state, reads));
        assert!(
            prepared.push(id, response).is_ok(),
            "the first response fits"
        );
        Ok(sent)
    }

    async fn send_all(&mut self, prepared: Prepare) -> Result<(), Status> {
        for (id, response) in prepared.finish() {
            let watcher = self.watchers.get_mut(&id).expect("prepared watcher");
            send_prepared(&self.tx, &self.meters, watcher, response).await?;
        }
        Ok(())
    }

    /// Start a group with `received` and the complete batches that already wait behind it, and
    /// run its first turn. A batch that cannot join waits in `Stream::next`.
    async fn receive_queued(
        &mut self,
        received: Result<Arc<Batch>, broadcast::error::RecvError>,
        events: &mut broadcast::Receiver<Arc<Batch>>,
    ) -> Result<(), Status> {
        let first = match received {
            Ok(batch) => batch,
            received => return self.receive(received).await,
        };
        let mut group = VecDeque::from([first]);
        Self::group_queued(&mut group, &mut self.next, events);
        self.begin(group.into())?;
        if self.carry.is_some() {
            self.turn().await?;
        }
        Ok(())
    }

    /// Run the next piece of feed work: a turn of the carried group, or the batch that waits.
    async fn carry_on(
        &mut self,
        events: &mut broadcast::Receiver<Arc<Batch>>,
    ) -> Result<(), Status> {
        if self.carry.is_some() {
            return self.turn().await;
        }
        match self.next.take() {
            Some(received) => self.receive_queued(received, events).await,
            None => Ok(()),
        }
    }

    /// Add the complete batches that already wait in `events` and follow `group`, up to
    /// `MAX_GROUP`. A batch or an error that cannot join goes to `next`.
    fn group_queued(
        group: &mut VecDeque<Arc<Batch>>,
        next: &mut Option<Result<Arc<Batch>, broadcast::error::RecvError>>,
        events: &mut broadcast::Receiver<Arc<Batch>>,
    ) {
        while group.len() < MAX_GROUP {
            let last = group.back().expect("a batch");
            if last.journals().is_none() {
                return;
            }
            *next = match events.try_recv() {
                Ok(batch) if batch.previous == last.revision && batch.journals().is_some() => {
                    group.push_back(batch);
                    continue;
                }
                Ok(batch) => Some(Ok(batch)),
                Err(broadcast::error::TryRecvError::Empty) => None,
                Err(broadcast::error::TryRecvError::Lagged(n)) => {
                    Some(Err(broadcast::error::RecvError::Lagged(n)))
                }
                Err(broadcast::error::TryRecvError::Closed) => {
                    Some(Err(broadcast::error::RecvError::Closed))
                }
            };
            return;
        }
    }

    async fn receive(
        &mut self,
        received: Result<Arc<Batch>, broadcast::error::RecvError>,
    ) -> Result<(), Status> {
        match received {
            Ok(batch) => self.deliver(vec![batch]).await,
            // The next batch starts after a gap. Watchers before it read storage.
            Err(broadcast::error::RecvError::Lagged(_)) => Ok(()),
            Err(broadcast::error::RecvError::Closed) => Err(unavailable()),
        }
    }

    /// Consume the batches that the node has already published.
    async fn drain(&mut self, events: &mut broadcast::Receiver<Arc<Batch>>) -> Result<(), Status> {
        // Through the revision published before the request: later writes go through the loop,
        // so they cannot keep the request waiting. A lag report advances nothing, so the drain
        // goes on to the batches after the gap.
        let boundary = self.state.borrow().view.revision;
        self.finish_carry().await?;
        if let Some(received) = self.next.take() {
            self.receive_queued(received, events).await?;
            self.finish_carry().await?;
        }
        while self.position < boundary {
            let received = match events.try_recv() {
                Ok(batch) => Ok(batch),
                Err(broadcast::error::TryRecvError::Empty) => return Ok(()),
                Err(broadcast::error::TryRecvError::Lagged(n)) => {
                    Err(broadcast::error::RecvError::Lagged(n))
                }
                Err(broadcast::error::TryRecvError::Closed) => {
                    Err(broadcast::error::RecvError::Closed)
                }
            };
            self.receive_queued(received, events).await?;
            self.finish_carry().await?;
            if let Some(received) = self.next.take() {
                self.receive_queued(received, events).await?;
                self.finish_carry().await?;
            }
        }
        Ok(())
    }

    /// Read one journal page from the newest pinned view.
    /// `None` serves unsynced watchers. `Some(goal)` serves every watcher at or below `goal`.
    /// Returns true while those watchers still need more pages.
    async fn catch_up(&mut self, through: Option<i64>) -> Result<bool, Status> {
        // A carried group plans each chunk once. Catch-up must not move a watcher into a chunk
        // that a turn already passed, so it waits for the group's end.
        if through.is_none() && self.carry.is_some() {
            return Ok(true);
        }
        let more = self.catch_up_page(through).await;
        self.unpin();
        more
    }

    async fn catch_up_page(&mut self, through: Option<i64>) -> Result<bool, Status> {
        let state = self.current(through.is_none())?;
        let view = state.view.clone();
        let limit = through.map_or(view.revision, |t| t.min(view.revision));
        let bound = match through {
            Some(_) => limit,
            None => self.position.min(limit),
        };
        // A progress request can serve revisions that the feed has not delivered yet.
        // The following watchers then need them too, so they store their start revision.
        if bound > self.position {
            self.pin_all();
        }
        let mut compacted = vec![];
        let mut pending = vec![];
        // Following watchers start after `position`, which is now at least `bound`.
        for &id in &self.pinned {
            let start = self.watchers[&id].start.expect("pinned start");
            if start > bound {
                continue;
            }
            if start < view.compact_revision {
                compacted.push(id);
            } else {
                pending.push((id, start));
            }
        }
        if !compacted.is_empty() {
            // Build the cancellations, release the view, then send. The next page takes a new
            // view for the other watchers.
            let mut responses = vec![];
            for id in compacted {
                self.remove(id);
                responses.push(WatchResponse {
                    header: state.header(view.revision),
                    watch_id: id,
                    canceled: true,
                    compact_revision: view.compact_revision,
                    ..Default::default()
                });
            }
            drop((state, view));
            for response in responses {
                send(&self.tx, response).await?;
            }
            return Ok(true);
        }
        let Some(from) = pending.iter().map(|&(_, start)| start).min() else {
            return Ok(false);
        };
        let credentials = self.credentials();
        for (id, _) in &pending {
            permit(&view.auth, &credentials, &self.watchers[id].request)?;
        }
        // Each page is one read with its own pin deadline. An expired page resumes on a new
        // view after the last revision that each watcher received. A failed page delivers
        // nothing, so the watchers resume at their own starts and skip no revision.
        let reads = view.read_state();
        let (rows, covered) = match crate::watch::scan(&reads, from, limit, PAGE_REVISIONS).await {
            Ok(page) => page,
            Err(error) => {
                let status = error.status();
                if !retryable(&status) {
                    return Err(status);
                }
                drop((reads, view, state));
                self.storage_stopped();
                return Ok(true);
            }
        };
        // The scan used part of the pin. The responses read prev_kv history on a fresh view
        // with its own deadline, so a page that read its journals always delivers some of them.
        // Journal and history rows at these revisions do not change. The fresh view's compact
        // revision decides whether an event keeps its prev_kv, as etcd does.
        drop((reads, view, state));
        #[cfg(test)]
        if let Some(hook) = self.after_scan.take() {
            hook();
        }
        let state = self.current(through.is_none())?;
        // A compaction between the scan and this view can remove the history of a pending
        // watcher. The next page then cancels that watcher with the compact revision, as etcd
        // does, and serves the others. No history read runs below the compact revision.
        if pending
            .iter()
            .any(|&(_, start)| start < state.view.compact_revision)
        {
            return Ok(true);
        }
        let reads = state.view.read_state();
        // Read every response of the page on the view first. Each watcher gets one response
        // with its events of the page.
        let mut ids = vec![];
        let mut prepared = Prepare::default();
        let mut stopped = None;
        let mut storage = false;
        'rows: for (revision, journal) in &rows {
            self.candidates(journal, &mut ids);
            let mut sent = vec![];
            for id in &ids {
                // Starts do not change in this loop. A pending watcher has `start <= bound` and
                // is not compacted, so this condition selects the pending watchers.
                let watcher = &self.watchers[id];
                let start = watcher.start.unwrap_or(i64::MAX);
                if start <= bound && start <= *revision {
                    let response =
                        prepare(&state, &reads, &credentials, watcher, *revision, journal).await;
                    match response {
                        Ok(Some(response)) => {
                            // A full batch stops before this response, and the watcher resumes
                            // at this revision on a new view. The first response always fits,
                            // so the watchers make progress.
                            if prepared.add(*id, response).is_err() {
                                stopped = Some((*revision, sent));
                                break 'rows;
                            }
                            sent.push(*id);
                        }
                        Ok(None) => sent.push(*id),
                        Err(status) if retryable(&status) => {
                            storage = true;
                            stopped = Some((*revision, sent));
                            break 'rows;
                        }
                        Err(status) => return Err(status),
                    }
                }
            }
        }
        // Release the view before any send. A slow client cannot hold the pin.
        drop((reads, rows, state));
        if storage {
            #[cfg(test)]
            if !prepared.is_empty() {
                let mut stops = PARTIAL_PAGE_STOPS.lock().unwrap();
                stops.extend(
                    pending
                        .iter()
                        .map(|(id, _)| self.watchers[id].request.key.clone()),
                );
            }
            self.storage_stopped();
        } else {
            self.storage_stops = 0;
        }
        for (id, response) in prepared.finish() {
            let watcher = self.watchers.get_mut(&id).expect("prepared watcher");
            send_prepared(&self.tx, &self.meters, watcher, response).await?;
        }
        if let Some((revision, sent)) = stopped {
            // Watchers that received this revision resume after it. The others resume at it.
            for (id, _) in &pending {
                let watcher = self.watchers.get_mut(id).expect("pending watcher");
                let start = watcher.start.as_mut().expect("pending start");
                // `sent` is in ID order.
                let resume = if sent.binary_search(id).is_ok() {
                    revision + 1
                } else {
                    revision
                };
                *start = (*start).max(resume);
            }
            return Ok(true);
        }
        for (id, _) in &pending {
            let watcher = self.watchers.get_mut(id).expect("pending watcher");
            let start = watcher.start.as_mut().expect("pending start");
            *start = (*start).max(covered + 1);
        }
        Ok(covered < limit)
    }

    /// Run storage catch-up, the waiting progress requests, and the requests behind them to
    /// their end, as the stream loop does.
    #[cfg(test)]
    async fn settle(&mut self) -> Result<(), Status> {
        loop {
            match self.next_waiting() {
                Some(Waiting::Create(create)) => {
                    self.acknowledge(create).await?;
                    continue;
                }
                Some(Waiting::Progress) => {
                    self.progress()?;
                    continue;
                }
                None => {}
            }
            if !self.unsynced() && self.progress.is_none() {
                return Ok(());
            }
            tokio::time::sleep_until(self.retry_at).await;
            match self.progress.is_none() {
                true => self.catch_up(None).await.map(drop)?,
                false => self.progress_page().await?,
            }
        }
    }

    /// Take a create request as the stream loop does: create it at once, or queue it.
    #[cfg(test)]
    async fn request_create(&mut self, request: WatchCreateRequest) -> Result<(), Status> {
        match self.hold_create(request)? {
            Some(create) => self.acknowledge(create).await,
            None => Ok(()),
        }
    }

    /// Take a progress request as the stream loop does: serve it at once, or queue it.
    #[cfg(test)]
    fn request_progress(&mut self) -> Result<(), Status> {
        match self.hold_progress() {
            true => Ok(()),
            false => self.progress(),
        }
    }

    /// Decide a create request against the stream as the request finds it: its range, a
    /// duplicate ID, and an ID for a request without one. As in etcd, a stream has no watcher
    /// limit. A create that waits keeps this decision, also when a later Cancel ends the watcher
    /// with its ID.
    fn decide(&mut self, mut request: WatchCreateRequest) -> Create {
        if request.key.is_empty() {
            request.key = vec![0];
        }
        let taken = |id: i64| self.watchers.contains_key(&id) || self.held_ids.contains(&id);
        let reason = if !request.range_end.is_empty()
            && request.range_end != [0]
            && request.key >= request.range_end
        {
            "mvcc: watcher range is empty"
        } else if request.watch_id != 0 && taken(request.watch_id) {
            "mvcc: duplicate watch ID provided on the WatchStream"
        } else {
            ""
        };
        if reason.is_empty() && request.watch_id == 0 {
            while taken(self.next_id) {
                self.next_id += 1;
            }
            request.watch_id = self.next_id;
            self.next_id += 1;
        }
        if reason.is_empty() {
            self.held_ids.insert(request.watch_id);
        }
        self.waiting_bytes += request.encoded_len();
        Create { request, reason }
    }

    /// Forget a decided create that leaves the queue or its barrier.
    fn release(&mut self, create: &Create) {
        if create.reason.is_empty() {
            self.held_ids.remove(&create.request.watch_id);
        }
        self.waiting_bytes -= create.request.encoded_len();
    }

    /// Return true while a request must wait: a progress reply or an apply barrier waits, or
    /// earlier requests wait.
    fn held(&self) -> bool {
        self.progress.is_some() || !self.waiting.is_empty() || !self.barrier.is_empty()
    }

    /// Decide a create, and return it when it can run now. Otherwise queue it behind a waiting
    /// progress reply or apply barrier. The client applies a stream-wide progress reply to each
    /// watch that it knows. So no watch can be acknowledged before an earlier progress reply,
    /// which may be older than its start. A full queue ends the stream with a retryable error.
    #[allow(clippy::result_large_err)]
    fn hold_create(&mut self, request: WatchCreateRequest) -> Result<Option<Create>, Status> {
        let create = self.decide(request);
        if !self.held() {
            return Ok(Some(create));
        }
        if self.waiting_creates + self.barrier.len() >= MAX_WAITING_CREATES
            || self.waiting_bytes > MAX_WAITING_CREATE_BYTES
        {
            return Err(Status::unavailable(
                "etcdserver: too many watch creates wait; retry",
            ));
        }
        self.waiting.push_back(Waiting::Create(create));
        self.waiting_creates += 1;
        Ok(None)
    }

    /// Queue a progress request behind a waiting progress reply or apply barrier, and return
    /// true. Return false when it can run now. A request right behind another waiting request
    /// folds into it: its goal is the revision when it runs.
    fn hold_progress(&mut self) -> bool {
        if !self.held() {
            return false;
        }
        if !matches!(self.waiting.back(), Some(Waiting::Progress)) {
            self.waiting.push_back(Waiting::Progress);
        }
        true
    }

    /// Remove the waiting create at `at`. Two progress requests that it kept apart fold into
    /// one, as in `hold_progress`, so the queue keeps its bound.
    fn unqueue(&mut self, at: usize) -> bool {
        let Some(waiting) = self.waiting.remove(at) else {
            return false;
        };
        if let Waiting::Create(create) = waiting {
            self.waiting_creates -= 1;
            self.release(&create);
        }
        let progress = |waiting: Option<&Waiting>| matches!(waiting, Some(Waiting::Progress));
        if at > 0 && progress(self.waiting.get(at - 1)) && progress(self.waiting.get(at)) {
            self.waiting.remove(at);
        }
        true
    }

    /// The next waiting request, once no progress reply waits.
    fn next_waiting(&mut self) -> Option<Waiting> {
        if self.progress.is_some() {
            return None;
        }
        let next = self.waiting.pop_front();
        if let Some(Waiting::Create(_)) = next {
            self.waiting_creates -= 1;
        }
        next
    }

    /// Move the creates at the front of the queue behind `first` into `barrier`, once no
    /// progress reply waits. A progress request ends the batch: its reply follows them.
    fn batch_creates(&mut self, first: Create) {
        debug_assert!(self.barrier.is_empty() && self.progress.is_none());
        self.barrier.push(first);
        while let Some(Waiting::Create(_)) = self.waiting.front() {
            let Some(Waiting::Create(create)) = self.waiting.pop_front() else {
                unreachable!();
            };
            self.waiting_creates -= 1;
            self.barrier.push(create);
        }
    }

    /// Send automatic progress and recheck expiring tokens.
    async fn check(&mut self) -> Result<(), Status> {
        let state = self.current(true)?;
        self.check_all(&state)?;
        let header = state.header(self.position);
        // Release the state before any send. A slow client cannot hold the view.
        drop(state);
        // A carried group may have sent a watcher events above `position`. A progress reply at
        // `position` would then move the client's resume revision back, so none goes out until
        // the group ends.
        if self.carry.is_some() {
            return Ok(());
        }
        let next = self.position + 1;
        let due: Vec<_> = self
            .watchers
            .iter()
            .filter(|(_, watcher)| {
                watcher.request.progress_notify
                    && watcher.start.unwrap_or(next) == next
                    && watcher.progress.elapsed() >= self.progress_interval
            })
            .map(|(&id, _)| id)
            .collect();
        for id in due {
            let watcher = self.watchers.get_mut(&id).expect("due watcher");
            send(
                &self.tx,
                WatchResponse {
                    header,
                    watch_id: watcher.request.watch_id,
                    ..Default::default()
                },
            )
            .await?;
            watcher.progress = tokio::time::Instant::now();
        }
        Ok(())
    }

    /// Decide a create and reply to it at once, for tests that drive no progress request.
    #[cfg(test)]
    async fn create(&mut self, request: WatchCreateRequest) -> Result<(), Status> {
        let create = self.decide(request);
        self.acknowledge(create).await
    }

    /// Reply to a decided create, and add its watcher. See `Stream::decide`.
    async fn acknowledge(&mut self, create: Create) -> Result<(), Status> {
        self.release(&create);
        let Create {
            mut request,
            reason,
        } = create;
        let state = self.current(false)?;
        state
            .view
            .auth
            .authenticated(&self.credentials())
            .map_err(|e| e.status())?;
        // A create runs only when no progress request waits, so the stream follows the feed.
        let created = self.position;
        let header = state.header(created);
        let auth = state.view.auth.clone();
        // Release the state before the send. The Auth store does not pin the view.
        drop(state);
        send(
            &self.tx,
            WatchResponse {
                header,
                watch_id: if reason.is_empty() {
                    request.watch_id
                } else {
                    -1
                },
                created: true,
                canceled: !reason.is_empty(),
                cancel_reason: reason.into(),
                ..Default::default()
            },
        )
        .await?;
        if !reason.is_empty() {
            return Ok(());
        }
        let requested = request.start_revision;
        if request.start_revision <= 0 {
            request.start_revision = created + 1;
        }
        permit(&auth, &self.credentials(), &request)?;
        let watcher = Watcher {
            _active: self
                .meters
                .as_ref()
                .map(|m| crate::metrics::Active::new(&m.watchers)),
            start: None,
            request,
            requested,
            progress: tokio::time::Instant::now(),
        };
        // A historical watcher is unsynced. The stream loop reads its pages one at a time.
        let start = watcher.request.start_revision;
        self.insert(watcher, start);
        Ok(())
    }

    async fn cancel(&mut self, id: i64) -> Result<(), Status> {
        // A Cancel takes effect when it arrives, also while a progress reply waits, and its
        // reply goes out at once. A client matches a cancel reply by its ID. The live watcher
        // with the ID goes first. Otherwise a waiting create that took the ID ends.
        let held = |create: &Create| create.reason.is_empty() && create.request.watch_id == id;
        if !self.watchers.contains_key(&id) && self.held_ids.contains(&id) {
            // A create is acknowledged only for valid credentials, and so is its Cancel.
            self.current(false)?
                .view
                .auth
                .authenticated(&self.credentials())
                .map_err(|e| e.status())?;
        }
        let canceled = match self.watchers.contains_key(&id) {
            true => self.remove(id).is_some(),
            false => match self.barrier.iter().position(held) {
                Some(at) => {
                    let create = self.barrier.remove(at);
                    self.release(&create);
                    true
                }
                None => {
                    let queued = self.waiting.iter().position(
                        |waiting| matches!(waiting, Waiting::Create(create) if held(create)),
                    );
                    queued.is_some_and(|at| self.unqueue(at))
                }
            },
        };
        if canceled {
            // A carried group may have sent this watcher events above `position`; the header
            // covers them.
            let revision = self
                .carry
                .as_ref()
                .map_or(self.position, |carry| self.position.max(carry.last));
            let header = self.current(false)?.header(revision);
            send(
                &self.tx,
                WatchResponse {
                    header,
                    watch_id: id,
                    canceled: true,
                    ..Default::default()
                },
            )
            .await?;
        }
        Ok(())
    }

    /// Report progress after all events through the current applied revision.
    ///
    /// etcd drops a progress request when a watcher of the stream asked for a start after the
    /// current revision, so this does too. A watcher whose events exist but whose catch-up
    /// waits on a failing store does not drop it. The reply then follows those events, unlike
    /// etcd, which drops such a request too.
    ///
    /// The stream loop reads the pages of the request one at a time. So a failing store does
    /// not keep the loop from a Cancel or a closed client. The goal stays fixed until the reply.
    /// Later requests wait in request order. See `Stream::hold_progress`.
    fn progress(&mut self) -> Result<(), Status> {
        debug_assert!(self.progress.is_none(), "a progress reply waits");
        let goal = self.current(false)?.view.revision;
        if self
            .watchers
            .values()
            .any(|watcher| watcher.requested > goal)
        {
            return Ok(());
        }
        self.progress = Some(goal);
        Ok(())
    }

    /// Read one page for the served progress request. Answer it once the watchers have every
    /// event through its goal. No watcher is created while it waits. See `Stream::hold_create`.
    async fn progress_page(&mut self) -> Result<(), Status> {
        let Some(goal) = self.progress else {
            return Ok(());
        };
        if self.catch_up(Some(goal)).await? {
            return Ok(());
        }
        self.progress = None;
        let header = self.current(false)?.header(goal);
        let watchers: Vec<_> = self
            .watchers
            .values()
            .map(|watcher| self.start(watcher))
            .collect();
        if !watchers.is_empty() && watchers.iter().all(|start| *start <= goal + 1) {
            send(
                &self.tx,
                WatchResponse {
                    header,
                    watch_id: -1,
                    ..Default::default()
                },
            )
            .await?;
        }
        Ok(())
    }
}

#[allow(clippy::result_large_err)]
fn permit(
    auth: &crate::auth::Store,
    credentials: &crate::auth::Credentials,
    request: &WatchCreateRequest,
) -> Result<(), Status> {
    auth.range(credentials, &request.key, &request.range_end, false)
        .map_err(|e| e.status())
}

/// The bytes of the responses that one page or batch holds before it sends them. A full batch
/// sends what it has and resumes each watcher on a new view.
#[cfg(not(test))]
const PREPARED_BYTES: usize = 4 << 20;
#[cfg(test)]
pub(crate) const PREPARED_BYTES: usize = 256 << 10;

/// The largest prepared batch with more than one response, for tests. One response that is
/// larger than the budget is sent alone.
#[cfg(test)]
pub(crate) static LARGEST_BATCH: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

/// Tests: the keys of the watchers whose page a storage read stopped after some of its
/// responses were prepared, as when a page outlives its pin.
#[cfg(test)]
pub(crate) static PARTIAL_PAGE_STOPS: std::sync::Mutex<Vec<Vec<u8>>> =
    std::sync::Mutex::new(Vec::new());

fn record_batch(_bytes: usize, _responses: usize) {
    #[cfg(test)]
    if _responses > 1 {
        LARGEST_BATCH.fetch_max(_bytes, std::sync::atomic::Ordering::Relaxed);
    }
}

/// A group of feed batches whose delivery goes on across turns of the stream loop.
struct Carry {
    group: Vec<Arc<Batch>>,
    previous: i64,
    last: i64,
    cursor: Cursor,
    /// Watchers that a storage error stopped, and the revision where each resumes. A stopped
    /// watcher takes no later row of the group; the other watchers go on.
    stopped: HashMap<i64, i64>,
    /// `(row, key)` of the stored previous values that a failed `prev_kv` read may have
    /// needed. A later watcher that needs one stops there without the same read again.
    failed: HashSet<(usize, Vec<u8>)>,
    storage: bool,
}

/// Where the next turn of a carried group starts.
struct Cursor {
    /// The first row of the current chunk.
    first: usize,
    /// The end row of the current chunk, once a turn planned it.
    end: Option<usize>,
    /// The first `(watcher, row)` plan entry that no turn delivered yet.
    at: (i64, usize),
}

/// Return true when watch `request` takes `event`, by key range and event type, as
/// `watch::select` decides.
fn takes(request: &WatchCreateRequest, event: &crate::proto::mvccpb::Event) -> bool {
    event
        .kv
        .as_ref()
        .is_some_and(|kv| crate::mvcc::contains(&kv.key, &request.key, &request.range_end))
        && !request.filters.contains(&event.r#type)
}

/// One response that a page or a batch read on its view. The send runs after the view is gone.
struct Prepared {
    response: WatchResponse,
    events: usize,
}

impl Prepared {
    /// Add the events of a later revision. The header names the newest revision.
    fn append(&mut self, later: Prepared) {
        self.events += later.events;
        self.response.events.extend(later.response.events);
        self.response.header = later.response.header;
    }
}

/// Feed batches that one delivery takes from the queue of a stream. A stream that falls behind
/// then sends one response per watcher for the group, not one per revision.
const MAX_GROUP: usize = 64;

/// Response bytes that one turn of a group delivery sends before the stream loop serves its
/// other work: four times the byte budget.
const MAX_DELIVER_BYTES: usize = 4 * PREPARED_BYTES;

/// The estimated bytes up to which one response takes the events of later revisions. The
/// output channel holds 32 responses, so it keeps about 4 MiB, as with one response per revision
/// of up to 128 KiB. A single revision may exceed it, as before.
const MERGE_BYTES: usize = 128 << 10;

/// Plan entries, one per watcher and row whose events can match, that one chunk of a group
/// holds. A chunk ends after the row that reaches it. Tests use a small value, so groups go in
/// several chunks.
#[cfg(not(test))]
const MAX_PLAN: usize = 1 << 16;
#[cfg(test)]
const MAX_PLAN: usize = 16;

/// The responses of one page or batch, one per watcher, in the order of their first event.
#[derive(Default)]
struct Prepare {
    responses: Vec<(i64, Prepared)>,
    /// The index in `responses` of each watcher's latest response, and its estimated bytes.
    slots: HashMap<i64, (usize, usize)>,
    /// The estimated bytes of `responses`.
    bytes: usize,
}

impl Prepare {
    /// Add the response of watcher `id`, or of a later revision of it. Return the response when
    /// it does not fit in the byte budget. The first response always fits.
    fn add(&mut self, id: i64, prepared: Prepared) -> Result<(), Prepared> {
        let size = prepared.response.encoded_len();
        if !self.responses.is_empty() && self.bytes + size > PREPARED_BYTES {
            return Err(prepared);
        }
        self.bytes += size;
        match self.slots.get_mut(&id) {
            Some((at, merged)) if *merged + size <= MERGE_BYTES => {
                *merged += size;
                self.responses[*at].1.append(prepared);
            }
            _ => {
                self.slots.insert(id, (self.responses.len(), size));
                self.responses.push((id, prepared));
            }
        }
        Ok(())
    }

    #[cfg(test)]
    fn is_empty(&self) -> bool {
        self.responses.is_empty()
    }

    /// Add the response of a watcher that has no response yet. Return it when it does not fit
    /// in the byte budget. The first response always fits.
    fn push(&mut self, id: i64, prepared: Prepared) -> Result<(), Prepared> {
        let size = prepared.response.encoded_len();
        if !self.responses.is_empty() && self.bytes + size > PREPARED_BYTES {
            return Err(prepared);
        }
        self.bytes += size;
        self.responses.push((id, prepared));
        Ok(())
    }

    fn finish(self) -> Vec<(i64, Prepared)> {
        record_batch(self.bytes, self.responses.len());
        self.responses
    }
}

/// Read the events of one revision for one watcher. `None` means that no event matches.
async fn prepare(
    state: &FeedState,
    reads: &crate::state::view::StateView,
    credentials: &crate::auth::Credentials,
    watcher: &Watcher,
    revision: i64,
    journal: &crate::proto::state::Journal,
) -> Result<Option<Prepared>, Status> {
    let events = crate::watch::select(
        reads,
        &watcher.request,
        revision,
        state.view.compact_revision,
        journal,
    )
    .await
    .map_err(crate::mvcc::KvError::status)?;
    if events.is_empty() {
        return Ok(None);
    }
    permit(&state.view.auth, credentials, &watcher.request)?;
    Ok(Some(Prepared {
        events: events.len(),
        response: WatchResponse {
            header: state.header(revision),
            watch_id: watcher.request.watch_id,
            events,
            ..Default::default()
        },
    }))
}

async fn send_prepared(
    tx: &Output,
    meters: &Option<Arc<crate::metrics::WatchMeters>>,
    watcher: &mut Watcher,
    prepared: Prepared,
) -> Result<(), Status> {
    send_events(tx, prepared.response, watcher.request.fragment).await?;
    if let Some(metrics) = meters {
        metrics.events.inc_by(prepared.events as u64);
    }
    watcher.progress = tokio::time::Instant::now();
    Ok(())
}

/// Keys of the creates that the server read and that wait for the apply barrier.
#[cfg(test)]
static WAITING_CREATES: std::sync::Mutex<Vec<Vec<u8>>> = std::sync::Mutex::new(Vec::new());

impl Service {
    /// Wait until this member applied every Put that it already answered. Its batches are
    /// then on the feed.
    async fn apply_barrier(&self) -> Result<(), Status> {
        let (response, applied) = oneshot::channel();
        self.events
            .send(Event::WatchBarrier(response))
            .await
            .map_err(|_| unavailable())?;
        applied.await.map_err(|_| unavailable())
    }

    async fn watch_stream(
        &self,
        input: tonic::Streaming<WatchRequest>,
        tx: &Output,
        require_leader: bool,
        credentials: crate::auth::Credentials,
        meters: Option<Arc<crate::metrics::WatchMeters>>,
    ) -> Result<(), Status> {
        let _stream = meters
            .as_ref()
            .map(|m| crate::metrics::Active::new(&m.streams));
        let (subscribe, receiver) = oneshot::channel();
        self.events
            .send(Event::SubscribeWatch(subscribe))
            .await
            .map_err(|_| unavailable())?;
        let crate::watch::Subscription {
            mut events,
            state: mut changes,
        } = receiver.await.map_err(|_| unavailable())?;
        let mut stream = Stream::new(
            tx.clone(),
            require_leader,
            credentials,
            meters,
            changes.clone(),
            self.watch_progress_interval,
        );
        // Automatic progress uses the configured interval. Token expiry needs at least 1 s.
        let mut checks = tokio::time::interval(self.watch_progress_interval.min(CHECK_INTERVAL));
        checks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        // Creates wait here for the apply barrier, including a slot in the node queue. The
        // stream keeps serving its watchers, leader loss and checks, and keeps reading requests,
        // so a client's pipeline does not wait in the HTTP/2 buffers. Creates and progress
        // requests that arrive while a barrier or a progress reply waits queue in
        // `Stream::waiting`, and run in request order after it. A Cancel takes effect at once.
        // The creates at the front of the queue share the next barrier: each of them arrived
        // before it started.
        type Barrier<'a> =
            std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), Status>> + Send + 'a>>;
        let mut pending: Option<Barrier<'_>> = None;
        // After the client closes its side, the stream answers every request that it read and
        // keeps delivering events, as etcd does, until the client stops reading.
        let mut closed = false;
        let (mut requests, _reader) = read_ahead(input);
        loop {
            while pending.is_none() {
                match stream.next_waiting() {
                    Some(Waiting::Create(create)) => {
                        stream.batch_creates(create);
                        #[cfg(test)]
                        WAITING_CREATES
                            .lock()
                            .unwrap()
                            .extend(stream.barrier.iter().map(|c| c.request.key.clone()));
                        pending = Some(Box::pin(self.apply_barrier()));
                    }
                    Some(Waiting::Progress) => {
                        stream.drain(&mut events).await?;
                        stream.progress()?;
                    }
                    None => break,
                }
            }
            let unsynced = stream.unsynced();
            let waiting = pending.is_some();
            if waiting || !stream.waiting.is_empty() {
                // The create fails without a leader. The stream may have no watcher yet.
                stream.current(false)?;
            }
            // A waiting progress request holds the feed, so no later event goes before its
            // answer. Requests then observe no new batch either.
            let progress = stream.progress.is_some();
            let feeding = stream.carry.is_some() || stream.next.is_some();
            tokio::select! {
                _ = tx.closed() => return Ok(()),
                received = events.recv(), if !progress && !feeding => {
                    stream.receive_queued(received, &mut events).await?;
                }
                // A carried group goes on, one turn at a time, between the other work.
                _ = std::future::ready(()), if !progress && feeding => {
                    stream.carry_on(&mut events).await?;
                }
                changed = changes.changed() => {
                    changed.map_err(|_| unavailable())?;
                    stream.state_changed()?;
                }
                _ = checks.tick() => stream.check().await?,
                _ = tokio::time::sleep_until(stream.retry_at), if progress => {
                    stream.progress_page().await?;
                }
                _ = tokio::time::sleep_until(stream.retry_at), if unsynced && !progress && stream.carry.is_none() => {
                    stream.catch_up(None).await?;
                }
                applied = async { pending.as_mut().expect("waiting").as_mut().await }, if waiting => {
                    applied?;
                    pending = None;
                    // The creates observe every batch through the Puts replied before they
                    // arrived. No progress request runs, because one that arrived after them
                    // waits in the queue.
                    stream.drain(&mut events).await?;
                    for create in std::mem::take(&mut stream.barrier) {
                        stream.acknowledge(create).await?;
                    }
                }
                received = requests.recv(), if !closed => {
                    let Some((message, _budget)) = received else {
                        closed = true;
                        continue;
                    };
                    let Some(message) = message? else {
                        closed = true;
                        continue;
                    };
                    // Requests observe all batches that the node published before them.
                    match message.request_union {
                        Some(RequestUnion::CreateRequest(request)) => {
                            if let Some(create) = stream.hold_create(request)? {
                                stream.batch_creates(create);
                                #[cfg(test)]
                                WAITING_CREATES
                                    .lock()
                                    .unwrap()
                                    .extend(stream.barrier.iter().map(|c| c.request.key.clone()));
                                pending = Some(Box::pin(self.apply_barrier()));
                            }
                        }
                        Some(RequestUnion::CancelRequest(request)) => {
                            // A Cancel needs no drain: it ends the watcher, and a carried group
                            // skips a watcher that is gone.
                            stream.cancel(request.watch_id).await?;
                            // A Cancel of the last create of a batch ends its barrier, so the
                            // requests behind it do not wait for an unused barrier.
                            if stream.barrier.is_empty() {
                                pending = None;
                            }
                        }
                        Some(RequestUnion::ProgressRequest(_)) => {
                            if !stream.hold_progress() {
                                stream.drain(&mut events).await?;
                                stream.progress()?
                            }
                        }
                        None => continue,
                    }
                }
            }
        }
    }
}

/// Bytes that the reader of a stream holds before the stream loop takes them: each request's
/// encoded size plus the size of its queue entry.
const READ_AHEAD_BYTES: usize = 1 << 20;

type ReadAhead = (
    Result<Option<WatchRequest>, Status>,
    Option<tokio::sync::OwnedSemaphorePermit>,
);

/// Aborts the request reader of a stream when the stream ends.
struct Reader(tokio::task::JoinHandle<()>);

impl Drop for Reader {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Read the requests of a stream as they arrive, in order, also while the stream loop sends
/// replies or waits for a barrier. So a client's pipeline does not wait in the HTTP/2 receive
/// buffers, where h2 would close the connection. At most `READ_AHEAD_BYTES` of requests wait
/// for the loop, plus one; then the reader stops reading. Each request carries its share of the
/// budget until the loop drops it.
fn read_ahead<S>(mut input: S) -> (mpsc::UnboundedReceiver<ReadAhead>, Reader)
where
    S: tokio_stream::Stream<Item = Result<WatchRequest, Status>> + Send + Unpin + 'static,
{
    use tokio_stream::StreamExt;
    let budget = Arc::new(tokio::sync::Semaphore::new(READ_AHEAD_BYTES));
    let (requests, received) = mpsc::unbounded_channel();
    let task = tokio::spawn(async move {
        loop {
            let message = input.next().await.transpose();
            let permit = match &message {
                Ok(Some(request)) => {
                    let size = std::mem::size_of::<ReadAhead>() + request.encoded_len();
                    let size = size.min(READ_AHEAD_BYTES) as u32;
                    match budget.clone().acquire_many_owned(size).await {
                        Ok(permit) => Some(permit),
                        Err(_) => return,
                    }
                }
                _ => None,
            };
            let end = !matches!(message, Ok(Some(_)));
            if requests.send((message, permit)).is_err() || end {
                return;
            }
        }
    });
    (received, Reader(task))
}

async fn send(tx: &Output, response: WatchResponse) -> Result<(), Status> {
    if !response.events.is_empty() {
        crate::failpoint::hit("watch-before-send");
    }
    tx.send(Ok(response))
        .await
        .map_err(|_| Status::cancelled("watch stream closed"))
}

async fn send_events(
    tx: &Output,
    mut response: WatchResponse,
    fragment: bool,
) -> Result<(), Status> {
    if !fragment || response.encoded_len() <= 1024 * 1024 {
        return send(tx, response).await;
    }
    let events = std::mem::take(&mut response.events);
    // The size of the fragment that `response` holds, kept as events enter it.
    let base = response.encoded_len();
    let mut size = base;
    for event in events {
        // `events` is field 11 of WatchResponse: a one-byte tag and a length prefix.
        let added = prost::encoding::message::encoded_len(11, &event);
        if !response.events.is_empty() && size + added > 1024 * 1024 {
            response.fragment = true;
            send(tx, response.clone()).await?;
            response.events.clear();
            size = base;
        }
        size += added;
        response.events.push(event);
    }
    response.fragment = false;
    send(tx, response).await
}

#[tonic::async_trait]
impl Watch for Service {
    type WatchStream = ReceiverStream<Result<WatchResponse, Status>>;
    async fn watch(
        &self,
        request: Request<tonic::Streaming<WatchRequest>>,
    ) -> Result<Response<Self::WatchStream>, Status> {
        let meters = request
            .extensions()
            .get::<Arc<crate::metrics::WatchMeters>>()
            .cloned();
        let credentials = credentials(&request);
        let require_leader = request.metadata().contains_key("hasleader");
        let service = self.clone();
        let (tx, rx) = mpsc::channel(32);
        tokio::spawn(async move {
            if let Err(error) = service
                .watch_stream(
                    request.into_inner(),
                    &tx,
                    require_leader,
                    credentials,
                    meters,
                )
                .await
            {
                let _ = tx.send(Err(error)).await;
            }
        });
        Ok(Response::new(ReceiverStream::new(rx)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::state::StateMachine;

    struct Fixture {
        _dir: tempfile::TempDir,
        state: StateMachine,
        feed: Arc<watch::Sender<FeedState>>,
        output: mpsc::Receiver<Result<WatchResponse, Status>>,
        stream: Stream,
    }

    fn feed_state(state: &StateMachine) -> FeedState {
        FeedState {
            view: state.read_view(),
            header: ResponseHeader {
                member_id: 9,
                ..Default::default()
            },
            leader: 1,
        }
    }

    impl Fixture {
        async fn new() -> Self {
            let dir = tempfile::tempdir().unwrap();
            let mut state = StateMachine::open_test(dir.path()).await.unwrap();
            state.watch_capture = Some(Default::default());
            let (feed, changes) = watch::channel(feed_state(&state));
            let feed = Arc::new(feed);
            let (tx, output) = mpsc::channel(1024);
            let stream = Stream::new(
                tx,
                false,
                Default::default(),
                None,
                changes,
                DEFAULT_WATCH_PROGRESS_INTERVAL,
            );
            Self {
                _dir: dir,
                state,
                feed,
                output,
                stream,
            }
        }

        /// Apply one request and publish its view. The caller delivers the batch.
        async fn apply(&mut self, request: Op) -> Arc<Batch> {
            let previous = self.state.revision;
            let index = self.state.applied + 1;
            self.state
                .apply_etcd(
                    index,
                    &RequestOp {
                        request: Some(request),
                    },
                )
                .await
                .unwrap()
                .result
                .unwrap();
            self.feed.send_replace(feed_state(&self.state));
            Arc::new(self.state.take_watch_batch(previous).unwrap())
        }

        async fn put(&mut self, key: &str, value: &str) -> Arc<Batch> {
            self.apply(Op::RequestPut(PutRequest {
                key: key.into(),
                value: value.into(),
                ..Default::default()
            }))
            .await
        }

        async fn delete(&mut self, key: &str) -> Arc<Batch> {
            self.apply(Op::RequestDeleteRange(DeleteRangeRequest {
                key: key.into(),
                ..Default::default()
            }))
            .await
        }

        async fn watch(&mut self, request: WatchCreateRequest) {
            self.stream.create(request).await.unwrap();
            self.stream.settle().await.unwrap();
            let created = self.output.recv().await.unwrap().unwrap();
            assert!(created.created && !created.canceled);
        }

        /// Return the sent responses. A response with events of more than one revision stays
        /// within `MERGE_BYTES`.
        fn responses(&mut self) -> Vec<WatchResponse> {
            let mut responses = vec![];
            while let Ok(response) = self.output.try_recv() {
                let response = response.unwrap();
                let revisions: BTreeSet<i64> = response
                    .events
                    .iter()
                    .map(|e| e.kv.as_ref().unwrap().mod_revision)
                    .collect();
                assert!(
                    revisions.len() <= 1 || response.encoded_len() <= MERGE_BYTES,
                    "{} bytes for {} revisions in one response",
                    response.encoded_len(),
                    revisions.len()
                );
                responses.push(response);
            }
            responses
        }

        /// Deliver `first` and the batches behind it in `receiver`, with every carried turn.
        async fn feed_all(
            &mut self,
            first: Result<Arc<Batch>, broadcast::error::RecvError>,
            receiver: &mut broadcast::Receiver<Arc<Batch>>,
        ) {
            self.stream.receive_queued(first, receiver).await.unwrap();
            while self.stream.carry.is_some() || self.stream.next.is_some() {
                self.stream.carry_on(receiver).await.unwrap();
            }
        }

        /// Return `(watch_id, revision, event type)` for every delivered event. A response can
        /// hold events of several revisions. Its header names the newest one. No watcher gets a
        /// revision before an earlier one.
        fn events(&mut self) -> Vec<(i64, i64, i32)> {
            let events = self
                .responses()
                .into_iter()
                .flat_map(|r| {
                    let header = r.header.unwrap().revision;
                    let revisions: Vec<i64> = r
                        .events
                        .iter()
                        .map(|e| e.kv.as_ref().unwrap().mod_revision)
                        .collect();
                    assert!(revisions.is_sorted(), "{revisions:?}");
                    if !r.fragment {
                        assert_eq!(revisions.last().copied().unwrap_or(header), header);
                    }
                    r.events
                        .into_iter()
                        .map(move |e| (r.watch_id, e.kv.unwrap().mod_revision, e.r#type))
                })
                .collect::<Vec<_>>();
            let mut newest: HashMap<i64, i64> = HashMap::new();
            for &(id, revision, _) in &events {
                let before = newest.insert(id, revision).unwrap_or(i64::MIN);
                assert!(
                    before <= revision,
                    "watcher {id} got {revision} after {before}"
                );
            }
            events
        }

        async fn close(self) {
            drop(self.stream);
            self.state.close().await.unwrap();
        }
    }

    fn request(id: i64, key: &str, start: i64) -> WatchCreateRequest {
        WatchCreateRequest {
            watch_id: id,
            key: key.into(),
            start_revision: start,
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn catch_up_hands_off_to_the_feed_without_gaps_or_duplicates() {
        let mut f = Fixture::new().await;
        f.put("k", "1").await;
        f.put("k", "2").await;
        // The stream subscribes at revision 3. Two later batches wait in its queue.
        f.stream = Stream::new(
            f.stream.tx.clone(),
            false,
            Default::default(),
            None,
            f.feed.subscribe(),
            DEFAULT_WATCH_PROGRESS_INTERVAL,
        );
        let queued = [f.put("k", "3").await, f.put("k", "4").await];
        f.watch(request(1, "k", 2)).await;
        for batch in &queued {
            f.stream.batch(batch).await.unwrap();
        }
        let live = f.put("k", "5").await;
        f.stream.batch(&live).await.unwrap();
        let revisions: Vec<_> = f.events().into_iter().map(|(_, r, _)| r).collect();
        assert_eq!(revisions, [2, 3, 4, 5, 6]);
        assert!(!f.stream.unsynced());
        f.close().await;
    }

    #[tokio::test]
    async fn a_stream_has_no_watcher_limit() {
        let mut f = Fixture::new().await;
        // More than the former limit of 1024 watchers per stream.
        for id in 1..=1500 {
            f.watch(request(id, &format!("k{id}"), 0)).await;
        }
        assert_eq!(f.stream.watchers.len(), 1500);
        let batch = f.put("k1500", "v").await;
        f.stream.batch(&batch).await.unwrap();
        assert_eq!(f.events(), [(1500, 2, 0)]);
        f.close().await;
    }

    #[tokio::test]
    async fn key_index_routes_events_and_followers_track_the_feed() {
        let mut f = Fixture::new().await;
        f.watch(request(1, "a", 0)).await;
        f.watch(request(2, "b", 0)).await;
        f.watch(WatchCreateRequest {
            watch_id: 3,
            key: "a".into(),
            range_end: "c".into(),
            ..Default::default()
        })
        .await;
        // Watcher 4 starts in the future, so it stores its start revision.
        f.watch(request(4, "a", 4)).await;
        assert!(
            f.stream
                .watchers
                .values()
                .filter(|w| w.start.is_none())
                .count()
                == 3
        );
        assert_eq!(f.stream.pinned.iter().copied().collect::<Vec<_>>(), [4]);
        let batch = f.put("a", "1").await;
        f.stream.batch(&batch).await.unwrap();
        let batch = f.put("b", "1").await;
        f.stream.batch(&batch).await.unwrap();
        assert_eq!(f.events(), [(1, 2, 0), (3, 2, 0), (2, 3, 0), (3, 3, 0)]);
        // The feed reached revision 3, so watcher 4 now follows it.
        assert!(f.stream.pinned.is_empty());
        f.stream.cancel(1).await.unwrap();
        assert!(f.responses()[0].canceled);
        assert_eq!(f.stream.keys[b"a".as_slice()], BTreeSet::from([4]));
        let batch = f.put("a", "2").await;
        f.stream.batch(&batch).await.unwrap();
        assert_eq!(f.events(), [(3, 4, 0), (4, 4, 0)]);
        // An incomplete batch leaves the followers at their start revision for catch-up.
        let large = "x".repeat(crate::watch::FEED_BATCH_BYTES + 1);
        let gap = f.put("b", &large).await;
        assert!(gap.journals().is_none());
        f.stream.batch(&gap).await.unwrap();
        assert_eq!(f.stream.pinned.len(), 3);
        assert!(f.stream.unsynced());
        f.stream.settle().await.unwrap();
        assert_eq!(f.events(), [(2, 5, 0), (3, 5, 0)]);
        assert!(f.stream.pinned.is_empty() && !f.stream.unsynced());
        f.close().await;
    }

    #[tokio::test]
    async fn progress_request_serves_following_watchers_before_the_feed() {
        let mut f = Fixture::new().await;
        f.watch(request(1, "k", 0)).await;
        f.watch(request(2, "other", 0)).await;
        // The view has revision 2, but the stream has not received its batch yet.
        let late = f.put("k", "1").await;
        f.stream.request_progress().unwrap();
        f.stream.settle().await.unwrap();
        let responses = f.responses();
        assert_eq!(responses.len(), 2);
        assert_eq!((responses[0].watch_id, responses[0].events.len()), (1, 1));
        assert_eq!(
            (responses[1].watch_id, responses[1].header.unwrap().revision),
            (-1, 2)
        );
        // The late batch must not deliver revision 2 again.
        f.stream.batch(&late).await.unwrap();
        assert!(f.events().is_empty());
        assert!(f.stream.pinned.is_empty());
        let next = f.put("k", "2").await;
        f.stream.batch(&next).await.unwrap();
        assert_eq!(f.events(), [(1, 3, 0)]);
        f.close().await;
    }

    #[tokio::test]
    async fn lagged_feed_falls_back_to_storage() {
        let mut f = Fixture::new().await;
        f.watch(request(1, "k", 0)).await;
        let (sender, mut receiver) = broadcast::channel(2);
        for n in 0..4 {
            let batch = f.put("k", &n.to_string()).await;
            sender.send(batch).unwrap();
        }
        let lagged = receiver.recv().await;
        assert!(matches!(
            lagged,
            Err(broadcast::error::RecvError::Lagged(2))
        ));
        f.stream.receive(lagged).await.unwrap();
        for _ in 0..2 {
            let received = receiver.recv().await;
            f.stream.receive(received).await.unwrap();
        }
        assert!(
            f.events().is_empty(),
            "a batch after a gap reached the watcher"
        );
        assert!(f.stream.unsynced());
        while f.stream.unsynced() {
            f.stream.catch_up(None).await.unwrap();
        }
        let batch = f.put("k", "after").await;
        f.stream.batch(&batch).await.unwrap();
        let revisions: Vec<_> = f.events().into_iter().map(|(_, r, _)| r).collect();
        assert_eq!(revisions, [2, 3, 4, 5, 6]);
        f.close().await;
    }

    /// Batches that already wait in the queue of a stream go out as one group: each watcher gets
    /// one response with its events of all of them. An incomplete batch ends the group, and the
    /// watchers read its revisions from storage.
    #[tokio::test]
    async fn queued_batches_share_one_response_per_watcher() {
        let mut f = Fixture::new().await;
        f.watch(request(1, "a", 0)).await;
        f.watch(WatchCreateRequest {
            watch_id: 2,
            key: "a".into(),
            range_end: "c".into(),
            ..Default::default()
        })
        .await;
        let (sender, mut receiver) = broadcast::channel(16);
        for (key, value) in [("a", "1"), ("b", "1"), ("a", "2")] {
            let batch = f.put(key, value).await;
            sender.send(batch).unwrap();
        }
        let first = receiver.recv().await;
        f.feed_all(first, &mut receiver).await;
        let responses = f.responses();
        let shape: Vec<_> = responses
            .iter()
            .map(|r| (r.watch_id, r.events.len(), r.header.unwrap().revision))
            .collect();
        assert_eq!(shape, [(1, 2, 4), (2, 3, 4)]);
        // An incomplete batch after a complete one ends the group.
        let small = f.put("a", "3").await;
        let large = "x".repeat(crate::watch::FEED_BATCH_BYTES + 1);
        let gap = f.put("b", &large).await;
        assert!(gap.journals().is_none());
        sender.send(small).unwrap();
        sender.send(gap).unwrap();
        let first = receiver.recv().await;
        f.feed_all(first, &mut receiver).await;
        assert_eq!(f.events(), [(1, 5, 0), (2, 5, 0)]);
        assert!(f.stream.unsynced());
        f.stream.settle().await.unwrap();
        assert_eq!(f.events(), [(2, 6, 0)]);
        f.close().await;
    }

    /// Queued batches whose responses fill more than the byte budget still go out from the
    /// feed: each watcher gets one response with all of its events, and the stream sends a
    /// full budget before it reads the next watchers on a new view.
    #[tokio::test]
    async fn a_full_budget_sends_and_goes_on_from_the_feed() {
        let mut f = Fixture::new().await;
        for id in 1..=4 {
            f.watch(request(id, "k", 0)).await;
        }
        let (sender, mut receiver) = broadcast::channel(16);
        // Each batch gives four responses of 40 KiB, and the three exceed the test budget.
        let large = "x".repeat(40 << 10);
        let mut revisions = vec![];
        for _ in 0..3 {
            let batch = f.put("k", &large).await;
            revisions.push(batch.revision);
            sender.send(batch).unwrap();
        }
        let first = receiver.recv().await;
        f.feed_all(first, &mut receiver).await;
        assert!(!f.stream.unsynced() && f.stream.pinned.is_empty());
        let responses = f.responses();
        assert_eq!(responses.len(), 4, "one response per watcher");
        for response in responses {
            let got: Vec<i64> = response
                .events
                .into_iter()
                .map(|event| event.kv.unwrap().mod_revision)
                .collect();
            assert_eq!(got, revisions, "watcher {}", response.watch_id);
        }
        let largest = LARGEST_BATCH.load(std::sync::atomic::Ordering::Relaxed);
        assert!(largest <= PREPARED_BYTES, "{largest} bytes in one send");
        f.close().await;
    }

    /// A group whose plan exceeds `MAX_PLAN` goes in chunks of rows. Each watcher gets every
    /// revision once, in order, and no watcher falls back to storage.
    #[tokio::test]
    async fn a_large_plan_goes_in_chunks() {
        let mut f = Fixture::new().await;
        for id in 1..=8 {
            f.watch(request(id, "k", 0)).await;
        }
        let (sender, mut receiver) = broadcast::channel(16);
        let mut revisions = vec![];
        for n in 0..4 {
            let batch = f.put("k", &n.to_string()).await;
            revisions.push(batch.revision);
            sender.send(batch).unwrap();
        }
        let first = receiver.recv().await;
        f.feed_all(first, &mut receiver).await;
        assert!(!f.stream.unsynced() && f.stream.pinned.is_empty());
        let mut seen: HashMap<i64, Vec<i64>> = HashMap::new();
        for (id, revision, _) in f.events() {
            seen.entry(id).or_default().push(revision);
        }
        for id in 1..=8 {
            assert_eq!(seen[&id], revisions, "watcher {id}");
        }
        f.close().await;
    }

    /// A turn of a group delivery sends at most `MAX_DELIVER_BYTES`. The rest of the group
    /// stays in the carry for later turns, and every watcher still gets its event from the
    /// feed, once; none falls back to storage.
    #[tokio::test]
    async fn a_turn_stops_at_its_byte_limit_and_the_carry_finishes() {
        let mut f = Fixture::new().await;
        for id in 1..=16 {
            f.watch(request(id, "k", 0)).await;
        }
        let (sender, mut receiver) = broadcast::channel(16);
        // 16 responses of 100 KiB exceed the 1 MiB that one turn sends in tests.
        let large = "x".repeat(100 << 10);
        let batch = f.put("k", &large).await;
        let revision = batch.revision;
        sender.send(batch).unwrap();
        let first = receiver.recv().await;
        f.stream.receive_queued(first, &mut receiver).await.unwrap();
        let turn = f.events();
        assert!(turn.len() < 16, "one turn sent every response");
        assert!(f.stream.carry.is_some() && !f.stream.unsynced());
        // A Cancel of a watcher that got the first turn has a header at or above its event.
        let (served, _, _) = turn[0];
        f.stream.cancel(served).await.unwrap();
        let canceled = f.responses();
        assert!(canceled[0].canceled);
        assert!(canceled[0].header.unwrap().revision >= revision);
        while f.stream.carry.is_some() {
            f.stream.carry_on(&mut receiver).await.unwrap();
            assert!(!f.stream.unsynced());
        }
        let mut ids: Vec<i64> = turn
            .into_iter()
            .chain(f.events())
            .map(|(id, r, _)| {
                assert_eq!(r, revision);
                id
            })
            .collect();
        ids.sort();
        assert_eq!(ids, (1..=16).collect::<Vec<_>>());
        f.close().await;
    }

    /// One watcher with events of many large revisions stops at the turn limit at a revision
    /// boundary, and gets the rest in later turns, each once and in order.
    #[tokio::test]
    async fn one_watcher_spans_turns_in_order() {
        let mut f = Fixture::new().await;
        f.watch(request(1, "k", 0)).await;
        let (sender, mut receiver) = broadcast::channel(16);
        let large = "x".repeat(100 << 10);
        let mut revisions = vec![];
        for _ in 0..14 {
            let batch = f.put("k", &large).await;
            revisions.push(batch.revision);
            sender.send(batch).unwrap();
        }
        let first = receiver.recv().await;
        f.stream.receive_queued(first, &mut receiver).await.unwrap();
        let responses = f.responses();
        let bytes: usize = responses.iter().map(|r| r.encoded_len()).sum();
        assert!(
            bytes <= MAX_DELIVER_BYTES + (101 << 10),
            "{bytes} bytes in one turn"
        );
        assert!(f.stream.carry.is_some());
        let mut got: Vec<i64> = responses
            .iter()
            .flat_map(|r| r.events.iter().map(|e| e.kv.as_ref().unwrap().mod_revision))
            .collect();
        while f.stream.carry.is_some() {
            f.stream.carry_on(&mut receiver).await.unwrap();
        }
        got.extend(f.events().into_iter().map(|(_, r, _)| r));
        assert_eq!(got, revisions);
        assert!(!f.stream.unsynced());
        f.close().await;
    }

    /// A compaction never cancels a watcher whose next event is still in the feed: a large
    /// fan-out on a later revision fills the turn, the group carries over, and the watcher of an
    /// earlier revision below the compaction still gets its event.
    #[tokio::test]
    async fn a_compaction_does_not_cancel_a_watcher_whose_event_is_in_the_feed() {
        let mut f = Fixture::new().await;
        for id in 1..=16 {
            f.watch(request(id, "k", 0)).await;
        }
        f.watch(request(99, "a", 0)).await;
        let (sender, mut receiver) = broadcast::channel(16);
        let large = "x".repeat(100 << 10);
        let mut revisions = vec![];
        for (key, value) in [("a", "1"), ("x", "1"), ("k", large.as_str())] {
            let batch = f.put(key, value).await;
            revisions.push(batch.revision);
            sender.send(batch).unwrap();
        }
        // Compact through the revision after the event of watcher 99.
        let index = f.state.applied + 1;
        f.state
            .apply_compaction(
                index,
                &CompactionRequest {
                    revision: revisions[1],
                    physical: false,
                },
            )
            .await
            .unwrap()
            .result
            .unwrap();
        f.feed.send_replace(feed_state(&f.state));
        let first = receiver.recv().await;
        f.feed_all(first, &mut receiver).await;
        let responses = f.responses();
        assert!(
            responses.iter().all(|r| !r.canceled),
            "a watch was canceled"
        );
        let got: Vec<i64> = responses
            .iter()
            .filter(|r| r.watch_id == 99)
            .flat_map(|r| r.events.iter().map(|e| e.kv.as_ref().unwrap().mod_revision))
            .collect();
        assert_eq!(got, [revisions[0]]);
        assert!(f.stream.watchers.contains_key(&99));
        f.close().await;
    }

    /// The carry holds at most `MAX_GROUP` feed batches, and one more batch waits beside it,
    /// however far the stream falls behind: the rest stay in the feed's own buffer.
    #[tokio::test]
    async fn the_carry_holds_a_bounded_group() {
        let mut f = Fixture::new().await;
        for id in 1..=16 {
            f.watch(request(id, "k", 0)).await;
        }
        let (sender, mut receiver) = broadcast::channel(256);
        let large = "x".repeat(20 << 10);
        for _ in 0..100 {
            sender.send(f.put("k", &large).await).unwrap();
        }
        let first = receiver.recv().await;
        f.stream.receive_queued(first, &mut receiver).await.unwrap();
        let carry = f.stream.carry.as_ref().expect("a carried group");
        assert!(carry.group.len() <= MAX_GROUP);
        assert!(f.stream.next.is_none() || carry.group.len() == MAX_GROUP);
        assert!(receiver.len() >= 100 - MAX_GROUP - 1);
        f.close().await;
    }

    /// Catch-up waits while a group is carried. A historical watcher with a low ID that
    /// catches up between turns would otherwise join a chunk that a turn already passed, and
    /// lose that revision.
    #[tokio::test]
    async fn catch_up_waits_for_a_carried_group() {
        let mut f = Fixture::new().await;
        for n in 0..3 {
            let batch = f.put("h", &n.to_string()).await;
            f.stream.batch(&batch).await.unwrap();
        }
        // Watcher 1 reads history; watchers 2 to 17 follow `k` and fill a turn.
        f.stream.create(request(1, "h", 2)).await.unwrap();
        for id in 2..=17 {
            f.stream.create(request(id, "k", 0)).await.unwrap();
        }
        f.responses();
        let (sender, mut receiver) = broadcast::channel(16);
        let large = "x".repeat(100 << 10);
        let batch = f.put("k", &large).await;
        let both = f.put("h", "3").await;
        sender.send(batch).unwrap();
        sender.send(both.clone()).unwrap();
        let first = receiver.recv().await;
        f.stream.receive_queued(first, &mut receiver).await.unwrap();
        assert!(f.stream.carry.is_some());
        // The stream loop runs no catch-up now; a direct call waits too.
        assert!(f.stream.catch_up(None).await.unwrap());
        while f.stream.carry.is_some() {
            f.stream.carry_on(&mut receiver).await.unwrap();
        }
        f.stream.settle().await.unwrap();
        let got: Vec<i64> = f
            .events()
            .into_iter()
            .filter(|&(id, _, _)| id == 1)
            .map(|(_, revision, _)| revision)
            .collect();
        assert_eq!(
            got.iter().filter(|&&r| r == both.revision).count(),
            1,
            "{got:?}"
        );
        f.close().await;
    }

    /// No automatic progress reply goes out while a group is carried: it would report the
    /// stream position, below events that the group already sent.
    #[tokio::test]
    async fn no_automatic_progress_while_a_group_is_carried() {
        let mut f = Fixture::new().await;
        f.stream.progress_interval = Duration::ZERO;
        for id in 1..=16 {
            f.watch(WatchCreateRequest {
                progress_notify: true,
                ..request(id, "k", 0)
            })
            .await;
        }
        let (sender, mut receiver) = broadcast::channel(16);
        let large = "x".repeat(100 << 10);
        sender.send(f.put("k", &large).await).unwrap();
        let first = receiver.recv().await;
        f.stream.receive_queued(first, &mut receiver).await.unwrap();
        assert!(f.stream.carry.is_some());
        f.responses();
        f.stream.check().await.unwrap();
        assert!(
            f.responses().is_empty(),
            "a progress reply during a carried group"
        );
        while f.stream.carry.is_some() {
            f.stream.carry_on(&mut receiver).await.unwrap();
        }
        f.responses();
        f.stream.check().await.unwrap();
        assert_eq!(f.responses().len(), 16);
        f.close().await;
    }

    /// One watcher's events of a group go out in several responses when together they exceed
    /// the byte budget. Each response holds whole revisions, in order.
    #[tokio::test]
    async fn a_watcher_response_stays_in_the_byte_budget() {
        let mut f = Fixture::new().await;
        f.watch(request(1, "k", 0)).await;
        let (sender, mut receiver) = broadcast::channel(16);
        let large = "x".repeat(100 << 10);
        let mut revisions = vec![];
        for _ in 0..5 {
            let batch = f.put("k", &large).await;
            revisions.push(batch.revision);
            sender.send(batch).unwrap();
        }
        let first = receiver.recv().await;
        f.feed_all(first, &mut receiver).await;
        assert!(!f.stream.unsynced());
        let responses = f.responses();
        assert!(responses.len() > 1, "one response held every revision");
        let mut got = vec![];
        for response in &responses {
            assert!(
                response.events.len() == 1 || response.encoded_len() <= MERGE_BYTES,
                "{} bytes in one response",
                response.encoded_len()
            );
            got.extend(
                response
                    .events
                    .iter()
                    .map(|e| e.kv.as_ref().unwrap().mod_revision),
            );
        }
        assert_eq!(got, revisions);
        f.close().await;
    }

    /// Eight following and eight historical watchers receive large values. Each revision has
    /// more response bytes than the budget. The feed sends a full budget and goes on with the
    /// next watchers on a new view; catch-up stops inside a revision.
    #[tokio::test]
    async fn prepared_batches_stay_in_the_byte_budget_and_deliver_each_revision_once() {
        let mut f = Fixture::new().await;
        for id in 1..=8 {
            f.watch(request(id, "k", 0)).await;
        }
        let value = "x".repeat(40 << 10);
        let mut revisions = vec![];
        for _ in 0..6 {
            let batch = f.put("k", &value).await;
            assert!(batch.journals().is_some());
            revisions.push(batch.revision);
            f.stream.batch(&batch).await.unwrap();
            // The feed delivers the revision to every watcher, in more than one send.
            assert!(!f.stream.unsynced() && f.stream.pinned.is_empty());
        }
        let mut events = f.events();
        // A historical watcher catches up when the stream creates it.
        for id in 9..=16 {
            f.stream
                .create(request(id, "k", revisions[0]))
                .await
                .unwrap();
            f.stream.settle().await.unwrap();
        }
        events.extend(f.events());
        let largest = LARGEST_BATCH.load(std::sync::atomic::Ordering::Relaxed);
        assert!(largest <= PREPARED_BYTES, "{largest} bytes in one batch");
        let mut seen: HashMap<i64, Vec<i64>> = HashMap::new();
        for (id, revision, _) in events {
            seen.entry(id).or_default().push(revision);
        }
        for id in 1..=16 {
            assert_eq!(seen.get(&id), Some(&revisions), "watcher {id}");
        }
        f.close().await;
    }

    #[tokio::test]
    async fn incomplete_batch_uses_storage_catch_up() {
        let mut f = Fixture::new().await;
        f.watch(request(1, "k", 0)).await;
        let large = "x".repeat(crate::watch::FEED_BATCH_BYTES + 1);
        let batch = f.put("k", &large).await;
        assert!(batch.journals().is_none());
        f.stream.batch(&batch).await.unwrap();
        assert!(f.events().is_empty());
        f.stream.settle().await.unwrap();
        assert_eq!(f.events(), [(1, 2, 0)]);
        f.close().await;
    }

    #[tokio::test]
    async fn feed_and_catch_up_apply_filters_and_previous_values() {
        let mut f = Fixture::new().await;
        let first = f.put("a", "1").await;
        f.stream.batch(&first).await.unwrap();
        let no_put = WatchCreateRequest {
            filters: vec![0],
            prev_kv: true,
            ..request(1, "a", 0)
        };
        let plain = request(2, "a", 0);
        let range = WatchCreateRequest {
            range_end: b"c".to_vec(),
            ..request(3, "a", 0)
        };
        for request in [no_put, plain, range] {
            f.watch(request).await;
        }
        for batch in [
            f.put("a", "2").await,
            f.put("b", "1").await,
            f.put("c", "1").await,
            f.delete("a").await,
        ] {
            f.stream.batch(&batch).await.unwrap();
        }
        let responses = f.responses();
        let mut seen = vec![];
        for response in &responses {
            for event in &response.events {
                let kv = event.kv.as_ref().unwrap();
                seen.push((response.watch_id, kv.key.clone(), event.r#type));
                assert_eq!(response.header.as_ref().unwrap().member_id, 9);
                if response.watch_id == 1 {
                    assert_eq!(event.prev_kv.as_ref().unwrap().value, b"2");
                } else {
                    assert!(event.prev_kv.is_none());
                }
            }
        }
        seen.sort();
        assert_eq!(
            seen,
            [
                (1, b"a".to_vec(), 1),
                (2, b"a".to_vec(), 0),
                (2, b"a".to_vec(), 1),
                (3, b"a".to_vec(), 0),
                (3, b"a".to_vec(), 1),
                (3, b"b".to_vec(), 0),
            ]
        );
        // Storage catch-up applies the same rules.
        let history = WatchCreateRequest {
            filters: vec![1],
            prev_kv: true,
            ..request(4, "a", 2)
        };
        f.stream.create(history).await.unwrap();
        f.stream.settle().await.unwrap();
        let responses = f.responses();
        assert!(responses[0].created);
        // One catch-up page gives the watcher one response; its header names the newest event.
        assert_eq!(responses.len(), 2, "{responses:?}");
        let events: Vec<_> = responses[1].events.iter().collect();
        assert_eq!(events.len(), 2);
        assert_eq!(
            responses[1].header.unwrap().revision,
            events[1].kv.as_ref().unwrap().mod_revision
        );
        assert!(events[0].prev_kv.is_none());
        assert_eq!(events[1].prev_kv.as_ref().unwrap().value, b"1");
        assert!(events.iter().all(|e| e.r#type == 0));
        f.close().await;
    }

    #[tokio::test]
    async fn compaction_cancels_historical_watchers() {
        let mut f = Fixture::new().await;
        for n in 0..3 {
            let batch = f.put("k", &n.to_string()).await;
            f.stream.batch(&batch).await.unwrap();
        }
        let index = f.state.applied + 1;
        f.state
            .apply_compaction(
                index,
                &CompactionRequest {
                    revision: 3,
                    physical: false,
                },
            )
            .await
            .unwrap()
            .result
            .unwrap();
        f.feed.send_replace(feed_state(&f.state));
        f.stream.create(request(1, "k", 2)).await.unwrap();
        f.stream.settle().await.unwrap();
        let responses = f.responses();
        assert!(responses[0].created);
        assert!(responses[1].canceled);
        assert_eq!(responses[1].compact_revision, 3);
        assert!(f.stream.watchers.is_empty());
        f.close().await;
    }

    /// A physical compaction lands between the journal scan and the history reads. The
    /// historical watcher is cancelled with the compact revision. The stream stays open, and a
    /// current watcher on it receives its next event.
    #[tokio::test]
    async fn a_compaction_after_the_scan_cancels_only_the_compacted_watcher() {
        let mut f = Fixture::new().await;
        f.watch(request(2, "other", 0)).await;
        let mut revisions = vec![];
        for n in 0..3 {
            let batch = f.put("k", &n.to_string()).await;
            revisions.push(batch.revision);
            f.stream.batch(&batch).await.unwrap();
        }
        // The feed keeps the view before the compaction until the scan ends.
        let index = f.state.applied + 1;
        f.state
            .apply_compaction(
                index,
                &CompactionRequest {
                    revision: revisions[2],
                    physical: true,
                },
            )
            .await
            .unwrap()
            .result
            .unwrap();
        while f.state.compaction_pending() {
            let index = f.state.applied + 1;
            f.state.apply_compaction_step(index).await.unwrap();
        }
        let compacted = feed_state(&f.state);
        let feed = f.feed.clone();
        f.stream.after_scan = Some(Box::new(move || {
            feed.send_replace(compacted);
        }));
        f.stream
            .create(request(1, "k", revisions[0]))
            .await
            .unwrap();
        f.stream.settle().await.unwrap();
        assert!(f.stream.after_scan.is_none(), "the scan ran");
        let responses = f.responses();
        assert_eq!(responses.len(), 2);
        assert!(responses[0].created);
        assert!(responses[1].canceled);
        assert_eq!(
            (responses[1].watch_id, responses[1].compact_revision),
            (1, revisions[2])
        );
        assert_eq!(f.stream.watchers.keys().copied().collect::<Vec<_>>(), [2]);
        let next = f.put("other", "1").await;
        f.stream.batch(&next).await.unwrap();
        assert_eq!(f.events(), [(2, next.revision, 0)]);
        f.close().await;
    }

    #[tokio::test]
    async fn progress_follows_history_and_a_future_watch_drops_it() {
        let mut f = Fixture::new().await;
        for n in 0..3 {
            let batch = f.put("k", &n.to_string()).await;
            f.stream.batch(&batch).await.unwrap();
        }
        f.watch(request(1, "k", 0)).await;
        f.stream.request_progress().unwrap();
        f.stream.settle().await.unwrap();
        let progress = f.responses();
        assert_eq!(progress.len(), 1);
        assert_eq!(progress[0].watch_id, -1);
        assert_eq!(progress[0].header.as_ref().unwrap().revision, 4);
        f.watch(request(2, "k", 6)).await;
        f.stream.request_progress().unwrap();
        f.stream.settle().await.unwrap();
        assert!(f.responses().is_empty());
        f.close().await;
    }

    #[tokio::test]
    async fn leader_loss_fails_a_leader_required_stream() {
        let mut f = Fixture::new().await;
        f.stream.require_leader = true;
        let mut state = feed_state(&f.state);
        state.leader = 0;
        f.feed.send_replace(state);
        // An idle stream has no watcher to fail.
        f.stream.state_changed().unwrap();
        let error = f.stream.create(request(1, "k", 0)).await.unwrap_err();
        assert!(error.message().contains("no leader"));
        f.close().await;
    }

    /// A member whose node answers Watch subscriptions from the fixture feed and hands each apply
    /// barrier to the test, which releases it once the replied Put is applied.
    struct EarlyReply {
        batches: broadcast::Sender<Arc<Batch>>,
        barriers: mpsc::Receiver<oneshot::Sender<()>>,
        node: mpsc::Sender<Event>,
        client: crate::proto::etcdserverpb::watch_client::WatchClient<tonic::transport::Channel>,
    }

    impl EarlyReply {
        async fn start(f: &Fixture) -> Self {
            let (events, mut node) = mpsc::channel(16);
            let (batches, _) = broadcast::channel(16);
            let (barrier, barriers) = mpsc::channel(16);
            let (feed, published) = (f.feed.clone(), batches.clone());
            tokio::spawn(async move {
                while let Some(event) = node.recv().await {
                    match event {
                        Event::SubscribeWatch(response) => {
                            let _ = response.send(crate::watch::Subscription {
                                events: published.subscribe(),
                                state: feed.subscribe(),
                            });
                        }
                        Event::WatchBarrier(response) => barrier.send(response).await.unwrap(),
                        _ => panic!("unexpected event"),
                    }
                }
            });
            let node_events = events.clone();
            let router = crate::grpc::Servers::new(
                1,
                events,
                &Default::default(),
                crate::auth::TokenIssuer::parse("simple").unwrap(),
                Default::default(),
                DEFAULT_WATCH_PROGRESS_INTERVAL,
            )
            .unwrap()
            .router();
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("http://{}", listener.local_addr().unwrap());
            tokio::spawn(crate::tls::serve(listener, router, None));
            let client = crate::proto::etcdserverpb::watch_client::WatchClient::connect(url)
                .await
                .unwrap();
            Self {
                batches,
                barriers,
                node: node_events,
                client,
            }
        }

        async fn open(&mut self) -> (mpsc::Sender<WatchRequest>, tonic::Streaming<WatchResponse>) {
            self.open_with(false).await
        }

        async fn open_with(
            &mut self,
            require_leader: bool,
        ) -> (mpsc::Sender<WatchRequest>, tonic::Streaming<WatchResponse>) {
            let (requests, input) = mpsc::channel(16);
            let mut request = Request::new(ReceiverStream::new(input));
            if require_leader {
                request
                    .metadata_mut()
                    .insert("hasleader", "true".parse().unwrap());
            }
            let output = self.client.watch(request).await.unwrap().into_inner();
            (requests, output)
        }

        async fn barrier(&mut self) -> oneshot::Sender<()> {
            tokio::time::timeout(std::time::Duration::from_secs(5), self.barriers.recv())
                .await
                .expect("a create waits for the apply barrier")
                .unwrap()
        }
    }

    fn create(request: WatchCreateRequest) -> WatchRequest {
        WatchRequest {
            request_union: Some(RequestUnion::CreateRequest(request)),
        }
    }

    async fn next(output: &mut tonic::Streaming<WatchResponse>) -> WatchResponse {
        tokio::time::timeout(std::time::Duration::from_secs(5), output.message())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
    }

    /// The member answered a Put at R before it applied R. A watcher created then on an open
    /// stream starts after R, and the stream's earlier watcher still receives R.
    #[tokio::test]
    async fn a_create_on_an_open_stream_starts_after_an_early_put_reply() {
        let mut f = Fixture::new().await;
        let mut member = EarlyReply::start(&f).await;
        let (requests, mut output) = member.open().await;
        requests.send(create(request(1, "k", 0))).await.unwrap();
        member.barrier().await.send(()).unwrap();
        let created = next(&mut output).await;
        assert!(created.created);
        let before = created.header.unwrap().revision;
        // The reply for R is out. The second create waits until R is applied.
        requests.send(create(request(2, "k", 0))).await.unwrap();
        let barrier = member.barrier().await;
        let applied = f.put("k", "1").await;
        assert_eq!(applied.revision, before + 1);
        member.batches.send(applied).unwrap();
        barrier.send(()).unwrap();
        let first = next(&mut output).await;
        assert_eq!((first.watch_id, first.events.len()), (1, 1));
        assert_eq!(first.header.unwrap().revision, before + 1);
        let created = next(&mut output).await;
        assert!(created.created);
        assert_eq!(created.watch_id, 2);
        assert_eq!(created.header.unwrap().revision, before + 1);
        member.batches.send(f.put("k", "2").await).unwrap();
        let mut watchers = vec![];
        for _ in 0..2 {
            let response = next(&mut output).await;
            assert_eq!(response.header.unwrap().revision, before + 2);
            assert_eq!(response.events.len(), 1);
            watchers.push(response.watch_id);
        }
        watchers.sort();
        assert_eq!(watchers, [1, 2]);
        f.close().await;
    }

    /// A create that waits for the apply barrier does not hide leader loss from the stream.
    #[tokio::test]
    async fn leader_loss_ends_a_stream_while_a_create_waits_for_the_apply_barrier() {
        let f = Fixture::new().await;
        let mut member = EarlyReply::start(&f).await;
        let (requests, mut output) = member.open_with(true).await;
        requests.send(create(request(1, "k", 0))).await.unwrap();
        member.barrier().await.send(()).unwrap();
        assert!(next(&mut output).await.created);
        requests.send(create(request(2, "k", 0))).await.unwrap();
        let _held = member.barrier().await;
        let mut state = feed_state(&f.state);
        state.leader = 0;
        f.feed.send_replace(state);
        let error = tokio::time::timeout(std::time::Duration::from_secs(5), output.message())
            .await
            .expect("leader loss ends the stream while the barrier is held")
            .unwrap_err();
        assert!(error.message().contains("no leader"));
        f.close().await;
    }

    /// The first create on a stream has no watcher yet, and leader loss still fails it while
    /// it waits for the apply barrier.
    #[tokio::test]
    async fn leader_loss_fails_the_first_create_while_it_waits_for_the_apply_barrier() {
        let f = Fixture::new().await;
        let mut member = EarlyReply::start(&f).await;
        let (requests, mut output) = member.open_with(true).await;
        requests.send(create(request(1, "k", 0))).await.unwrap();
        let _held = member.barrier().await;
        let mut state = feed_state(&f.state);
        state.leader = 0;
        f.feed.send_replace(state);
        let error = tokio::time::timeout(std::time::Duration::from_secs(5), output.message())
            .await
            .expect("leader loss ends the stream while the first barrier is held")
            .unwrap_err();
        assert_eq!(error.code(), tonic::Code::Unavailable);
        assert!(error.message().contains("no leader"));
        f.close().await;
    }

    /// A create that waits for a slot in a full node queue does not pause delivery to the
    /// stream's existing watchers.
    #[tokio::test]
    async fn a_full_node_queue_does_not_pause_delivery_to_existing_watchers() {
        let mut f = Fixture::new().await;
        let mut member = EarlyReply::start(&f).await;
        let (requests, mut output) = member.open().await;
        requests.send(create(request(1, "k", 0))).await.unwrap();
        member.barrier().await.send(()).unwrap();
        assert!(next(&mut output).await.created);
        // 16 barriers fill the test's barrier queue, the node holds one, and 16 fill its queue.
        let mut held = vec![];
        for _ in 0..33 {
            let (response, applied) = oneshot::channel();
            held.push(applied);
            member
                .node
                .send(Event::WatchBarrier(response))
                .await
                .unwrap();
        }
        requests
            .send(create(request(2, "full-queue", 0)))
            .await
            .unwrap();
        // The server reads create 2 before the batch, so it already waits for a queue slot.
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while !WAITING_CREATES
                .lock()
                .unwrap()
                .contains(&b"full-queue".to_vec())
            {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the server reads create 2");
        member.batches.send(f.put("k", "1").await).unwrap();
        let event = next(&mut output).await;
        assert_eq!((event.watch_id, event.events.len()), (1, 1));
        drop(held);
        f.close().await;
    }

    /// A create with an explicit start also waits for an early Put reply: its header covers
    /// the replied Put, and it still receives events from the requested revision.
    #[tokio::test]
    async fn an_explicit_start_create_waits_for_an_early_put_reply() {
        let mut f = Fixture::new().await;
        let mut member = EarlyReply::start(&f).await;
        let (requests, mut output) = member.open().await;
        requests.send(create(request(1, "k", 0))).await.unwrap();
        member.barrier().await.send(()).unwrap();
        let before = next(&mut output).await.header.unwrap().revision;
        requests
            .send(create(request(2, "k", before + 1)))
            .await
            .unwrap();
        let barrier = member.barrier().await;
        let applied = f.put("k", "1").await;
        assert_eq!(applied.revision, before + 1);
        member.batches.send(applied).unwrap();
        barrier.send(()).unwrap();
        let first = next(&mut output).await;
        assert_eq!((first.watch_id, first.events.len()), (1, 1));
        let created = next(&mut output).await;
        assert!(created.created);
        assert_eq!(created.watch_id, 2);
        assert_eq!(created.header.unwrap().revision, before + 1);
        let event = next(&mut output).await;
        assert_eq!((event.watch_id, event.events.len()), (2, 1));
        assert_eq!(
            event.events[0].kv.as_ref().unwrap().mod_revision,
            before + 1
        );
        f.close().await;
    }

    fn cancel(id: i64) -> WatchRequest {
        WatchRequest {
            request_union: Some(RequestUnion::CancelRequest(WatchCancelRequest {
                watch_id: id,
            })),
        }
    }

    fn progress_request() -> WatchRequest {
        WatchRequest {
            request_union: Some(RequestUnion::ProgressRequest(Default::default())),
        }
    }

    /// The stream reads requests while a create waits for the apply barrier. A Cancel takes
    /// effect at once, and the creates that arrived share the next barrier. A progress request
    /// ends the batch, and the creates behind it wait for its reply.
    #[tokio::test]
    async fn creates_that_arrive_during_a_barrier_share_the_next_one() {
        let f = Fixture::new().await;
        let mut member = EarlyReply::start(&f).await;
        let (requests, mut output) = member.open().await;
        requests.send(create(request(1, "a", 0))).await.unwrap();
        let first = member.barrier().await;
        for request in [
            create(request(2, "b", 0)),
            create(request(3, "c", 0)),
            create(request(4, "d", 0)),
            progress_request(),
            create(request(5, "e", 0)),
            cancel(3),
        ] {
            requests.send(request).await.unwrap();
        }
        // The Cancel of the waiting create 3 goes out while the first barrier still waits. Its
        // reply shows that the stream read every request before it.
        let canceled = next(&mut output).await;
        assert!(canceled.canceled && !canceled.created);
        assert_eq!(canceled.watch_id, 3);
        first.send(()).unwrap();
        let created = next(&mut output).await;
        assert!(created.created);
        assert_eq!(created.watch_id, 1);
        // One barrier serves creates 2 and 4.
        member.barrier().await.send(()).unwrap();
        for id in [2, 4] {
            let created = next(&mut output).await;
            assert!(created.created && !created.canceled);
            assert_eq!(created.watch_id, id);
        }
        let progress = next(&mut output).await;
        assert_eq!(progress.watch_id, -1);
        assert!(!progress.created && progress.events.is_empty());
        member.barrier().await.send(()).unwrap();
        let created = next(&mut output).await;
        assert!(created.created);
        assert_eq!(created.watch_id, 5);
        assert!(member.barriers.try_recv().is_err(), "an extra barrier");
        f.close().await;
    }

    /// A client that closes its side while a create waits for the barrier still gets the replies
    /// of the requests that it sent, in order, and then the events of its watches, as in etcd.
    #[tokio::test]
    async fn a_half_close_keeps_the_waiting_creates_and_the_watches() {
        let mut f = Fixture::new().await;
        let mut member = EarlyReply::start(&f).await;
        let (requests, mut output) = member.open().await;
        requests.send(create(request(1, "a", 0))).await.unwrap();
        let barrier = member.barrier().await;
        requests.send(progress_request()).await.unwrap();
        requests.send(create(request(2, "b", 0))).await.unwrap();
        drop(requests);
        // Give the stream time to read the end of the requests.
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        barrier.send(()).unwrap();
        assert_eq!(next(&mut output).await.watch_id, 1);
        let progress = next(&mut output).await;
        assert_eq!(progress.watch_id, -1, "{progress:?}");
        member.barrier().await.send(()).unwrap();
        let created = next(&mut output).await;
        assert!(created.created && !created.canceled);
        assert_eq!(created.watch_id, 2);
        member.batches.send(f.put("b", "1").await).unwrap();
        let event = next(&mut output).await;
        assert_eq!((event.watch_id, event.events.len()), (2, 1));
        f.close().await;
    }

    /// A Cancel of the last create that waits for a barrier ends that barrier. A progress
    /// request behind it gets its reply without the barrier.
    #[tokio::test]
    async fn a_cancel_of_the_last_waiting_create_ends_its_barrier() {
        let f = Fixture::new().await;
        let mut member = EarlyReply::start(&f).await;
        let (requests, mut output) = member.open().await;
        requests.send(create(request(1, "a", 0))).await.unwrap();
        member.barrier().await.send(()).unwrap();
        assert!(next(&mut output).await.created);
        requests.send(create(request(2, "b", 0))).await.unwrap();
        let _held = member.barrier().await;
        requests.send(progress_request()).await.unwrap();
        requests.send(cancel(2)).await.unwrap();
        let canceled = next(&mut output).await;
        assert!(canceled.canceled && canceled.watch_id == 2, "{canceled:?}");
        let progress = next(&mut output).await;
        assert_eq!(progress.watch_id, -1, "{progress:?}");
        assert!(!progress.created && !progress.canceled);
        f.close().await;
    }

    /// A Cancel of a create that waits for its barrier checks the stream credentials, as the
    /// Created reply would.
    #[tokio::test]
    async fn a_cancel_of_a_waiting_create_checks_the_credentials() {
        use crate::proto::etcdserverpb::{
            AuthEnableRequest, AuthUserAddRequest, AuthUserGrantRoleRequest,
        };
        let mut f = Fixture::new().await;
        let create = f.stream.decide(request(1, "k", 0));
        f.stream.batch_creates(create);
        let commands = [
            crate::auth::Command::UserAdd(AuthUserAddRequest {
                name: "root".into(),
                options: Some(crate::proto::authpb::UserAddOptions { no_password: true }),
                ..Default::default()
            }),
            crate::auth::Command::UserGrantRole(AuthUserGrantRoleRequest {
                user: "root".into(),
                role: "root".into(),
            }),
            crate::auth::Command::Enable(AuthEnableRequest {}),
        ];
        for command in commands {
            let index = f.state.applied + 1;
            f.state
                .apply_auth(index, &Default::default(), &command)
                .await
                .unwrap()
                .result
                .unwrap();
        }
        f.feed.send_replace(feed_state(&f.state));
        // The stream has no token.
        assert!(f.stream.cancel(1).await.is_err());
        assert!(f.responses().is_empty());
        f.close().await;
    }

    /// Waiting creates are also bounded by their bytes: the create past 4 MiB ends the stream.
    /// A create that waits for the barrier counts, and a Cancel gives its bytes back.
    #[tokio::test]
    async fn waiting_creates_are_bounded_by_bytes() {
        // Four creates fit in 4 MiB with their framing; a fifth does not.
        let key = "k".repeat((1 << 20) - 1024);
        let mut f = Fixture::new().await;
        let first = f.stream.decide(request(1, &key, 0));
        f.stream.batch_creates(first);
        for id in 2..=4 {
            assert!(f
                .stream
                .hold_create(request(id, &key, 0))
                .unwrap()
                .is_none());
        }
        let Err(status) = f.stream.hold_create(request(5, &key, 0)) else {
            panic!("the create past the byte bound was queued");
        };
        assert_eq!(status.code(), tonic::Code::Unavailable);
        f.close().await;
        // A Cancel of the create in the barrier frees room for one more.
        let mut f = Fixture::new().await;
        let first = f.stream.decide(request(1, &key, 0));
        f.stream.batch_creates(first);
        for id in 2..=4 {
            assert!(f
                .stream
                .hold_create(request(id, &key, 0))
                .unwrap()
                .is_none());
        }
        f.stream.cancel(1).await.unwrap();
        assert!(f.stream.hold_create(request(5, &key, 0)).unwrap().is_none());
        assert!(f.stream.hold_create(request(6, &key, 0)).is_err());
        f.close().await;
    }

    /// The reader of a stream stops reading once the requests that wait for the loop fill its
    /// budget, counting their queue entries, and reads on when the loop takes them.
    #[tokio::test]
    async fn the_request_reader_holds_a_bounded_queue() {
        let read = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counted = read.clone();
        let input = tokio_stream::iter(std::iter::repeat_with(move || {
            counted.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            Ok(progress_request())
        }));
        let (mut requests, _reader) = read_ahead(input);
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        let entry = std::mem::size_of::<ReadAhead>() + progress_request().encoded_len();
        let held = read.load(std::sync::atomic::Ordering::Relaxed);
        assert!(held <= READ_AHEAD_BYTES / entry + 2, "{held} requests held");
        for _ in 0..held / 2 {
            requests.recv().await.unwrap().0.unwrap();
        }
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        assert!(read.load(std::sync::atomic::Ordering::Relaxed) > held);
    }

    /// A client that pipelines thousands of creates gets them all. The stream reads them as
    /// they arrive, so they do not wait in the HTTP/2 buffers, and a few barriers serve them.
    #[tokio::test]
    async fn a_pipeline_of_creates_shares_barriers() {
        const CREATES: i64 = 1000;
        let f = Fixture::new().await;
        let mut member = EarlyReply::start(&f).await;
        let (requests, mut output) = member.open().await;
        tokio::spawn(async move {
            for id in 1..=CREATES {
                let key = format!("k{id}");
                if requests.send(create(request(id, &key, 0))).await.is_err() {
                    return;
                }
            }
            // Keep the stream open until the test ends.
            requests.closed().await;
        });
        let count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let mut barriers = member.barriers;
        let counted = count.clone();
        tokio::spawn(async move {
            while let Some(barrier) = barriers.recv().await {
                // Let the client's pipeline arrive while each barrier waits.
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                let _ = barrier.send(());
                counted.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
        });
        for id in 1..=CREATES {
            let created = next(&mut output).await;
            assert!(created.created && !created.canceled, "{created:?}");
            assert_eq!(created.watch_id, id);
        }
        let count = count.load(std::sync::atomic::Ordering::Relaxed);
        assert!(count < 100, "{count} barriers for {CREATES} creates");
        f.close().await;
    }

    /// A client that leaves while its create waits for the apply barrier ends its stream task.
    #[tokio::test]
    async fn a_closed_stream_stops_waiting_for_the_apply_barrier() {
        let f = Fixture::new().await;
        let mut member = EarlyReply::start(&f).await;
        let (requests, output) = member.open().await;
        requests.send(create(request(1, "k", 0))).await.unwrap();
        let barrier = member.barrier().await;
        assert_eq!(member.batches.receiver_count(), 1);
        drop((requests, output));
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while member.batches.receiver_count() > 0 || !barrier.is_closed() {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the stream task ends while the apply barrier waits");
        f.close().await;
    }

    /// A Put publishes revision 3 while a progress request at revision 2 holds the feed. A
    /// create then waits until the progress reply went out, so the reply is not older than any
    /// watch that the client knows. Each event reaches each watcher once.
    #[tokio::test]
    async fn a_create_during_a_progress_request_waits_for_its_reply() {
        let mut f = Fixture::new().await;
        f.watch(request(1, "k", 0)).await;
        let two = f.put("k", "2").await;
        f.stream.batch(&two).await.unwrap();
        assert_eq!(f.events(), [(1, 2, 0)]);
        f.stream.request_progress().unwrap();
        let three = f.put("k", "3").await;
        f.stream.request_create(request(2, "k", 0)).await.unwrap();
        assert!(f.responses().is_empty(), "the create did not wait");
        f.stream.settle().await.unwrap();
        let responses = f.responses();
        assert_eq!(responses.len(), 2, "{responses:?}");
        assert_eq!(responses[0].watch_id, -1);
        assert_eq!(responses[0].header.unwrap().revision, 2);
        assert!(responses[1].created && responses[1].watch_id == 2);
        f.stream.batch(&three).await.unwrap();
        let four = f.put("k", "4").await;
        f.stream.batch(&four).await.unwrap();
        assert_eq!(f.events(), [(1, 3, 0), (2, 3, 0), (1, 4, 0), (2, 4, 0)]);
        f.close().await;
    }

    /// A historical watcher created while a progress request holds the feed gets each of its
    /// revisions once, and its create follows the progress reply.
    #[tokio::test]
    async fn a_historical_watch_during_a_progress_request_gets_each_revision_once() {
        let mut f = Fixture::new().await;
        f.watch(request(1, "other", 0)).await;
        let two = f.put("k", "2").await;
        f.stream.batch(&two).await.unwrap();
        f.stream.request_progress().unwrap();
        let three = f.put("k", "3").await;
        f.stream.request_create(request(2, "k", 2)).await.unwrap();
        f.stream.settle().await.unwrap();
        f.stream.batch(&three).await.unwrap();
        f.stream.settle().await.unwrap();
        let responses = f.responses();
        assert_eq!(responses[0].watch_id, -1);
        assert_eq!(responses[0].header.unwrap().revision, 2);
        assert!(responses[1].created);
        let events: Vec<_> = responses
            .iter()
            .filter(|r| r.watch_id == 2)
            .flat_map(|r| r.events.iter().map(|e| e.kv.as_ref().unwrap().mod_revision))
            .collect();
        assert_eq!(events, [2, 3]);
        f.close().await;
    }

    /// A Cancel removes a create that waits behind a progress reply and gets its reply. The
    /// create never runs.
    #[tokio::test]
    async fn a_cancel_removes_a_waiting_create() {
        let mut f = Fixture::new().await;
        f.watch(request(1, "k", 0)).await;
        f.put("k", "2").await;
        f.stream.request_progress().unwrap();
        f.stream.request_create(request(7, "k", 0)).await.unwrap();
        f.stream.cancel(7).await.unwrap();
        let canceled = f.responses();
        assert_eq!(canceled.len(), 1);
        assert!(canceled[0].canceled && canceled[0].watch_id == 7);
        f.stream.settle().await.unwrap();
        let responses = f.responses();
        assert!(responses.iter().all(|r| !r.created), "{responses:?}");
        assert!(!f.stream.watchers.contains_key(&7));
        f.close().await;
    }

    /// A Cancel of a waiting create between two waiting progress requests folds them into one.
    /// So the queue holds at most one progress request more than its creates.
    #[tokio::test]
    async fn a_cancel_between_two_waiting_progress_requests_folds_them() {
        let mut f = Fixture::new().await;
        f.watch(request(1, "k", 0)).await;
        f.put("k", "2").await;
        f.stream.request_progress().unwrap();
        f.stream.request_progress().unwrap();
        f.stream.request_create(request(7, "k", 0)).await.unwrap();
        f.stream.request_progress().unwrap();
        assert_eq!(f.stream.waiting.len(), 3);
        f.stream.cancel(7).await.unwrap();
        assert!(matches!(
            f.stream.waiting.iter().collect::<Vec<_>>()[..],
            [Waiting::Progress]
        ));
        f.close().await;
    }

    /// As in etcd, a progress request is dropped while a watcher asked for a start after the
    /// current revision: it gets no reply and holds nothing. Once the store reaches that start,
    /// a request gets its reply.
    #[tokio::test]
    async fn a_future_watch_drops_a_progress_request() {
        let mut f = Fixture::new().await;
        f.watch(request(1, "k", 0)).await;
        f.watch(request(2, "k", 50)).await;
        f.stream.request_progress().unwrap();
        assert_eq!(f.stream.progress, None, "the request waits");
        f.stream.settle().await.unwrap();
        assert!(f.responses().is_empty());
        for n in 2..=49 {
            let batch = f.put("other", &n.to_string()).await;
            f.stream.batch(&batch).await.unwrap();
        }
        f.stream.request_progress().unwrap();
        f.stream.settle().await.unwrap();
        assert!(
            f.responses().is_empty(),
            "a reply at 49 before the start 50"
        );
        let batch = f.put("other", "50").await;
        f.stream.batch(&batch).await.unwrap();
        f.stream.request_progress().unwrap();
        f.stream.settle().await.unwrap();
        let progress = f.responses();
        assert_eq!(progress.len(), 1, "{progress:?}");
        assert_eq!(progress[0].watch_id, -1);
        assert_eq!(progress[0].header.unwrap().revision, 50);
        f.close().await;
    }

    /// As in etcd 3.6.5: at revision 2, a watch from revision 3 drops a progress request. After
    /// a Put at 3 it gets the event, and a new request gets its reply at 3. A watch from the
    /// next revision with start 0 does not drop a request at 2.
    #[tokio::test]
    async fn an_explicit_start_after_the_revision_drops_a_progress_request() {
        let mut f = Fixture::new().await;
        let two = f.put("k", "2").await;
        f.stream.batch(&two).await.unwrap();
        f.watch(request(1, "k", 0)).await;
        f.stream.progress().unwrap();
        f.stream.settle().await.unwrap();
        let progress = f.responses();
        assert_eq!(progress.len(), 1, "{progress:?}");
        assert_eq!(progress[0].header.unwrap().revision, 2);
        f.stream.cancel(1).await.unwrap();
        f.responses();
        f.watch(request(2, "k", 3)).await;
        f.stream.progress().unwrap();
        f.stream.settle().await.unwrap();
        assert!(f.responses().is_empty(), "a reply at 2 before the start 3");
        let three = f.put("k", "3").await;
        f.stream.batch(&three).await.unwrap();
        assert_eq!(f.events(), [(2, 3, 0)]);
        f.stream.progress().unwrap();
        f.stream.settle().await.unwrap();
        let progress = f.responses();
        assert_eq!(progress.len(), 1, "{progress:?}");
        assert_eq!(progress[0].header.unwrap().revision, 3);
        f.close().await;
    }

    /// Watcher 5 is live when a progress request waits. A create for ID 5 on another key comes
    /// next, then a Cancel of ID 5. The create was a duplicate when it came, so it fails after
    /// the progress reply. The Cancel ends watcher 5, and no event reaches ID 5 again.
    #[tokio::test]
    async fn a_waiting_create_keeps_its_duplicate_decision() {
        let mut f = Fixture::new().await;
        f.watch(request(1, "k", 0)).await;
        f.watch(request(5, "k", 0)).await;
        f.put("k", "2").await;
        f.stream.progress().unwrap();
        f.stream
            .request_create(request(5, "other", 0))
            .await
            .unwrap();
        f.stream.cancel(5).await.unwrap();
        let canceled = f.responses();
        assert_eq!(canceled.len(), 1, "{canceled:?}");
        assert!(canceled[0].canceled && canceled[0].watch_id == 5);
        f.stream.settle().await.unwrap();
        let responses = f.responses();
        let created: Vec<_> = responses.iter().filter(|r| r.created).collect();
        assert_eq!(created.len(), 1, "{responses:?}");
        assert!(
            created[0].canceled && created[0].watch_id == -1,
            "{:?}",
            created[0]
        );
        assert_eq!(
            created[0].cancel_reason,
            "mvcc: duplicate watch ID provided on the WatchStream"
        );
        assert!(!f.stream.watchers.contains_key(&5));
        let batch = f.put("other", "3").await;
        f.stream.batch(&batch).await.unwrap();
        assert!(f.events().iter().all(|(id, _, _)| *id != 5));
        f.close().await;
    }

    /// Progress requests while a reply waits fold into one, so the queue stays bounded. A
    /// Cancel still gets its reply.
    #[tokio::test]
    async fn waiting_progress_requests_stay_bounded() {
        let mut f = Fixture::new().await;
        f.watch(request(1, "k", 0)).await;
        for _ in 0..1000 {
            f.stream.request_progress().unwrap();
            f.put("k", "v").await;
        }
        assert!(f.stream.progress.is_some());
        assert_eq!(f.stream.waiting.len(), 1);
        f.stream.cancel(1).await.unwrap();
        assert!(f.responses().iter().any(|r| r.canceled && r.watch_id == 1));
        f.close().await;
    }
}
