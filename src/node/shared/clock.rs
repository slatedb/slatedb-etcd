//! The SlateDB clock of the shared writer. See "Clocks" in `docs/shared-state.md`.
//!
//! SlateDB stamps each write, SST ID, and compaction job ID with the clock of its writer, and it
//! refuses a time below a stored one. So the writer clock starts at the stored time when the local
//! clock is behind it, and it never goes back. A new leader whose clock is behind writes at once
//! at the stored time. Its clock then moves at half the speed of the monotonic clock until the
//! local clock passes it. It does not stand still, because SlateDB measures timeouts with it, such
//! as the heartbeat timeout of a compaction whose worker died.
//!
//! Members need synchronized clocks, for example with NTP. A leader with a fast clock moves the
//! stored time ahead. It stays ahead for twice that lead, and SlateDB's age limits for GC and
//! compaction checkpoints are short by the remaining lead. `/status` shows the lag of the
//! local clock as `behind_ms`.
//!
//! The member keeps this time in `Clock`, which lasts as long as the process. So the progress of a
//! slow clock adds up across writer reopens and terms. `Gate` is the SlateDB clock of one writer
//! `Db`. It reads the member's time, belongs to the term of its open, and freezes when that term
//! ends.
//!
//! Lock order: `Clock::lead`, then `Clock::time`, then `Gate::last`.

use super::*;
use slatedb_common::clock::{DefaultSystemClock, SystemClock, SystemClockTicker};
use std::sync::atomic::{AtomicI64, Ordering};

/// Milliseconds of a clock since the Unix epoch.
pub(crate) type Millis = Arc<dyn Fn() -> i64 + Send + Sync>;

/// While the local clock is behind the writer clock, the writer clock moves `AHEAD_RATE` of each
/// monotonic millisecond. A rate below one lets the local clock catch up, so a lead from a fast
/// leader ends after `lead / (1 - AHEAD_RATE)`. A rate above zero keeps SlateDB's timeouts
/// running, at `1 / AHEAD_RATE` of their length.
const AHEAD_RATE: (i64, i64) = (1, 2);

/// Milliseconds of the monotonic clock since the first call in this process.
fn monotonic_ms() -> i64 {
    static START: std::sync::OnceLock<std::time::Instant> = std::sync::OnceLock::new();
    START
        .get_or_init(std::time::Instant::now)
        .elapsed()
        .as_millis() as i64
}

/// The lead of this member, as the node sets it.
#[derive(Default)]
struct Lead {
    /// The term that this member leads, or `None`.
    term: Option<u64>,
    /// The node set the lead at least once. A clock that no node drives, as in a test of the
    /// writer alone, gives gates with no term.
    managed: bool,
}

/// The clock of this member's writer.
#[derive(Clone)]
pub(in crate::node) struct Clock {
    /// Milliseconds since the Unix epoch. Tests skew it.
    pub now_ms: Millis,
    /// Milliseconds of a monotonic clock. Tests drive it.
    pub monotonic_ms: Millis,
    /// Milliseconds that the local clock was behind the stored writer time at the last writer
    /// open, at least zero. It changes only at an open, so it can stay positive after the local
    /// clock catches up.
    pub behind: Arc<AtomicI64>,
    pub gauge: Option<prometheus::IntGauge>,
    lead: Arc<Mutex<Lead>>,
    /// The writer time of this member, from the first read on.
    time: Arc<Mutex<Option<Last>>>,
}

impl Clock {
    pub fn system(gauge: Option<prometheus::IntGauge>) -> Self {
        Self {
            now_ms: Arc::new(|| {
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map_or(0, |since| since.as_millis() as i64)
            }),
            monotonic_ms: Arc::new(monotonic_ms),
            behind: Arc::default(),
            gauge,
            lead: Arc::default(),
            time: Arc::default(),
        }
    }

    /// Advance the writer time of this member to now, and return it.
    fn advance(&self) -> i64 {
        let mut time = self.time.lock().unwrap();
        let (now, monotonic) = ((self.now_ms)(), (self.monotonic_ms)());
        let last = time.get_or_insert_with(|| Last::new(now, monotonic));
        last.advance(now, monotonic);
        last.time
    }

    /// Raise the writer time of this member to the stored time `floor`.
    fn raise(&self, floor: i64) {
        let mut time = self.time.lock().unwrap();
        let (now, monotonic) = ((self.now_ms)(), (self.monotonic_ms)());
        let last = time.get_or_insert_with(|| Last::new(now, monotonic));
        last.floor(floor, monotonic);
    }

    /// This member leads `term`.
    pub(in crate::node) fn lead(&self, term: u64) {
        let mut lead = self.lead.lock().unwrap();
        lead.term = Some(term);
        lead.managed = true;
    }

    /// This member stopped leading. A writer `Db` of the ended term keeps its last time.
    pub(in crate::node) fn stand_down(&self) {
        // A stand-down does not make a clock managed: a test of the writer alone stays so.
        self.lead.lock().unwrap().term = None;
    }

    /// The term that this member leads, and whether a node manages this clock.
    fn term(&self) -> (Option<u64>, bool) {
        let lead = self.lead.lock().unwrap();
        (lead.term, lead.managed)
    }

    /// Record how far the local clock is behind the stored writer time `stored`. Log a lag.
    pub(super) fn note_stored(&self, stored: i64) {
        // A new database has the minimum time, so the subtraction saturates.
        let behind = stored.saturating_sub((self.now_ms)()).max(0);
        self.behind.store(behind, Ordering::Relaxed);
        if let Some(gauge) = &self.gauge {
            gauge.set(behind);
        }
        if behind > 1_000 {
            tracing::warn!(
                behind_ms = behind,
                "the local clock is behind the shared writer clock; that clock runs at half speed"
            );
        }
    }

    /// The SlateDB clock of a new writer of the term that this member leads now. A member that
    /// does not lead waits until the node stops its writer task. Only a clock that no node
    /// manages, in a test, gives a gate with no term.
    ///
    /// The gate samples its start time under the lead lock, so a stand-down comes wholly before
    /// or after it, as in `Gate::read`.
    pub(in crate::node) async fn gate(&self) -> Arc<Gate> {
        loop {
            {
                let lead = self.lead.lock().unwrap();
                match (lead.term, lead.managed) {
                    (_, false) => return Arc::new(Gate::new(Some(self.clone()), None)),
                    (Some(term), true) => {
                        return Arc::new(Gate::new(Some(self.clone()), Some(term)));
                    }
                    (None, true) => {}
                }
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    pub(in crate::node) fn status(&self) -> Value {
        json!({ "behind_ms": self.behind.load(Ordering::Relaxed) })
    }
}

/// The lowest time of a new writer on `manifest`: its `last_l0_clock_tick`, or the time in the
/// newest L0 SST ID when that is later. SlateDB 0.18.1 takes SST IDs from its clock, and it
/// refuses a new L0 SST whose ID time is below the newest one (`manifest/invariants.rs:51-83`).
pub(super) fn floor(manifest: &slatedb::VersionedManifest) -> i64 {
    let newest = match manifest.l0().is_empty() {
        true => manifest.last_compacted_l0_sst_view_id(),
        false => manifest.l0().iter().map(|view| view.sst.id.value()).max(),
    };
    let newest = newest.map_or(i64::MIN, |id| id.timestamp_ms() as i64);
    manifest.last_l0_clock_tick().max(newest)
}

/// The floor of the stored state before a writer opens: `floor` of the latest manifest, or the
/// time of the newest compaction job ID when that is later.
///
/// SlateDB 0.18.1 refuses a new compaction job whose ID time is below the newest job
/// (`compactions_store/invariants.rs:12-31`). The embedded compactor of a writer takes job IDs
/// from its clock at once, and a refused job fails the compactor task, which closes the whole
/// `Db` (`dispatcher.rs`, `TaskMonitor::run`). So the gate starts at this floor before the
/// open.
pub(super) async fn stored_floor(admin: &slatedb::admin::Admin) -> Result<i64> {
    let manifest = admin.read_manifest(None).await?;
    let compactions = admin.read_compactions(None).await?;
    let jobs = compactions
        .iter()
        .flat_map(|compactions| compactions.recent_compactions())
        .map(|job| job.id().timestamp_ms() as i64)
        .max()
        .unwrap_or(i64::MIN);
    Ok(manifest.as_ref().map_or(i64::MIN, floor).max(jobs))
}

/// Raise `gate` to the floor of the stored state, before a writer opens on it. Return the floor.
/// The gate then starts at the later of its member's writer time and that floor.
pub(super) async fn raise_to_stored(admin: &slatedb::admin::Admin, gate: &Gate) -> Result<i64> {
    let stored = stored_floor(admin).await?;
    gate.floor(stored);
    Ok(stored)
}

/// The SlateDB clock of one writer `Db`: the writer time of its member, which starts at the stored
/// floor when the local clock is behind it and never steps back. While the local clock is behind,
/// it moves `AHEAD_RATE` of the monotonic time. Once the local clock passes it, it follows the
/// local clock.
///
/// Writes, flushes, checkpoints, the compactor, and GC read `now`. Sleeps and tickers use
/// SlateDB's default clock, which follows the monotonic clock. A step of the wall clock thus does
/// not move them.
///
/// A gate belongs to the term of its open. When that term ends, `now` stays at `last` and no batch
/// is admitted again. So a flush or a compaction that a stopped writer still runs takes no later
/// time. A gate with no clock, or with no term, follows its clock with no term check.
pub(in crate::node) struct Gate {
    clock: Option<Clock>,
    term: Option<u64>,
    default: DefaultSystemClock,
    last: Mutex<i64>,
    /// Tests: each admitted batch notifies the first and waits for the second before SlateDB
    /// gets it.
    #[cfg(test)]
    pub(super) hold: Mutex<Option<(Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>)>>,
}

impl std::fmt::Debug for Gate {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Gate")
            .field("term", &self.term)
            .field("last", &*self.last.lock().unwrap())
            .finish_non_exhaustive()
    }
}

/// The writer time of a member, and where it last followed the local clock or rose to a floor.
#[derive(Debug)]
struct Last {
    /// The last writer time, or the floor.
    time: i64,
    /// The time and the monotonic time when `time` last followed the local clock or rose to a
    /// floor. While the local clock is behind, the gate moves from there at `AHEAD_RATE`.
    base: (i64, i64),
}

impl Last {
    fn new(time: i64, monotonic: i64) -> Self {
        Self {
            time,
            base: (time, monotonic),
        }
    }

    /// Advance to the local time `now` at the monotonic time `monotonic`.
    fn advance(&mut self, now: i64, monotonic: i64) {
        let (base, base_monotonic) = self.base;
        let elapsed = monotonic.saturating_sub(base_monotonic).max(0);
        let ahead = base
            .saturating_add(elapsed * AHEAD_RATE.0 / AHEAD_RATE.1)
            .max(self.time);
        match now >= ahead {
            true => *self = Self::new(now, monotonic),
            false => self.time = ahead,
        }
    }

    /// Rise to the stored time `floor`.
    fn floor(&mut self, floor: i64, monotonic: i64) {
        if floor > self.time {
            *self = Self::new(floor, monotonic);
        }
    }
}

impl Gate {
    fn new(clock: Option<Clock>, term: Option<u64>) -> Self {
        let default = DefaultSystemClock::new();
        // A gate whose term ends before its first read still returns a valid time.
        let start = match &clock {
            Some(clock) => clock.advance(),
            None => default.now().timestamp_millis(),
        };
        Self {
            clock,
            term,
            default,
            last: Mutex::new(start),
            #[cfg(test)]
            hold: Mutex::default(),
        }
    }

    /// A clock that follows SlateDB's default clock, for tests that drive the materializer alone.
    #[cfg(test)]
    pub(in crate::node) fn unchecked() -> Arc<Self> {
        Arc::new(Self::new(None, None))
    }

    /// Return true while the term of this gate lasts. A gate with no term always lasts.
    pub(super) fn current(&self) -> bool {
        match (&self.clock, self.term) {
            (Some(clock), Some(term)) => clock.term().0 == Some(term),
            _ => true,
        }
    }

    /// Raise `last` to the stored time `tick`. Each later time is at or above it.
    pub(super) fn floor(&self, tick: i64) {
        if let Some(clock) = &self.clock {
            clock.raise(tick);
        }
        let mut last = self.last.lock().unwrap();
        *last = (*last).max(tick);
    }

    /// The time that SlateDB reads now, in milliseconds.
    ///
    /// The lead lock is held from the term check through the advance of `last`, so a stand-down
    /// comes wholly before or after the advance. Lock order: `Clock::lead`, then `Clock::time`,
    /// then `Gate::last`.
    fn read(&self) -> i64 {
        let Some(clock) = &self.clock else {
            let mut last = self.last.lock().unwrap();
            *last = (*last).max(self.default.now().timestamp_millis());
            return *last;
        };
        let Some(term) = self.term else {
            let now = clock.advance();
            let mut last = self.last.lock().unwrap();
            *last = (*last).max(now);
            return *last;
        };
        let lead = clock.lead.lock().unwrap();
        if lead.term == Some(term) {
            let now = clock.advance();
            let mut last = self.last.lock().unwrap();
            *last = (*last).max(now);
            return *last;
        }
        *self.last.lock().unwrap()
    }

    /// Wait until the materializer can write the next batch. After the term of the gate ends, no
    /// batch goes on: the call waits until the node stops the writer task.
    pub(in crate::node) async fn admit(&self) {
        if !self.current() {
            std::future::pending::<()>().await;
        }
        #[cfg(test)]
        {
            let hold = self.hold.lock().unwrap().clone();
            if let Some((reached, resume)) = hold {
                reached.notify_one();
                resume.notified().await;
            }
        }
    }
}

impl SystemClock for Gate {
    fn now(&self) -> chrono::DateTime<chrono::Utc> {
        chrono::DateTime::from_timestamp_millis(self.read()).unwrap_or_else(|| self.default.now())
    }

    fn sleep<'a>(
        &'a self,
        duration: Duration,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'a>> {
        self.default.sleep(duration)
    }

    fn ticker<'a>(&'a self, duration: Duration) -> SystemClockTicker<'a> {
        SystemClockTicker::new(&self.default, duration)
    }
}

#[cfg(test)]
#[path = "clock_tests.rs"]
mod tests;
