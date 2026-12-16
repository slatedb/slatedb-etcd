//! Locks that measure how long callers wait for them and hold them.
//!
//! Most locks of a member are blocking locks on Tokio workers. A long hold blocks every worker
//! that waits for the lock, and with an embedding host these are the host's workers. The
//! wrappers here record the wait and the hold of each acquisition in two histograms, by lock
//! name and mode. A hold longer than `SLOW_HOLD` also logs a warning, at most once per
//! `WARN_EVERY` for each lock.
//!
//! The meters are process-wide, like the read path counters. Embedded members of one process
//! share them. Each meter is a handle resolved once, so an acquisition does not look up labels.
//!
//! A poisoned mutex stays usable: the guarded values change only in short steps that cannot
//! leave them broken. The read-write lock comes from `parking_lot`, which has no poisoning.

use std::ops::{Deref, DerefMut};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{LazyLock, PoisonError};
use std::time::{Duration, Instant};

use anyhow::Result;
use prometheus::{exponential_buckets, Histogram, HistogramOpts, HistogramVec, Registry};

/// A hold above this time logs a warning.
const SLOW_HOLD: Duration = Duration::from_millis(1);
/// The shortest interval between two warnings for one lock.
const WARN_EVERY: Duration = Duration::from_secs(10);
/// A sampled acquisition records one in this many acquisitions of each thread.
const SAMPLE_EVERY: u32 = 64;

/// The measured locks. A closed set keeps the label values fixed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Name {
    /// The rows of one overlay segment of a shared-mode member.
    OverlayRows,
    /// The ordered set of current keys that counts a Range.
    KeyOrder,
    /// The applied view for serializable point reads.
    LocalRead,
    /// The cached client channel of each peer for forwarded requests.
    ForwardChannels,
    /// The peers whose cached forwarding channel failed.
    ForwardFailed,
}

impl Name {
    const ALL: [Self; 5] = [
        Self::OverlayRows,
        Self::KeyOrder,
        Self::LocalRead,
        Self::ForwardChannels,
        Self::ForwardFailed,
    ];

    fn label(self) -> &'static str {
        match self {
            Self::OverlayRows => "overlay_rows",
            Self::KeyOrder => "key_order",
            Self::LocalRead => "local_read",
            Self::ForwardChannels => "forward_channels",
            Self::ForwardFailed => "forward_failed",
        }
    }

    /// The modes of the lock: a mutex has one, a read-write lock has two.
    fn modes(self) -> &'static [Mode] {
        match self {
            Self::OverlayRows | Self::KeyOrder | Self::LocalRead => &[Mode::Read, Mode::Write],
            Self::ForwardChannels | Self::ForwardFailed => &[Mode::Exclusive],
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Mode {
    Read,
    Write,
    Exclusive,
}

impl Mode {
    fn label(self) -> &'static str {
        match self {
            Self::Read => "read",
            Self::Write => "write",
            Self::Exclusive => "exclusive",
        }
    }
}

/// The wait and hold histograms of one lock in one mode.
pub(crate) struct Meter {
    name: Name,
    mode: Mode,
    pub(crate) wait: Histogram,
    pub(crate) hold: Histogram,
}

pub(crate) struct Meters {
    wait: HistogramVec,
    hold: HistogramVec,
    /// `[name][mode]`. Only the modes of each lock have a meter.
    locks: Vec<[Option<Meter>; 3]>,
    /// The time from queueing a client request to the Raft owner to its handling.
    pub(crate) owner_queue: Histogram,
    /// The time from queueing an apply job to the start of its execution.
    pub(crate) apply_queue: Histogram,
    /// The time of the last slow-hold warning of each lock, in microseconds after `START`.
    warned: [AtomicU64; Name::ALL.len()],
}

/// The buckets of every histogram here: 1 µs to about 1 s, by factors of 4.
fn buckets() -> Result<Vec<f64>> {
    Ok(exponential_buckets(1e-6, 4.0, 11)?)
}

impl Meters {
    fn new() -> Result<Self> {
        let vec = |name: &str, help: &str| {
            HistogramVec::new(
                HistogramOpts::new(name, help).buckets(buckets()?),
                &["lock", "mode"],
            )
            .map_err(anyhow::Error::from)
        };
        let wait = vec(
            "slatedb_etcd_lock_wait_duration_seconds",
            "Time that callers in this process waited to acquire a measured lock.",
        )?;
        let hold = vec(
            "slatedb_etcd_lock_hold_duration_seconds",
            "Time that callers in this process held a measured lock.",
        )?;
        let queue = |name: &str, help: &str| {
            Histogram::with_opts(HistogramOpts::new(name, help).buckets(buckets()?))
                .map_err(anyhow::Error::from)
        };
        let locks = Name::ALL
            .iter()
            .map(|&name| {
                let mut meters = [None, None, None];
                for &mode in name.modes() {
                    let labels = [name.label(), mode.label()];
                    meters[mode as usize] = Some(Meter {
                        name,
                        mode,
                        wait: wait.with_label_values(&labels),
                        hold: hold.with_label_values(&labels),
                    });
                }
                meters
            })
            .collect();
        Ok(Self {
            locks,
            wait,
            hold,
            owner_queue: queue(
                "slatedb_etcd_owner_queue_wait_duration_seconds",
                "Time from queueing a client request to the Raft owner of a member in this \
                 process to its handling.",
            )?,
            apply_queue: queue(
                "slatedb_etcd_apply_queue_wait_duration_seconds",
                "Time from queueing an apply job of a member in this process to its start.",
            )?,
            warned: [const { AtomicU64::new(0) }; Name::ALL.len()],
        })
    }

    /// Add the lock and queue meters to a member registry.
    pub(crate) fn register(&self, registry: &Registry) -> Result<()> {
        registry.register(Box::new(self.wait.clone()))?;
        registry.register(Box::new(self.hold.clone()))?;
        registry.register(Box::new(self.owner_queue.clone()))?;
        registry.register(Box::new(self.apply_queue.clone()))?;
        Ok(())
    }

    fn meter(&self, name: Name, mode: Mode) -> &Meter {
        self.locks[name as usize][mode as usize]
            .as_ref()
            .expect("each lock has a meter for its modes")
    }

    /// Log a slow hold, at most once per `WARN_EVERY` for each lock.
    fn slow(&self, meter: &Meter, held: Duration) {
        static START: LazyLock<Instant> = LazyLock::new(Instant::now);
        // Zero means no warning yet, so the clock starts at one microsecond.
        let now = START.elapsed().as_micros() as u64 + 1;
        let warned = &self.warned[meter.name as usize];
        let last = warned.load(Ordering::Relaxed);
        if last != 0 && now - last < WARN_EVERY.as_micros() as u64 {
            return;
        }
        if warned
            .compare_exchange(last, now, Ordering::Relaxed, Ordering::Relaxed)
            .is_ok()
        {
            tracing::warn!(
                lock = meter.name.label(),
                mode = meter.mode.label(),
                held_us = held.as_micros() as u64,
                "a lock was held for more than 1 ms; this blocks the threads that wait for it"
            );
        }
    }
}

pub(crate) static METERS: LazyLock<Meters> =
    LazyLock::new(|| Meters::new().expect("lock meter options are valid"));

/// Record the time from `queued` to now in `histogram`.
pub(crate) fn queued(histogram: &Histogram, queued: Instant) {
    histogram.observe(queued.elapsed().as_secs_f64());
}

/// Return true for one in `SAMPLE_EVERY` calls on this thread.
fn sampled() -> bool {
    thread_local! { static CALLS: std::cell::Cell<u32> = const { std::cell::Cell::new(0) }; }
    CALLS.with(|calls| {
        let n = calls.get().wrapping_add(1);
        calls.set(n);
        n % SAMPLE_EVERY == 0
    })
}

/// A guard that records its hold time when it drops.
pub(crate) struct Guard<G> {
    /// `None` only after `unlock_fair`.
    guard: Option<G>,
    /// The meter and the time of the acquisition. `None` for an acquisition that a sample
    /// skipped.
    held: Option<(&'static Meter, Instant)>,
}

impl<G> Guard<G> {
    fn acquire(name: Name, mode: Mode, sample: bool, lock: impl FnOnce() -> G) -> Self {
        if sample && !sampled() {
            return Self {
                guard: Some(lock()),
                held: None,
            };
        }
        let meter = METERS.meter(name, mode);
        let start = Instant::now();
        let guard = lock();
        let since = Instant::now();
        meter.wait.observe((since - start).as_secs_f64());
        Self {
            guard: Some(guard),
            held: Some((meter, since)),
        }
    }

    /// Record the hold since the acquisition.
    fn release(&mut self) {
        if let Some((meter, since)) = self.held.take() {
            let held = since.elapsed();
            meter.hold.observe(held.as_secs_f64());
            if held > SLOW_HOLD {
                METERS.slow(meter, held);
            }
        }
    }
}

impl<'a, T> Guard<parking_lot::RwLockReadGuard<'a, T>> {
    /// Unlock and hand the lock to a waiting writer, if one waits. A plain unlock lets this
    /// thread or another reader take the lock again before the woken writer runs.
    pub(crate) fn unlock_fair(mut self) {
        self.release();
        if let Some(guard) = self.guard.take() {
            parking_lot::RwLockReadGuard::unlock_fair(guard);
        }
    }
}

impl<'a, T> Guard<parking_lot::RwLockWriteGuard<'a, T>> {
    /// Hand the lock to the threads that wait for it, if any, and take it again. A plain
    /// unlock lets this thread take the lock again before the woken readers run. The step
    /// before the bump counts as one hold, and the time to take the lock again as one wait.
    pub(crate) fn bump(&mut self) {
        let meter = self.held.map(|(meter, _)| meter);
        self.release();
        let guard = self
            .guard
            .as_mut()
            .expect("a guard is present until it unlocks");
        let start = Instant::now();
        parking_lot::RwLockWriteGuard::bump(guard);
        if let Some(meter) = meter {
            let since = Instant::now();
            meter.wait.observe((since - start).as_secs_f64());
            self.held = Some((meter, since));
        }
    }
}

impl<G: Deref> Deref for Guard<G> {
    type Target = G::Target;

    fn deref(&self) -> &G::Target {
        self.guard
            .as_ref()
            .expect("a guard is present until it unlocks")
    }
}

impl<G: DerefMut> DerefMut for Guard<G> {
    fn deref_mut(&mut self) -> &mut G::Target {
        self.guard
            .as_mut()
            .expect("a guard is present until it unlocks")
    }
}

impl<G> Drop for Guard<G> {
    fn drop(&mut self) {
        self.release();
    }
}

/// A std mutex with wait and hold meters.
pub(crate) struct Mutex<T> {
    inner: std::sync::Mutex<T>,
    name: Name,
}

impl<T> Mutex<T> {
    pub(crate) fn new(name: Name, value: T) -> Self {
        debug_assert_eq!(name.modes(), [Mode::Exclusive]);
        Self {
            inner: std::sync::Mutex::new(value),
            name,
        }
    }

    pub(crate) fn lock(&self) -> Guard<std::sync::MutexGuard<'_, T>> {
        Guard::acquire(self.name, Mode::Exclusive, false, || {
            self.inner.lock().unwrap_or_else(PoisonError::into_inner)
        })
    }
}

/// A read-write lock with wait and hold meters for each mode.
///
/// It is a `parking_lot` lock. Its guards can hand the lock to the waiting threads between the
/// steps of a long task: see `Guard::unlock_fair` and `Guard::bump`. The std lock has no such
/// handoff.
pub(crate) struct RwLock<T> {
    inner: parking_lot::RwLock<T>,
    name: Name,
}

impl<T> RwLock<T> {
    pub(crate) fn new(name: Name, value: T) -> Self {
        debug_assert_eq!(name.modes(), [Mode::Read, Mode::Write]);
        Self {
            inner: parking_lot::RwLock::new(value),
            name,
        }
    }

    pub(crate) fn read(&self) -> Guard<parking_lot::RwLockReadGuard<'_, T>> {
        Guard::acquire(self.name, Mode::Read, false, || self.inner.read())
    }

    /// Like `read`, but measure only one in `SAMPLE_EVERY` acquisitions of this thread. Use it
    /// where a caller takes the lock once per row.
    pub(crate) fn read_sampled(&self) -> Guard<parking_lot::RwLockReadGuard<'_, T>> {
        Guard::acquire(self.name, Mode::Read, true, || self.inner.read())
    }

    pub(crate) fn write(&self) -> Guard<parking_lot::RwLockWriteGuard<'_, T>> {
        Guard::acquire(self.name, Mode::Write, false, || self.inner.write())
    }

    /// Tests: whether a thread holds the lock.
    #[cfg(test)]
    pub(crate) fn is_locked(&self) -> bool {
        self.inner.is_locked()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn counts(meter: &Meter) -> (u64, u64) {
        (meter.wait.get_sample_count(), meter.hold.get_sample_count())
    }

    #[test]
    fn each_acquisition_records_its_wait_and_hold() {
        let meter = METERS.meter(Name::ForwardFailed, Mode::Exclusive);
        let lock = Mutex::new(Name::ForwardFailed, 0);
        let before = counts(meter);
        let hold_before = meter.hold.get_sample_sum();
        {
            let mut value = lock.lock();
            *value += 1;
            std::thread::sleep(Duration::from_millis(2));
        }
        assert_eq!(*lock.lock(), 1);
        // Other tests can take locks of this name at the same time, never fewer.
        let after = counts(meter);
        assert!(after.0 - before.0 >= 2 && after.1 - before.1 >= 2);
        assert!(meter.hold.get_sample_sum() - hold_before >= 0.002);
    }

    #[test]
    fn a_waiting_caller_records_the_hold_of_the_other() {
        let meter = METERS.meter(Name::LocalRead, Mode::Read);
        let lock = std::sync::Arc::new(RwLock::new(Name::LocalRead, ()));
        let before = meter.wait.get_sample_sum();
        let writer = lock.write();
        let reader = std::thread::spawn({
            let lock = lock.clone();
            move || drop(lock.read())
        });
        std::thread::sleep(Duration::from_millis(20));
        drop(writer);
        reader.join().unwrap();
        // Other tests can add short waits, but none as long as this one.
        assert!(meter.wait.get_sample_sum() - before >= 0.015);
    }

    #[test]
    fn sampled_reads_record_one_in_sample_every() {
        let lock = RwLock::new(Name::OverlayRows, ());
        let meter = METERS.meter(Name::OverlayRows, Mode::Read);
        // The counter is per thread, so this thread's reads are the only sampled ones here.
        let recorded = std::thread::spawn(move || {
            let before = meter.hold.get_sample_count();
            for _ in 0..SAMPLE_EVERY * 4 {
                drop(lock.read_sampled());
            }
            meter.hold.get_sample_count() - before
        })
        .join()
        .unwrap();
        // Other threads can record overlay reads at the same time, never fewer.
        assert!(recorded >= 4, "{recorded}");
    }

    #[test]
    fn a_bump_records_each_step_as_one_hold() {
        let meter = METERS.meter(Name::KeyOrder, Mode::Write);
        let lock = RwLock::new(Name::KeyOrder, 0);
        let before = counts(meter);
        let mut value = lock.write();
        for _ in 0..2 {
            *value += 1;
            value.bump();
        }
        drop(value);
        assert_eq!(*lock.read(), 2);
        // Other tests can take locks of this name at the same time, never fewer.
        let after = counts(meter);
        assert!(after.0 - before.0 >= 3 && after.1 - before.1 >= 3);
    }

    /// A fair unlock hands the lock to a waiting writer before the reader can take it again.
    #[test]
    fn a_fair_unlock_lets_a_waiting_writer_in_first() {
        let lock = std::sync::Arc::new(RwLock::new(Name::LocalRead, false));
        let reader = lock.read();
        let writer = std::thread::spawn({
            let lock = lock.clone();
            move || *lock.write() = true
        });
        // Let the writer start to wait.
        std::thread::sleep(Duration::from_millis(50));
        reader.unlock_fair();
        assert!(
            *lock.read(),
            "the reader took the lock again before the writer"
        );
        writer.join().unwrap();
    }

    #[test]
    fn a_poisoned_lock_stays_usable() {
        let lock = std::sync::Arc::new(Mutex::new(Name::ForwardChannels, 1));
        let poisoner = lock.clone();
        let _ = std::thread::spawn(move || {
            let _guard = poisoner.lock();
            panic!("poison the lock");
        })
        .join();
        assert_eq!(*lock.lock(), 1);
    }

    #[test]
    fn each_lock_and_mode_has_one_series() {
        let registry = Registry::new();
        METERS.register(&registry).unwrap();
        let families = registry.gather();
        let series = |name: &str| {
            let family = families.iter().find(|f| f.name() == name).unwrap();
            let mut labels: Vec<String> = family
                .get_metric()
                .iter()
                .map(|m| {
                    let l = m.get_label();
                    format!("{}/{}", l[0].value(), l[1].value())
                })
                .collect();
            labels.sort();
            labels
        };
        let expected = [
            "forward_channels/exclusive",
            "forward_failed/exclusive",
            "key_order/read",
            "key_order/write",
            "local_read/read",
            "local_read/write",
            "overlay_rows/read",
            "overlay_rows/write",
        ];
        assert_eq!(series("slatedb_etcd_lock_wait_duration_seconds"), expected);
        assert_eq!(series("slatedb_etcd_lock_hold_duration_seconds"), expected);
    }
}
