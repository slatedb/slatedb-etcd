//! Skewed wall clocks in the shared schedules (#151). See "Clocks" in `docs/shared-state.md`.
//!
//! Each member reads the machine clock plus its own offset. A skewed schedule moves the offsets
//! at fixed steps: a member runs ahead or behind, and its clock steps forward or back while it
//! leads. The offsets take no random number of the schedule, so a skewed schedule runs the same
//! steps as the plain schedule of its seed.

use super::*;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;

/// The wall clock offsets of a skewed schedule, in milliseconds: one hour and two minutes, as
/// in `clock_skew_tests`, ahead and behind, and the machine time.
const OFFSETS: [i64; 5] = [3_600_000, 120_000, -3_600_000, -120_000, 0];

/// A step of a wall clock that keeps its offset, in milliseconds.
const STEP_MS: i64 = 10_000;

/// The least lead that the checks count, in milliseconds. It is far above the run time of a
/// schedule.
const LEAD_MS: i64 = 60_000;

/// The machine clock, in milliseconds since the Unix epoch.
fn machine_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

/// The wall clocks of the members, and the stored writer time that the checks saw.
pub(super) struct Skews {
    /// The offset of each member's wall clock from the machine clock, in milliseconds.
    offsets: BTreeMap<u64, Arc<AtomicI64>>,
    random: u64,
    /// The latest stored writer time. `None` before the first check.
    stored: Option<i64>,
    /// Checks that read a stored writer time at least `LEAD_MS` ahead of the machine clock.
    ahead: u64,
    /// Writer opens of a member whose wall clock was at least `LEAD_MS` behind the stored time.
    behind: u64,
    /// GC runs of an open writer whose wall clock was at least `LEAD_MS` ahead of the stored
    /// time: the clock moved ahead during the term, and no flush stored the new time yet.
    jumped: u64,
}

impl Skews {
    pub(super) fn new(seed: u64) -> Self {
        Self {
            offsets: BTreeMap::new(),
            // Another stream than the schedule, which starts at `seed.max(1)`.
            random: seed.max(1).wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1,
            stored: None,
            ahead: 0,
            behind: 0,
            jumped: 0,
        }
    }

    fn choose(&mut self, count: usize) -> usize {
        self.random ^= self.random << 13;
        self.random ^= self.random >> 7;
        self.random ^= self.random << 17;
        (self.random % count as u64) as usize
    }

    /// The wall clock of member `id`. It keeps its offset across restarts of the member.
    pub(super) fn clock(&mut self, id: u64) -> shared::Millis {
        let offset = self.offsets.entry(id).or_default().clone();
        Arc::new(move || machine_ms() + offset.load(Ordering::SeqCst))
    }

    /// Milliseconds that the wall clock of member `id` is ahead of the last stored writer time.
    fn lead(&self, id: u64) -> i64 {
        let offset = self
            .offsets
            .get(&id)
            .map_or(0, |offset| offset.load(Ordering::SeqCst));
        (machine_ms() + offset).saturating_sub(self.stored.unwrap_or(i64::MAX))
    }

    /// Move the wall clock of one of `members` voters, half of the time that of `leader`. Return
    /// the member and its new offset.
    fn step(&mut self, members: u64, leader: Option<u64>) -> (u64, i64) {
        let id = match leader {
            Some(leader) if self.choose(2) == 0 => leader,
            _ => self.choose(members as usize) as u64 + 1,
        };
        let old = self.offsets.entry(id).or_default().load(Ordering::SeqCst);
        let new = match self.choose(OFFSETS.len() + 2) {
            pick if pick < OFFSETS.len() => OFFSETS[pick],
            pick if pick == OFFSETS.len() => old + STEP_MS,
            _ => old - STEP_MS,
        };
        self.offsets[&id].store(new, Ordering::SeqCst);
        (id, new)
    }
}

impl Simulation {
    /// Move the wall clock of one member. A writer that is open on that member reads the new
    /// time at its next step.
    pub(super) fn skew(&mut self) {
        let (id, offset) = self.skews.step(self.members, self.leader());
        self.trace.push(format!("skew {id} {offset}"));
    }

    /// Check that the stored writer time did not go back: the latest of `last_l0_clock_tick`,
    /// the newest L0 SST ID, and the newest compaction job ID. A failed read checks nothing.
    pub(super) async fn check_stored_time(&mut self) {
        let Some(node) = self.nodes.values().next() else {
            return;
        };
        let Ok(stored) = node.dst_stored_time().await else {
            return;
        };
        if let Some(last) = self.skews.stored {
            assert!(
                stored >= last,
                "seed {}: the stored writer time went back from {last} to {stored}",
                self.seed
            );
        }
        self.skews.stored = Some(stored);
        self.skews.ahead += u64::from(stored.saturating_sub(machine_ms()) >= LEAD_MS);
    }

    /// Check that SlateDB refused no time of writer `id`. Each writer starts at the stored time,
    /// also with a wall clock behind it.
    pub(super) fn check_fault(&self, id: u64, fault: shared::Fault, error: &anyhow::Error) {
        assert!(
            fault != shared::Fault::Clock,
            "seed {}: SlateDB refused a time of writer {id}: {error:#}",
            self.seed
        );
    }

    /// Count a writer open of member `id` whose wall clock is behind the stored writer time.
    pub(super) fn note_open(&mut self, id: u64) {
        let behind = self.nodes[&id].writer.clock().status()["behind_ms"].as_i64();
        self.skews.behind += u64::from(behind.is_some_and(|behind| behind >= LEAD_MS));
    }

    /// The last event of a skewed schedule: how often the skew reached the writer.
    pub(super) fn skew_summary(&self) -> String {
        let Skews {
            ahead,
            behind,
            jumped,
            ..
        } = self.skews;
        format!("skew checks ahead {ahead} opens behind {behind} collections jumped {jumped}")
    }

    /// Run GC once on the shared database, after its minimum age. GC runs in the writer `Db`, so
    /// it reads the writer clock. With a fast clock, each object looks older by the lead.
    ///
    /// The open writer of the leader runs it at its own clock, which a wall clock step ahead
    /// moves at once. With no open writer, GC runs at the least time of a writer that opens now.
    pub(super) async fn collect_garbage(&mut self, writers: &BTreeMap<u64, shared::DstWriter>) {
        let Some(node) = self.nodes.values().next() else {
            return;
        };
        let open = self
            .leader()
            .and_then(|leader| Some((leader, writers.get(&leader)?.admin()?)));
        let admin = match open {
            Some((leader, admin)) => {
                self.skews.jumped += u64::from(self.skews.lead(leader) >= LEAD_MS);
                admin
            }
            None => {
                let admin = node.dst_writer_admin().await;
                Arc::new(admin.expect("GC reads the stored writer time"))
            }
        };
        let directory = slatedb::config::GarbageCollectorDirectoryOptions {
            interval: None,
            min_age: std::time::Duration::from_millis(200),
            dry_run: false,
        };
        let options = slatedb::config::GarbageCollectorOptions {
            manifest_options: Some(directory),
            compacted_options: Some(directory),
            ..Default::default()
        };
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
        let _ = admin.run_gc_once(options).await;
        self.trace.push("gc".into());
        self.drive().await;
    }
}

/// The shared schedules with skewed wall clocks. A member runs up to one hour ahead of or behind
/// the machine clock, and its clock steps forward and back while it leads. SlateDB must refuse no
/// writer time, the stored writer time must not go back, and each member must reach the last
/// commit with the reference state, as in the plain schedules.
///
/// Wall clocks do not belong to the schedule, so the skewed schedule must take the same steps
/// as the plain schedule of its seed. A writer step that fails only with skew shows here.
///
/// The default seeds must also reach each skewed case. Other seeds, from
/// `SLATEDB_DST_CLOCK_SEEDS`, need not, so each seed replays alone.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shared_store_schedules_with_skewed_clocks() {
    let chosen = std::env::var("SLATEDB_DST_CLOCK_SEEDS").ok();
    let seeds = chosen.clone().unwrap_or_else(|| "1,4,8".into());
    // Over all seeds: checks of a stored time ahead of the machine clock, writer opens behind the
    // stored time, and GC runs after a clock step ahead that no flush stored.
    let mut reached = [0, 0, 0];
    for seed in seeds.split(',').map(|s| s.parse::<u64>().unwrap()) {
        let plain = Simulation::run_shared(seed, RaftTiming::default(), false).await;
        let mut skewed = Simulation::run_shared(seed, RaftTiming::default(), true).await;
        let summary = skewed.last().unwrap().clone();
        eprintln!("clock DST seed {seed}: {} events, {summary}", skewed.len());
        let counts = summary
            .split(' ')
            .filter_map(|word| word.parse::<u64>().ok());
        for (sum, count) in reached.iter_mut().zip(counts) {
            *sum += count;
        }
        skewed.retain(|event| !event.starts_with("skew "));
        assert_eq!(
            plain, skewed,
            "seed {seed}: skewed clocks changed the schedule"
        );
    }
    assert!(
        chosen.is_some() || reached.iter().all(|count| *count > 0),
        "the default seeds miss a case: {reached:?} checks ahead, opens behind, collections jumped"
    );
}
