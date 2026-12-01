//! TEMPORARY G1 steady-tail diagnostics (not for merge).
//!
//! Each second, one `DIAG` line on stderr. Each stage prints
//! `name=count/avg_ms/max_ms/>=20/>=50/>=100`. Gauges print their value at the report or the
//! number of 50 ms samples that saw a flag. Host counters print per-second deltas.

use std::sync::atomic::{AtomicI64, AtomicU64, Ordering::Relaxed};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

pub struct Stat {
    name: &'static str,
    n: AtomicU64,
    sum_us: AtomicU64,
    max_us: AtomicU64,
    ge20: AtomicU64,
    ge50: AtomicU64,
    ge100: AtomicU64,
}

impl Stat {
    const fn new(name: &'static str) -> Self {
        Self {
            name,
            n: AtomicU64::new(0),
            sum_us: AtomicU64::new(0),
            max_us: AtomicU64::new(0),
            ge20: AtomicU64::new(0),
            ge50: AtomicU64::new(0),
            ge100: AtomicU64::new(0),
        }
    }

    pub fn since(&self, start: Instant) {
        self.observe(start.elapsed());
    }

    pub fn observe(&self, d: Duration) {
        let us = d.as_micros() as u64;
        self.n.fetch_add(1, Relaxed);
        self.sum_us.fetch_add(us, Relaxed);
        self.max_us.fetch_max(us, Relaxed);
        if us >= 20_000 {
            self.ge20.fetch_add(1, Relaxed);
        }
        if us >= 50_000 {
            self.ge50.fetch_add(1, Relaxed);
        }
        if us >= 100_000 {
            self.ge100.fetch_add(1, Relaxed);
        }
    }

    fn take(&self) -> String {
        let n = self.n.swap(0, Relaxed);
        let sum = self.sum_us.swap(0, Relaxed);
        let max = self.max_us.swap(0, Relaxed);
        let (a, b, c) = (
            self.ge20.swap(0, Relaxed),
            self.ge50.swap(0, Relaxed),
            self.ge100.swap(0, Relaxed),
        );
        let avg = if n > 0 {
            sum as f64 / n as f64 / 1000.0
        } else {
            0.0
        };
        format!(
            "{}={n}/{avg:.1}/{:.1}/{a}/{b}/{c}",
            self.name,
            max as f64 / 1000.0
        )
    }
}

/// gRPC KV write (Put, Txn, DeleteRange), end to end on the server.
pub static GRPC_WRITE: Stat = Stat::new("gw");
/// Time a write waited in `waiting_proposals` before it was proposed.
pub static DEFER: Stat = Stat::new("defer");
/// Proposal to client reply on the node.
pub static REPLY: Stat = Stat::new("reply");
/// One node event loop turn.
pub static LOOP: Stat = Stat::new("loop");
/// One Raft log job that writes entries (append + sync) on the log thread.
pub static LOG_JOB: Stat = Stat::new("logjob");
/// Raft log `fdatasync`.
pub static WAL_FSYNC: Stat = Stat::new("wal");
/// One apply worker job.
pub static APPLY_JOB: Stat = Stat::new("apply");
/// Object store PUT (whole object or multipart start).
pub static OBJ_PUT: Stat = Stat::new("oput");
/// Object store GET (to the first byte).
pub static OBJ_GET: Stat = Stat::new("oget");
/// Oversleep of a 10 ms tokio sleep: runtime scheduling lag.
pub static SCHED: Stat = Stat::new("sched");
/// Node loop select branches: events, peers, log completion, apply completion, writer, read, tick.
pub static B_EVENTS: Stat = Stat::new("b_ev");
pub static B_LOG: Stat = Stat::new("b_log");
pub static B_APPLY: Stat = Stat::new("b_apl");
pub static B_WRITER: Stat = Stat::new("b_wr");
pub static B_READ: Stat = Stat::new("b_rd");
pub static B_TICK: Stat = Stat::new("b_tick");

pub static OBJ_PUT_BYTES: AtomicU64 = AtomicU64::new(0);
/// Writes rejected at admission (`too many pending requests`, backlog full).
pub static REJECTS: AtomicU64 = AtomicU64::new(0);
/// Overlay bytes at the last apply.
pub static OVERLAY: AtomicI64 = AtomicI64::new(0);
pub static OVERLAY_MAX: AtomicI64 = AtomicI64::new(0);
/// Waiting proposals at the last loop turn.
pub static WAITING: AtomicI64 = AtomicI64::new(0);
pub static WAITING_MAX: AtomicI64 = AtomicI64::new(0);
/// Backlog causes seen at admission checks: apply lag, log jobs, log bytes, uncommitted,
/// pending half full.
pub static CAUSES: [AtomicU64; 5] = [
    AtomicU64::new(0),
    AtomicU64::new(0),
    AtomicU64::new(0),
    AtomicU64::new(0),
    AtomicU64::new(0),
];
/// 50 ms samples with apply paused for a base switch.
pub static APPLY_PAUSED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

pub fn overlay(bytes: u64) {
    OVERLAY.store(bytes as i64, Relaxed);
    OVERLAY_MAX.fetch_max(bytes as i64, Relaxed);
}

pub fn waiting(n: usize) {
    WAITING.store(n as i64, Relaxed);
    WAITING_MAX.fetch_max(n as i64, Relaxed);
}

/// Start the reporter once.
pub fn start() {
    static ONCE: std::sync::Once = std::sync::Once::new();
    ONCE.call_once(|| {
        std::thread::Builder::new()
            .name("diag".into())
            .spawn(report)
            .expect("diag thread");
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async {
                loop {
                    let t = Instant::now();
                    tokio::time::sleep(Duration::from_millis(10)).await;
                    SCHED.observe(t.elapsed().saturating_sub(Duration::from_millis(10)));
                }
            });
        }
    });
}

/// User plus system CPU of this process in clock ticks.
fn cpu_ticks() -> u64 {
    let s = std::fs::read_to_string("/proc/self/stat").unwrap_or_default();
    let rest = s.rsplit(')').next().unwrap_or("");
    let f: Vec<&str> = rest.split_whitespace().collect();
    // After the comm field: state is index 0, utime 11, stime 12.
    f.get(11).and_then(|v| v.parse::<u64>().ok()).unwrap_or(0)
        + f.get(12).and_then(|v| v.parse::<u64>().ok()).unwrap_or(0)
}

/// Device counters of the disk that holds the working directory: sectors written, write
/// I/Os, flushes, and milliseconds with I/O in progress.
fn disk() -> [u64; 4] {
    let device = std::env::var("DIAG_DISK").unwrap_or_else(|_| "sda".into());
    let text = std::fs::read_to_string("/proc/diskstats").unwrap_or_default();
    for line in text.lines() {
        let f: Vec<&str> = line.split_whitespace().collect();
        if f.len() > 18 && f[2] == device {
            let v = |i: usize| f[i].parse::<u64>().unwrap_or(0);
            // 7 writes completed, 9 sectors written, 12 ms doing I/O, 18 flushes completed.
            return [v(9), v(7), v(18), v(12)];
        }
    }
    [0; 4]
}

/// Process write bytes, and the total stall times of `/proc/pressure/io` (some, full) in µs.
fn host() -> [u64; 3] {
    let io = std::fs::read_to_string("/proc/self/io").unwrap_or_default();
    let wb = io
        .lines()
        .find_map(|l| l.strip_prefix("write_bytes: "))
        .and_then(|v| v.trim().parse().ok())
        .unwrap_or(0);
    let p = std::fs::read_to_string("/proc/pressure/io").unwrap_or_default();
    let total = |kind: &str| {
        p.lines()
            .find(|l| l.starts_with(kind))
            .and_then(|l| l.split("total=").nth(1))
            .and_then(|v| v.trim().parse().ok())
            .unwrap_or(0)
    };
    [wb, total("some"), total("full")]
}

fn report() {
    let stats = [
        &GRPC_WRITE,
        &DEFER,
        &REPLY,
        &LOOP,
        &LOG_JOB,
        &WAL_FSYNC,
        &APPLY_JOB,
        &OBJ_PUT,
        &OBJ_GET,
        &SCHED,
        &B_EVENTS,
        &B_LOG,
        &B_APPLY,
        &B_WRITER,
        &B_READ,
        &B_TICK,
    ];
    let mut paused = 0u32;
    let mut last = Instant::now();
    let (mut d0, mut h0, mut c0) = (disk(), host(), cpu_ticks());
    loop {
        std::thread::sleep(Duration::from_millis(50));
        if APPLY_PAUSED.load(Relaxed) {
            paused += 1;
        }
        if last.elapsed() < Duration::from_secs(1) {
            continue;
        }
        last = Instant::now();
        let t = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs_f64();
        let mut line = format!("DIAG t={t:.1}");
        for s in stats {
            line.push(' ');
            line.push_str(&s.take());
        }
        let (d1, h1, c1) = (disk(), host(), cpu_ticks());
        let causes: Vec<String> = CAUSES
            .iter()
            .map(|c| c.swap(0, Relaxed).to_string())
            .collect();
        line.push_str(&format!(
            " oput_mb={:.1} rej={} ovl_mb={} ovl_mb_max={} wait={} wait_max={} causes={} paused20={} \
             dev_mb={:.1} dev_w={} dev_fl={} dev_busy={} proc_mb={:.1} psi_some_ms={} psi_full_ms={}",
            OBJ_PUT_BYTES.swap(0, Relaxed) as f64 / 1e6,
            REJECTS.swap(0, Relaxed),
            OVERLAY.load(Relaxed) >> 20,
            OVERLAY_MAX.swap(OVERLAY.load(Relaxed), Relaxed) >> 20,
            WAITING.load(Relaxed),
            WAITING_MAX.swap(WAITING.load(Relaxed), Relaxed),
            causes.join(","),
            paused,
            (d1[0] - d0[0]) as f64 * 512.0 / 1e6,
            d1[1] - d0[1],
            d1[2] - d0[2],
            d1[3] - d0[3],
            (h1[0] - h0[0]) as f64 / 1e6,
            (h1[1] - h0[1]) / 1000,
            (h1[2] - h0[2]) / 1000,
        ));
        line.push_str(&format!(" cpu={:.2}", (c1 - c0) as f64 / 100.0));
        (d0, h0, c0) = (d1, h1, c1);
        paused = 0;
        eprintln!("{line}");
    }
}
