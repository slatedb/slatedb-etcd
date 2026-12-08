//! The SlateDB clock of the shared writer: never below the stored time, and moving at half speed
//! while the local clock is behind it.

use super::super::tests::eventually;
use super::*;

/// The wall clock at the start of each test, near the real time.
const START: i64 = 1_800_000_000_000;

/// A test wall clock and a test monotonic clock.
#[derive(Clone, Default)]
struct Time(Arc<AtomicI64>, Arc<AtomicI64>);

impl Time {
    /// Step the wall clock to `ms`. The monotonic clock does not move.
    fn set(&self, ms: i64) {
        self.0.store(ms, Ordering::SeqCst);
    }

    /// Let `ms` pass: both clocks move.
    fn advance(&self, ms: i64) {
        self.0.fetch_add(ms, Ordering::SeqCst);
        self.1.fetch_add(ms, Ordering::SeqCst);
    }

    /// Use these clocks in `clock`.
    fn drive(&self, clock: &mut Clock) {
        let (wall, monotonic) = (self.0.clone(), self.1.clone());
        clock.now_ms = Arc::new(move || wall.load(Ordering::SeqCst));
        clock.monotonic_ms = Arc::new(move || monotonic.load(Ordering::SeqCst));
    }
}

/// The clock of a member that leads term 2, on a test wall clock at `START`.
fn leader() -> (Clock, Time) {
    let time = Time::default();
    time.set(START);
    let mut clock = Clock::system(None);
    time.drive(&mut clock);
    clock.lead(2);
    (clock, time)
}

fn read(gate: &Gate) -> i64 {
    gate.now().timestamp_millis()
}

/// A shared `Db` on `store` with `gate` as its clock.
async fn open(
    store: &Arc<dyn slatedb::object_store::ObjectStore>,
    gate: &Arc<Gate>,
) -> Arc<slatedb::Db> {
    open_with(store, gate, crate::state::slatedb_settings()).await
}

/// A shared `Db` on `store` with `gate` as its clock and `settings`.
async fn open_with(
    store: &Arc<dyn slatedb::object_store::ObjectStore>,
    gate: &Arc<Gate>,
    settings: slatedb::config::Settings,
) -> Arc<slatedb::Db> {
    let db = slatedb::Db::builder("state", store.clone())
        .with_settings(settings)
        .with_system_clock(gate.clone())
        .build()
        .await
        .unwrap();
    Arc::new(db)
}

fn batch(seq: u64) -> Arc<crate::WriteBatch> {
    let mut batch = crate::WriteBatch::new();
    batch.put(format!("key-{seq}"), "value");
    batch.put(b"meta/applied", seq.to_be_bytes());
    Arc::new(batch)
}

/// Write batch `seq` through the materializer.
async fn write(db: &Arc<slatedb::Db>, gate: &Arc<Gate>, seq: u64) {
    let mut overlay = crate::state::overlay::Overlay::new(seq - 1);
    let progress = Arc::new(Progress::new(seq - 1));
    let queue = overlay.queue();
    let task = tokio::spawn(materialize(
        crate::state::shared::WriterDb::shared(db.clone()),
        queue,
        progress.clone(),
        gate.clone(),
        0,
    ));
    overlay.push(seq, batch(seq));
    progress.wait_written(seq).await.unwrap();
    task.abort();
}

/// The clock follows the wall clock and never steps back. At a floor above the wall clock it moves
/// at half speed until the wall clock passes it.
#[tokio::test]
async fn the_clock_never_steps_back_and_slows_at_a_floor() {
    let (clock, time) = leader();
    let gate = clock.gate().await;
    assert_eq!(read(&gate), START);
    time.advance(100);
    assert_eq!(read(&gate), START + 100);
    time.set(START + 100 - 60_000);
    assert_eq!(read(&gate), START + 100, "the clock stepped back");
    // A stored floor one hour ahead. The clock starts there and moves at half speed.
    time.set(START + 100);
    gate.floor(START + 3_600_000);
    assert_eq!(read(&gate), START + 3_600_000);
    time.advance(1_000);
    assert_eq!(read(&gate), START + 3_600_500);
    time.advance(1_000);
    assert_eq!(read(&gate), START + 3_601_000);
    // The wall clock passes it, and the clock follows the wall clock again.
    time.set(START + 3_601_005);
    assert_eq!(read(&gate), START + 3_601_005);
    time.advance(10);
    assert_eq!(read(&gate), START + 3_601_015);
}

/// Issue #299: a lead of the stored time ends. The writer clock stays ahead of the wall clock
/// for twice the lead, and then follows it.
#[tokio::test]
async fn a_lead_ends_after_twice_its_length() {
    let (clock, time) = leader();
    let gate = clock.gate().await;
    gate.floor(START + 120_000);
    time.advance(239_000);
    assert_eq!(
        read(&gate),
        START + 239_500,
        "the clock left the lead early"
    );
    time.advance(1_000);
    assert_eq!(read(&gate), START + 240_000);
    time.advance(1_000);
    assert_eq!(
        read(&gate),
        START + 241_000,
        "the clock did not follow the wall clock"
    );
}

/// The lag of the local clock behind the stored time shows in `/status`.
#[tokio::test]
async fn the_status_shows_how_far_the_local_clock_is_behind() {
    let (clock, _) = leader();
    clock.note_stored(START + 60_000);
    assert_eq!(clock.status()["behind_ms"], 60_000);
    clock.note_stored(START - 60_000);
    assert_eq!(clock.status()["behind_ms"], 0);
    clock.note_stored(i64::MIN);
    assert_eq!(clock.status()["behind_ms"], 0);
}

/// A member that does not lead gets no gate until it leads. A gate belongs to its term.
#[tokio::test]
async fn a_gate_belongs_to_the_term_of_its_open() {
    let (clock, time) = leader();
    clock.stand_down();
    let waiting = tokio::time::timeout(Duration::from_millis(300), clock.gate()).await;
    assert!(waiting.is_err(), "a member that does not lead got a gate");
    clock.lead(3);
    let gate = clock.gate().await;
    assert!(gate.current());
    tokio::time::timeout(Duration::from_secs(1), gate.admit())
        .await
        .expect("the leader waited");
    // A new term ends the gate. Its clock stays at its last time, and no batch goes on.
    let last = read(&gate);
    clock.lead(4);
    time.advance(10_000);
    assert!(!gate.current());
    assert_eq!(read(&gate), last);
    let admitted = tokio::time::timeout(Duration::from_millis(200), gate.admit()).await;
    assert!(admitted.is_err(), "a batch went on after its term ended");
}

/// A clock that no node manages, as in a test of the writer alone, follows its wall clock.
#[tokio::test]
async fn an_unmanaged_clock_follows_its_wall_clock() {
    let time = Time::default();
    time.set(START);
    let mut clock = Clock::system(None);
    time.drive(&mut clock);
    let gate = clock.gate().await;
    assert!(gate.current());
    time.advance(5);
    assert_eq!(read(&gate), START + 5);
}

/// A leader whose clock is one hour behind the stored writer time writes at once. Its writes,
/// flushes, and compaction jobs take the stored time, and SlateDB accepts them. A later leader
/// with a correct clock writes at once too.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_leader_behind_the_stored_time_writes_at_once() {
    use slatedb::compactor::{CompactionSpec, SourceId};
    let store: Arc<dyn slatedb::object_store::ObjectStore> =
        Arc::new(slatedb::object_store::memory::InMemory::new());
    let admin = |gate: &Arc<Gate>| {
        slatedb::admin::Admin::builder("state", store.clone())
            .with_system_clock(gate.clone())
            .build()
    };
    // A fast leader, one hour ahead, writes, flushes, and adds a compaction job.
    let (fast, time) = leader();
    time.set(START + 3_600_000);
    let gate = fast.gate().await;
    let db = open(&store, &gate).await;
    write(&db, &gate, 1).await;
    db.flush().await.unwrap();
    let manifest = db.manifest();
    let sources = manifest.l0().iter().map(|view| SourceId::SstView(view.id));
    let spec = CompactionSpec::new(sources.collect(), 0);
    admin(&gate).submit_compaction(spec).await.unwrap();
    db.close().await.unwrap();

    // A leader with a correct clock opens above the stored floor and writes at once.
    let (next, _) = leader();
    let gate = next.gate().await;
    let stored = stored_floor(&admin(&gate)).await.unwrap();
    assert!(stored >= START + 3_600_000, "{}", stored - START);
    gate.floor(stored);
    let db = open(&store, &gate).await;
    let written = tokio::time::timeout(Duration::from_secs(10), write(&db, &gate, 2));
    written.await.expect("the write waited for the clock");
    db.flush().await.unwrap();
    let manifest = admin(&gate).read_manifest(None).await.unwrap().unwrap();
    let spec = CompactionSpec::new(
        manifest
            .l0()
            .iter()
            .map(|view| SourceId::SstView(view.id))
            .collect(),
        0,
    );
    admin(&gate)
        .submit_compaction(spec)
        .await
        .expect("SlateDB refused a job at the stored time");
    assert!(db.status().close_reason.is_none());
    db.close().await.unwrap();
    let manifest = admin(&gate).read_manifest(None).await.unwrap().unwrap();
    assert!(floor(&manifest) >= stored);
}

/// An ended term freezes the clock. A flush or a compaction that the stopped writer still runs
/// takes no later time, so the next leader's floor stays at the last time of the old term.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_ended_term_freezes_the_slatedb_clock() {
    let store: Arc<dyn slatedb::object_store::ObjectStore> =
        Arc::new(slatedb::object_store::memory::InMemory::new());
    let (clock, time) = leader();
    let gate = clock.gate().await;
    let db = open(&store, &gate).await;
    write(&db, &gate, 1).await;
    clock.stand_down();
    let last = read(&gate);
    time.advance(3_600_000);
    db.flush().await.unwrap();
    db.close_with_options(slatedb::config::CloseOptions { flush_type: None })
        .await
        .unwrap();
    let admin = slatedb::admin::Admin::builder("state", store.clone()).build();
    let manifest = admin.read_manifest(None).await.unwrap().unwrap();
    assert!(floor(&manifest) <= last, "{}", floor(&manifest) - last);
}

/// A ticker follows the monotonic clock, so a forward step of the wall clock does not end its
/// interval early.
#[tokio::test]
async fn a_ticker_ignores_a_step_of_the_wall_clock() {
    let (clock, time) = leader();
    let gate = clock.gate().await;
    let mut ticker = gate.ticker(Duration::from_millis(200));
    ticker.tick().await;
    time.advance(3_600_000);
    let started = Instant::now();
    ticker.tick().await;
    assert!(started.elapsed() >= Duration::from_millis(150));
    assert_eq!(read(&gate), START + 3_600_000);
}

/// Critic, review of #217: a stand-down while a read samples the wall clock. The read either
/// completes before the stand-down, or it does not advance the clock. No time after the end of
/// the term is above the time at the end.
#[test]
fn a_stand_down_during_a_read_freezes_the_clock() {
    use std::sync::mpsc::sync_channel;
    let (clock, time) = leader();
    // The next wall clock read stops until the test resumes it.
    let (reached, at) = sync_channel::<()>(1);
    let (resume, resumed) = sync_channel::<()>(1);
    let hook = Arc::new(Mutex::new(None));
    let mut held = clock.clone();
    let (wall, armed) = (time.0.clone(), hook.clone());
    held.now_ms = Arc::new(move || {
        let pause: Option<(
            std::sync::mpsc::SyncSender<()>,
            std::sync::mpsc::Receiver<()>,
        )> = armed.lock().unwrap().take();
        if let Some((reached, resumed)) = pause {
            reached.send(()).unwrap();
            resumed.recv().unwrap();
        }
        wall.load(Ordering::SeqCst)
    });
    let gate = Arc::new(Gate::new(Some(held.clone()), Some(2)));
    gate.floor(START);
    // Arm the pause only after the gate read its start time.
    *hook.lock().unwrap() = Some((reached, resumed));
    time.advance(1_000);
    let reader = std::thread::spawn({
        let gate = gate.clone();
        move || gate.read()
    });
    at.recv().unwrap();
    let down = std::thread::spawn(move || held.stand_down());
    std::thread::sleep(Duration::from_millis(200));
    let at_end = match down.is_finished() {
        // The stand-down came first. The read must not advance the clock after it.
        true => gate.read(),
        // The stand-down waits for the read.
        false => START + 1_000,
    };
    resume.send(()).unwrap();
    reader.join().unwrap();
    down.join().unwrap();
    time.advance(1_000);
    assert_eq!(
        gate.read(),
        at_end,
        "the clock advanced after the term ended"
    );
}

/// Sig-Codex, review of #217: the term of a gate ends before its first read, on a database with
/// no stored floor. The gate returns its start time, not the live clock.
#[tokio::test]
async fn a_gate_that_ends_before_its_first_read_stays_frozen() {
    let (clock, time) = leader();
    let gate = clock.gate().await;
    clock.stand_down();
    time.advance(3_600_000);
    assert_eq!(read(&gate), START);
    time.advance(1_000);
    assert_eq!(read(&gate), START);
}

/// Sig-Codex, review of #217: a stand-down while a new gate samples its start time. The
/// stand-down waits for the sample, and the gate of the ended term then stays frozen.
#[test]
fn a_stand_down_during_gate_construction_freezes_the_start() {
    use std::sync::mpsc::sync_channel;
    let (clock, time) = leader();
    let (reached, at) = sync_channel::<()>(1);
    let (resume, resumed) = sync_channel::<()>(1);
    let hook = Arc::new(Mutex::new(Some((reached, resumed))));
    let mut held = clock.clone();
    let wall = time.0.clone();
    held.now_ms = Arc::new(move || {
        let pause: Option<(
            std::sync::mpsc::SyncSender<()>,
            std::sync::mpsc::Receiver<()>,
        )> = hook.lock().unwrap().take();
        if let Some((reached, resumed)) = pause {
            reached.send(()).unwrap();
            resumed.recv().unwrap();
        }
        wall.load(Ordering::SeqCst)
    });
    let opening = std::thread::spawn({
        let held = held.clone();
        move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .build()
                .unwrap();
            runtime.block_on(held.gate())
        }
    });
    at.recv().unwrap();
    let down = std::thread::spawn(move || held.stand_down());
    std::thread::sleep(Duration::from_millis(200));
    // The stand-down came first only if it did not wait for the gate.
    let stood_down_first = down.is_finished();
    time.advance(3_600_000);
    resume.send(()).unwrap();
    let gate = opening.join().unwrap();
    down.join().unwrap();
    assert!(
        !stood_down_first,
        "the stand-down did not wait for the gate"
    );
    // The start was read while the term lasted. After the stand-down the clock stays there.
    let at_end = read(&gate);
    time.advance(1_000);
    assert_eq!(
        read(&gate),
        at_end,
        "the ended gate advanced after the stand-down"
    );
}

/// Issue #299: a writer one hour ahead dies while its compaction runs. A member whose clock is
/// behind the stored time leads and reopens its writer again and again, as a writer with a full
/// L0 does. Its writer time adds up across the reopens, so the heartbeat of the dead writer times
/// out, a new worker takes the job, and the job completes. Before the fix, the writer clock stood
/// still at the stored time. With the time in each gate alone, each reopen started it again at
/// the floor.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_slow_leader_reclaims_the_job_of_a_dead_fast_writer() {
    use crate::object::faults::{FaultStore, HOLD_SST_GET};
    use slatedb::compactor::{CompactionSpec, CompactionStatus, SourceId};
    let faults = Arc::new(FaultStore::new(Arc::new(
        slatedb::object_store::memory::InMemory::new(),
    )));
    let store: Arc<dyn slatedb::object_store::ObjectStore> = faults.clone();
    // A 2 s heartbeat timeout. At half speed a gate needs 4 s of monotonic time to pass it.
    let settings = || {
        let mut settings = crate::state::slatedb_settings();
        let compactor = settings.compactor_options.as_mut().unwrap();
        compactor.worker_heartbeat_timeout = Duration::from_secs(2);
        compactor.worker.as_mut().unwrap().heartbeat_interval = Duration::from_millis(200);
        settings
    };
    let admin = {
        let store = store.clone();
        move |gate: &Arc<Gate>| {
            slatedb::admin::Admin::builder("state", store.clone())
                .with_system_clock(gate.clone())
                .build()
        }
    };
    let job_of = |id| {
        let store = store.clone();
        async move {
            let reader = slatedb::admin::Admin::builder("state", store).build();
            reader.read_compaction(id, None).await.unwrap().unwrap()
        }
    };

    // A writer one hour ahead runs on its own runtime, so the test can kill it. It writes two L0
    // SSTs and submits their compaction, which holds at its first SST read.
    let (fast, time) = leader();
    time.set(START + 3_600_000);
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let (submitted, job) = tokio::sync::oneshot::channel();
    runtime.spawn({
        let (store, faults, admin) = (store.clone(), faults.clone(), admin.clone());
        async move {
            let gate = fast.gate().await;
            let db = open_with(&store, &gate, settings()).await;
            for seq in 1..=2 {
                write(&db, &gate, seq).await;
                db.flush().await.unwrap();
            }
            let manifest = db.manifest();
            let sources = manifest.l0().iter().map(|view| SourceId::SstView(view.id));
            faults.set(HOLD_SST_GET);
            let job = admin(&gate)
                .submit_compaction(CompactionSpec::new(sources.collect(), 0))
                .await
                .unwrap();
            submitted.send(job.id()).unwrap();
            std::future::pending::<()>().await;
            drop(db);
        }
    });
    let job = tokio::time::timeout(Duration::from_secs(30), job)
        .await
        .expect("no compaction was submitted")
        .unwrap();
    tokio::time::timeout(Duration::from_secs(30), faults.entered.acquire())
        .await
        .expect("the compaction read no SST")
        .unwrap()
        .forget();
    let mut dead = None;
    eventually("a running compaction", async || {
        let running = job_of(job).await;
        dead = running.worker().map(|worker| worker.worker_id.clone());
        running.status() == CompactionStatus::Running && dead.is_some()
    })
    .await;

    // The fast writer dies. Its job stays Running, with a heartbeat one hour ahead.
    runtime.shutdown_background();
    faults.set(0);

    // A member with a correct clock leads. Each writer lives 1.5 s of its time, less than the
    // 4 s one gate needs, and then opens again as production does.
    let (slow, time) = leader();
    let mut opens = 0;
    let db = loop {
        assert!(opens < 20, "the job of the dead writer was never reclaimed");
        let gate = slow.gate().await;
        let stored = raise_to_stored(&admin(&gate), &gate).await.unwrap();
        assert!(stored >= START + 3_600_000, "{}", stored - START);
        assert!(
            read(&gate) >= stored,
            "the gate started below the stored floor"
        );
        let db = open_with(&store, &gate, settings()).await;
        opens += 1;
        let mut reclaimed = false;
        for _ in 0..3 {
            time.advance(500);
            tokio::time::sleep(Duration::from_millis(150)).await;
            let current = job_of(job).await;
            let worker = current.worker().map(|worker| worker.worker_id.clone());
            reclaimed |= current.status() != CompactionStatus::Running || worker != dead;
        }
        if reclaimed {
            break db;
        }
        db.close().await.unwrap();
    };
    assert!(
        opens >= 3,
        "the job was reclaimed after {opens} opens, before one gate could"
    );
    eventually("the job of the dead writer completes", async || {
        job_of(job).await.status() == CompactionStatus::Completed
    })
    .await;
    assert!(db.status().close_reason.is_none());
    db.close().await.unwrap();
}

/// A member that has not led for a while can be behind what another leader stored. Its new
/// gate starts at the later of its own writer time and the stored floor.
#[tokio::test]
async fn a_new_gate_starts_at_the_later_of_the_member_time_and_the_floor() {
    let (clock, time) = leader();
    let gate = clock.gate().await;
    gate.floor(START + 10_000);
    time.advance(2_000);
    assert_eq!(read(&gate), START + 11_000);
    clock.stand_down();
    // Another leader stores a later time. This member leads again.
    clock.lead(3);
    let gate = clock.gate().await;
    gate.floor(START + 60_000);
    assert_eq!(read(&gate), START + 60_000);
    // A floor below the member's time does not hold it back.
    clock.stand_down();
    clock.lead(4);
    time.advance(2_000);
    let gate = clock.gate().await;
    gate.floor(START + 1_000);
    assert_eq!(read(&gate), START + 61_000);
    // The low floor did not move the member's time back: the next gate starts there too.
    clock.stand_down();
    clock.lead(5);
    let gate = clock.gate().await;
    assert_eq!(read(&gate), START + 61_000);
}
