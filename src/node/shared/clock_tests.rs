//! The SlateDB clock of the shared writer: `max(stored time, local clock)`.

use super::*;

/// The wall clock at the start of each test, near the real time.
const START: i64 = 1_800_000_000_000;

/// A test wall clock.
#[derive(Clone, Default)]
struct Time(Arc<AtomicI64>);

impl Time {
    fn set(&self, ms: i64) {
        self.0.store(ms, Ordering::SeqCst);
    }

    fn advance(&self, ms: i64) {
        self.0.fetch_add(ms, Ordering::SeqCst);
    }
}

/// The clock of a member that leads term 2, on a test wall clock at `START`.
fn leader() -> (Clock, Time) {
    let time = Time::default();
    time.set(START);
    let mut clock = Clock::system(None);
    let wall = time.0.clone();
    clock.now_ms = Arc::new(move || wall.load(Ordering::SeqCst));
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
    let db = slatedb::Db::builder("state", store.clone())
        .with_settings(crate::state::slatedb_settings())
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

/// The clock follows the wall clock, never steps back, and stands still at a floor above it
/// until the wall clock passes the floor.
#[tokio::test]
async fn the_clock_never_steps_back_and_waits_for_a_floor() {
    let (clock, time) = leader();
    let gate = clock.gate().await;
    assert_eq!(read(&gate), START);
    time.advance(100);
    assert_eq!(read(&gate), START + 100);
    time.advance(-60_000);
    assert_eq!(read(&gate), START + 100, "the clock stepped back");
    // A stored floor one hour ahead.
    gate.floor(START + 3_600_000);
    assert_eq!(read(&gate), START + 3_600_000);
    time.set(START + 3_600_000 + 5);
    assert_eq!(read(&gate), START + 3_600_005);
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
    let wall = time.0.clone();
    clock.now_ms = Arc::new(move || wall.load(Ordering::SeqCst));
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
