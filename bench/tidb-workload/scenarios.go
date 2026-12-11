package main

import (
	"context"
	"fmt"
	"math/rand"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"
)

// CaseResult is one measured case in the JSON report.
type CaseResult struct {
	Case      string             `json:"case"`
	Params    map[string]any     `json:"params"`
	Setup     *WindowSummary     `json:"setup,omitempty"`
	Teardown  *WindowSummary     `json:"teardown,omitempty"`
	Window    *WindowSummary     `json:"window"`
	Proc      *ProcSummary       `json:"proc,omitempty"`
	Checks    map[string]any     `json:"checks,omitempty"`
	Anomalies []string           `json:"anomalies"`
	Headline  map[string]float64 `json:"headline"`
}

type Fleet struct {
	stopped bool
	sim     *Sim
	pd      *PD
	m       *Metrics
	o       *Opts
}

// startFleet starts one PD and n TiDB servers, then waits for a DDL owner.
func startFleet(o *Opts, cfg SimConfig, m *Metrics, n int) (*Fleet, error) {
	sim := NewSim(cfg, m, o.Endpoints, o.Seed)
	pd, err := StartPD(o.PD, m, o.Endpoints)
	if err != nil {
		return nil, fmt.Errorf("start pd: %w", err)
	}
	f := &Fleet{sim: sim, pd: pd, m: m, o: o}
	sem := make(chan struct{}, o.StartConc)
	var wg sync.WaitGroup
	var failed atomic.Int64
	t0 := time.Now()
	for i := 0; i < n; i++ {
		sem <- struct{}{}
		wg.Add(1)
		go func(i int) {
			defer func() { <-sem; wg.Done() }()
			in := sim.NewInstance(i, "")
			t := time.Now()
			if err := in.Start(); err != nil {
				failed.Add(1)
				m.Note("instance %d start: %v", i, err)
				in.cancel()
				return
			}
			m.Dist("instance_startup", time.Since(t))
		}(i)
	}
	wg.Wait()
	m.Dist("fleet_startup", time.Since(t0))
	if failed.Load() > 0 {
		m.Inc("instance_start_failed", failed.Load())
	}
	deadline := time.Now().Add(30 * time.Second)
	for {
		ow, _, ch := sim.Owner()
		if ow != nil {
			break
		}
		select {
		case <-ch:
		case <-time.After(time.Until(deadline)):
			return f, fmt.Errorf("no DDL owner after 30s")
		}
	}
	return f, nil
}

// stop closes every instance like a TiDB shutdown, then removes the workload keys. It returns
// the teardown samples, including the revokes, and counts the leases that remain.
func (f *Fleet) stop() *WindowSummary {
	if f.stopped {
		return nil
	}
	f.stopped = true
	f.m.Swap()
	insts := f.sim.Instances()
	sem := make(chan struct{}, 64)
	var wg sync.WaitGroup
	for _, in := range insts {
		sem <- struct{}{}
		wg.Add(1)
		go func(in *Instance) { defer func() { <-sem; wg.Done() }(); in.Stop(true) }(in)
	}
	wg.Wait()
	if f.pd != nil {
		f.pd.Stop()
	}
	cleanupKeys(f.o.Endpoints)
	if cli, err := newClient(f.o.Endpoints); err == nil {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		if r, err := cli.Leases(ctx); err == nil {
			f.m.Inc("leases_after_teardown", int64(len(r.Leases)))
		}
		cancel()
		cli.Close()
	}
	return f.m.Swap().Summarize(0)
}

func cleanupKeys(endpoints []string) {
	cli, err := newClient(endpoints)
	if err != nil {
		return
	}
	defer cli.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for _, p := range []string{"/tidb/", "tidb/", "/topology/", "/pd/", "/bench/"} {
		cli.Delete(ctx, p, clientv3.WithPrefix())
	}
}

// countPrefix returns the number of keys under a prefix.
func countPrefix(cli *clientv3.Client, p string) int64 {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	r, err := cli.Get(ctx, p, clientv3.WithPrefix(), clientv3.WithCountOnly())
	if err != nil {
		return -1
	}
	return r.Count
}

// measure runs body inside a window with the proc sampler and returns the summaries.
func measure(o *Opts, m *Metrics, d time.Duration, body func(ctx context.Context)) (*WindowSummary, *ProcSummary) {
	m.Swap()
	ps := StartProcSampler(o.Pids)
	t := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), d)
	body(ctx)
	cancel()
	el := time.Since(t)
	proc := ps.Stop()
	return m.Swap().Summarize(el), proc
}

// probe runs one linearizable Get every 100 ms. It shows the latency that a new request sees
// under the background load.
func probe(ctx context.Context, o *Opts, m *Metrics) {
	cli, err := newClient(o.Endpoints)
	if err != nil {
		return
	}
	defer cli.Close()
	tk := time.NewTicker(100 * time.Millisecond)
	defer tk.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tk.C:
			c, cancel := context.WithTimeout(ctx, 5*time.Second)
			t := time.Now()
			_, err := cli.Get(c, pathGlobalVer)
			cancel()
			if ctx.Err() == nil {
				m.Op("probe_get", t, err)
			}
		}
	}
}

func baseAnomalies(w *WindowSummary) []string {
	out := []string{}
	for _, k := range []string{"lease_lost", "global_watch_missed_versions",
		"global_watch_out_of_order", "ack_queue_full", "pd_lease_lost", "owner_info_not_match",
		"instance_start_failed", "sync_timeout", "watch_missed_events", "mutex_violation",
		"lease_expired_early", "lease_expired_late", "lease_never_expired",
		"compaction_not_reported", "status_claim_else_get_empty", "pd_leader_value_mismatch"} {
		if v := w.Counters[k]; v > 0 {
			out = append(out, fmt.Sprintf("%s=%d", k, v))
		}
	}
	return out
}

func headlineOp(h map[string]float64, w *WindowSummary, op, prefix string) {
	if s, ok := w.Ops[op]; ok {
		h[prefix+"_ops_s"] = s.Rate
		h[prefix+"_p50_ms"] = s.P50
		h[prefix+"_p99_ms"] = s.P99
	}
}

func headlineDist(h map[string]float64, w *WindowSummary, d, prefix string) {
	if s, ok := w.Dists[d]; ok {
		h[prefix+"_p50_ms"] = s.P50
		h[prefix+"_p99_ms"] = s.P99
		h[prefix+"_max_ms"] = s.Max
	}
}

func headlineProc(h map[string]float64, p *ProcSummary) {
	if p != nil {
		h["server_cpu_pct"] = p.CPUAvgPct
		h["server_rss_mib"] = p.RSSPeakMiB
	}
}

// ---------------------------------------------------------------- steady state

func runSteady(o *Opts, n int) (*CaseResult, error) {
	m := NewMetrics()
	cfg := defaultSimConfig()
	f, err := startFleet(o, cfg, m, n)
	if err != nil {
		if f != nil {
			f.stop()
		}
		return nil, err
	}
	defer f.stop()
	setup := m.R().Summarize(0)
	w, proc := measure(o, m, o.Duration, func(ctx context.Context) { probe(ctx, o, m) })
	cli, _ := newClient(o.Endpoints)
	checks := map[string]any{
		"server_info_keys":  countPrefix(cli, pathServerInfo+"/"),
		"schema_ver_keys":   countPrefix(cli, pathAllSchemaVers+"/"),
		"ddl_election_keys": countPrefix(cli, ownerDDL+"/"),
		"topology_keys":     countPrefix(cli, pathTopology+"/"),
		"expected":          n,
	}
	cli.Close()
	res := &CaseResult{Case: fmt.Sprintf("steady-n%d", n), Params: map[string]any{"instances": n,
		"duration_s": o.Duration.Seconds()}, Setup: setup, Window: w, Proc: proc, Checks: checks,
		Headline: map[string]float64{}}
	res.Anomalies = baseAnomalies(w)
	for _, k := range []string{"server_info_keys", "schema_ver_keys", "ddl_election_keys"} {
		if checks[k].(int64) != int64(n) {
			res.Anomalies = append(res.Anomalies, fmt.Sprintf("%s=%d want %d", k, checks[k], n))
		}
	}
	h := res.Headline
	h["total_ops_s"] = w.TotalRate
	h["errors"] = float64(w.TotalErrors)
	h["keepalive_resp_s"] = round3(float64(w.Counters["keepalive_resp"]) / w.Seconds)
	headlineOp(h, w, "probe_get", "probe")
	headlineOp(h, w, "pd_tso_save_txn", "pd_tso_txn")
	headlineDist(h, setup, "fleet_startup", "fleet_startup")
	headlineDist(h, setup, "instance_startup", "instance_startup")
	headlineProc(h, proc)
	res.Teardown = f.stop()
	return res, nil
}

// ---------------------------------------------------------------- DDL burst

// jobWatcher copies SyncJobSchemaVerLoop (pkg/ddl/schemaver/syncer.go:483-545): list the job
// prefix, watch it from the next revision, and rebuild after an error such as compaction.
type jobWatcher struct {
	in        *Instance
	mu        sync.Mutex
	vers      map[int64]map[string]int64
	ch        chan struct{}
	staleRev  atomic.Int64
	restartCh chan struct{}
	rebuilt   chan struct{}
}

func newJobWatcher(in *Instance) *jobWatcher {
	return &jobWatcher{in: in, vers: map[int64]map[string]int64{}, ch: make(chan struct{}),
		restartCh: make(chan struct{}, 1), rebuilt: make(chan struct{}, 16)}
}

func (jw *jobWatcher) changed() chan struct{} {
	jw.mu.Lock()
	defer jw.mu.Unlock()
	return jw.ch
}

func (jw *jobWatcher) notify() {
	close(jw.ch)
	jw.ch = make(chan struct{})
}

func (jw *jobWatcher) run(ctx context.Context) {
	for ctx.Err() == nil {
		if jw.syncOnce(ctx) {
			continue // a forced restart, not a TiDB retry
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(time.Second): // syncer.go:492
		}
	}
}

func (jw *jobWatcher) syncOnce(ctx context.Context) (restarted bool) {
	in := jw.in
	prefix := pathSchemaByJob + "/"
	t := time.Now()
	resp, err := in.cli.Get(ctx, prefix, clientv3.WithPrefix())
	in.m.Op("mdl_job_list", t, err)
	if err != nil {
		return
	}
	jw.mu.Lock()
	jw.vers = map[int64]map[string]int64{}
	for _, kv := range resp.Kvs {
		jw.apply(kv, mvccpb.PUT)
	}
	jw.notify()
	jw.mu.Unlock()
	select {
	case jw.rebuilt <- struct{}{}:
	default:
	}
	start := resp.Header.Revision + 1
	if r := jw.staleRev.Swap(0); r > 0 {
		start = r
	}
	wctx, cancel := context.WithCancel(clientv3.WithRequireLeader(ctx))
	defer cancel()
	wch := in.cli.Watch(wctx, prefix, clientv3.WithPrefix(), clientv3.WithRev(start))
	for {
		select {
		case <-jw.restartCh:
			return true
		case wresp, ok := <-wch:
			if !ok {
				return
			}
			if err := wresp.Err(); err != nil {
				in.m.Inc("mdl_watch_err_"+classify(err), 1)
				if wresp.CompactRevision > 0 {
					in.m.Inc("mdl_watch_compacted", 1)
				}
				return
			}
			jw.mu.Lock()
			for _, ev := range wresp.Events {
				jw.apply(ev.Kv, ev.Type)
			}
			jw.notify()
			jw.mu.Unlock()
		}
	}
}

// apply decodes /tidb/ddl/all_schema_by_job_versions/<job>/<tidb id> = <version>.
func (jw *jobWatcher) apply(kv *mvccpb.KeyValue, tp mvccpb.Event_EventType) {
	rest := strings.TrimPrefix(string(kv.Key), pathSchemaByJob+"/")
	jobStr, id, ok := strings.Cut(rest, "/")
	if !ok {
		return
	}
	job, err := strconv.ParseInt(jobStr, 10, 64)
	if err != nil {
		return
	}
	if tp == mvccpb.DELETE {
		if m := jw.vers[job]; m != nil {
			delete(m, id)
			if len(m) == 0 {
				delete(jw.vers, job)
			}
		}
		return
	}
	ver, err := strconv.ParseInt(string(kv.Value), 10, 64)
	if err != nil {
		return
	}
	if jw.vers[job] == nil {
		jw.vers[job] = map[string]int64{}
	}
	jw.vers[job][id] = ver
}

func (jw *jobWatcher) synced(job int64, ids []string, ver int64) bool {
	jw.mu.Lock()
	defer jw.mu.Unlock()
	m := jw.vers[job]
	for _, id := range ids {
		if m[id] < ver {
			return false
		}
	}
	return len(ids) > 0
}

type ddlOwner struct {
	f       *Fleet
	in      *Instance
	jw      *jobWatcher
	verMu   sync.Mutex
	ver     int64
	jobSeq  atomic.Int64
	timeout time.Duration
}

// runJob copies updateGlobalVersionAndWaitSynced (pkg/ddl/job_worker.go:1150-1185) and the
// job key cleanup (pkg/ddl/job_scheduler.go:738).
func (d *ddlOwner) runJob() {
	in, m := d.in, d.f.m
	job := d.jobSeq.Add(1)
	d.verMu.Lock()
	d.ver++
	ver := d.ver
	t0 := time.Now()
	d.f.sim.issued.Store(ver, issue{job: job, at: t0})
	err := in.putRetry("global_ver_put", 3, pathGlobalVer, strconv.FormatInt(ver, 10))
	d.verMu.Unlock()
	if err != nil {
		m.Inc("job_failed", 1)
		return
	}
	if in.cfg.SyncMode == "poll" {
		err = d.waitPoll(ver)
	} else {
		err = d.waitMDL(job, ver)
	}
	if err != nil {
		m.Inc("sync_timeout", 1)
		m.Note("job %d version %d: %v", job, ver, err)
		return
	}
	m.Dist("schema_sync", time.Since(t0))
	m.Inc("jobs_done", 1)
	if in.cfg.SyncMode != "poll" {
		ctx, cancel := in.opCtx()
		t := time.Now()
		_, err := in.cli.Delete(ctx, fmt.Sprintf("%s/%d/", pathSchemaByJob, job), clientv3.WithPrefix())
		cancel()
		m.Op("mdl_job_delete", t, err)
	}
}

// waitMDL copies waitVersionSyncedWithMDL (pkg/ddl/schemaver/syncer.go:405-466): list the
// servers, then wait up to one second for the job watcher to see every server at ver.
func (d *ddlOwner) waitMDL(job, ver int64) error {
	in, m := d.in, d.f.m
	deadline := time.Now().Add(d.timeout)
	for time.Now().Before(deadline) {
		ctx, cancel := in.opCtx()
		t := time.Now()
		resp, err := in.cli.Get(ctx, pathServerInfo+"/", clientv3.WithPrefix())
		cancel()
		m.Op("serverinfo_list", t, err)
		if err != nil {
			continue
		}
		ids := make([]string, 0, len(resp.Kvs))
		for _, kv := range resp.Kvs {
			ids = append(ids, strings.TrimPrefix(string(kv.Key), pathServerInfo+"/"))
		}
		wait := time.After(time.Second)
	inner:
		for {
			ch := d.jw.changed()
			if d.jw.synced(job, ids, ver) {
				return nil
			}
			select {
			case <-ch:
			case <-wait:
				m.Inc("mdl_wait_round_timeout", 1)
				break inner
			}
		}
	}
	return fmt.Errorf("not synced after %v", d.timeout)
}

// waitPoll copies the non-MDL branch of WaitVersionSynced (pkg/ddl/schemaver/syncer.go:351-403):
// sleep 50 ms, then poll the prefix every 20 ms.
func (d *ddlOwner) waitPoll(ver int64) error {
	in, m := d.in, d.f.m
	time.Sleep(50 * time.Millisecond)
	updated := map[string]bool{}
	deadline := time.Now().Add(d.timeout)
	for time.Now().Before(deadline) {
		ctx, cancel := in.opCtx()
		t := time.Now()
		resp, err := in.cli.Get(ctx, pathAllSchemaVers, clientv3.WithPrefix())
		cancel()
		m.Op("schema_poll_get", t, err)
		if err == nil {
			succ := true
			for _, kv := range resp.Kvs {
				if updated[string(kv.Key)] {
					continue
				}
				v, _ := strconv.ParseInt(string(kv.Value), 10, 64)
				if v < ver {
					succ = false
					break
				}
				updated[string(kv.Key)] = true
			}
			if succ {
				return nil
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	return fmt.Errorf("not synced after %v", d.timeout)
}

func runDDL(o *Opts, n, rate int, mode string) (*CaseResult, error) {
	m := NewMetrics()
	cfg := defaultSimConfig()
	cfg.SyncMode = mode
	f, err := startFleet(o, cfg, m, n)
	if err != nil {
		if f != nil {
			f.stop()
		}
		return nil, err
	}
	defer f.stop()
	ow, _, _ := f.sim.Owner()
	d := &ddlOwner{f: f, in: ow.in, timeout: 30 * time.Second}
	jctx, jcancel := context.WithCancel(context.Background())
	defer jcancel()
	if mode != "poll" {
		d.jw = newJobWatcher(ow.in)
		go d.jw.run(jctx)
	}
	// Two warm-up jobs outside the window.
	d.runJob()
	d.runJob()
	setup := m.R().Summarize(0)

	var inflight atomic.Int64
	var wg sync.WaitGroup
	w, proc := measure(o, m, o.Duration, func(ctx context.Context) {
		go probe(ctx, o, m)
		go periodicCompact(ctx, o, m, o.CompactEvery)
		interval := time.Second / time.Duration(rate)
		tk := time.NewTicker(interval)
		defer tk.Stop()
		for {
			select {
			case <-ctx.Done():
				// Let the jobs that started finish inside the window, up to the timeout.
				done := make(chan struct{})
				go func() { wg.Wait(); close(done) }()
				select {
				case <-done:
				case <-time.After(d.timeout + 5*time.Second):
				}
				return
			case <-tk.C:
				if inflight.Load() >= int64(o.MaxInflight) {
					m.Inc("jobs_skipped_backpressure", 1)
					continue
				}
				inflight.Add(1)
				m.Inc("jobs_issued", 1)
				wg.Add(1)
				go func() { defer wg.Done(); defer inflight.Add(-1); d.runJob() }()
			}
		}
	})
	checks := map[string]any{}
	if mode != "poll" {
		checks = compactionCheck(o, f, d)
	}
	res := &CaseResult{Case: fmt.Sprintf("ddl-%s-n%d-r%d", mode, n, rate),
		Params: map[string]any{"instances": n, "rate": rate, "mode": mode,
			"duration_s": o.Duration.Seconds()}, Setup: setup, Window: w, Proc: proc,
		Checks: checks, Headline: map[string]float64{}}
	res.Anomalies = baseAnomalies(w)
	if v, ok := checks["compaction_not_reported"]; ok {
		res.Anomalies = append(res.Anomalies, fmt.Sprint(v))
	}
	h := res.Headline
	issued := float64(w.Counters["jobs_issued"])
	h["jobs_issued"] = issued
	h["jobs_done"] = float64(w.Counters["jobs_done"])
	h["jobs_per_s"] = round3(float64(w.Counters["jobs_done"]) / o.Duration.Seconds())
	h["skipped"] = float64(w.Counters["jobs_skipped_backpressure"])
	h["errors"] = float64(w.TotalErrors)
	h["cmp_fail"] = float64(w.TotalCmp)
	headlineDist(h, w, "schema_sync", "sync")
	headlineDist(h, w, "global_watch_lag", "watch_lag")
	headlineOp(h, w, "mdl_self_cas", "ack_cas")
	headlineOp(h, w, "schema_self_put", "ack_put")
	headlineOp(h, w, "global_ver_put", "global_put")
	headlineOp(h, w, "probe_get", "probe")
	headlineProc(h, proc)
	res.Teardown = f.stop()
	return res, nil
}

// periodicCompact compacts to the current revision minus a margin, like the auto compaction of
// the PD etcd. A watcher that keeps up must not see an error.
func periodicCompact(ctx context.Context, o *Opts, m *Metrics, every time.Duration) {
	if every <= 0 {
		return
	}
	cli, err := newClient(o.Endpoints)
	if err != nil {
		return
	}
	defer cli.Close()
	for {
		select {
		case <-ctx.Done():
			return
		case <-time.After(every):
		}
		c, cancel := context.WithTimeout(ctx, 10*time.Second)
		r, err := cli.Get(c, "/compact-probe")
		if err == nil && r.Header.Revision > 100 {
			t := time.Now()
			_, err = cli.Compact(c, r.Header.Revision-100)
			m.Op("compact", t, err)
		}
		cancel()
	}
}

// compactionCheck compacts, then forces the job watcher to start at a compacted revision. The
// server must cancel that watch with the compact revision. The watcher then rebuilds from a list,
// and new jobs must still sync.
func compactionCheck(o *Opts, f *Fleet, d *ddlOwner) map[string]any {
	m := f.m
	m.Swap()
	out := map[string]any{}
	cli := d.in.cli
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	r, err := cli.Get(ctx, "/compact-probe")
	if err != nil {
		out["error"] = err.Error()
		return out
	}
	rev := r.Header.Revision
	if _, err := cli.Compact(ctx, rev); err != nil {
		// Without a compaction the checks below have nothing to test.
		out["compact_error"] = err.Error()
		return out
	}
	// A direct check: a watch from a compacted revision must fail with ErrCompacted. A member
	// can apply the compaction after the member that ran Compact, so the check first makes a
	// linearizable Get on the same member as the watch.
	var bad []string
	for _, ep := range o.Endpoints {
		ec, err := newClient([]string{ep})
		if err != nil {
			continue
		}
		if _, err := ec.Get(ctx, "/compact-probe"); err != nil {
			out["watch_check_error_"+ep] = err.Error()
			ec.Close()
			continue
		}
		wctx, wcancel := context.WithCancel(ctx)
		wresp, ok := <-ec.Watch(wctx, pathSchemaByJob+"/", clientv3.WithPrefix(), clientv3.WithRev(rev-10))
		wcancel()
		ec.Close()
		out["watch_compact_revision_"+ep] = wresp.CompactRevision
		if !ok || wresp.CompactRevision == 0 {
			bad = append(bad, fmt.Sprintf("%s: ok=%v compact_rev=%d events=%d err=%v", ep, ok,
				wresp.CompactRevision, len(wresp.Events), wresp.Err()))
		}
	}
	if len(bad) > 0 {
		out["compaction_not_reported"] = fmt.Sprintf("compaction_not_reported: watch from %d after compact %d: %s",
			rev-10, rev, strings.Join(bad, "; "))
	}
	// Force the TiDB loop through the same path and time its rebuild.
	for len(d.jw.rebuilt) > 0 {
		<-d.jw.rebuilt
	}
	d.jw.staleRev.Store(rev - 10)
	t := time.Now()
	d.jw.restartCh <- struct{}{}
	rebuilds := 0
	deadline := time.After(10 * time.Second)
wait:
	for rebuilds < 2 {
		select {
		case <-d.jw.rebuilt:
			rebuilds++
		case <-deadline:
			break wait
		}
	}
	out["rebuild_ms"] = round3(ms(time.Since(t)))
	out["rebuilds"] = rebuilds
	okJobs := 0
	for i := 0; i < 5; i++ {
		before := m.R().Summarize(0).Counters["jobs_done"]
		d.runJob()
		if m.R().Summarize(0).Counters["jobs_done"] > before {
			okJobs++
		}
	}
	out["post_compaction_jobs_synced"] = okJobs
	w := m.Swap().Summarize(0)
	out["mdl_watch_compacted"] = w.Counters["mdl_watch_compacted"]
	if okJobs != 5 {
		// Under overload the backlog can hold these jobs past the timeout. The report treats this
		// as a check result, not as a server anomaly.
		out["post_compaction_note"] = fmt.Sprintf("only %d of 5 jobs synced after compaction", okJobs)
	}
	return out
}

// ---------------------------------------------------------------- owner failover

func runFailover(o *Opts, n int, mode string) (*CaseResult, error) {
	m := NewMetrics()
	cfg := defaultSimConfig()
	cfg.Observe = true
	cfg.SetOpOnOwner = true
	if mode == "expire" {
		cfg.DDLOwnerTTL = o.FailoverTTL
	}
	f, err := startFleet(o, cfg, m, n)
	if err != nil {
		if f != nil {
			f.stop()
		}
		return nil, err
	}
	defer f.stop()
	waitAllObserve := func(id string, t0 time.Time, limit time.Duration) ([]time.Duration, bool) {
		deadline := time.Now().Add(limit)
		for {
			ch := f.sim.obsChanged()
			var lags []time.Duration
			all := true
			for _, in := range f.sim.Instances() {
				oid, at := in.observed()
				if oid != id {
					all = false
					break
				}
				lags = append(lags, at.Sub(t0))
			}
			if all {
				return lags, true
			}
			select {
			case <-ch:
			case <-time.After(time.Until(deadline)):
				return nil, false
			case <-time.After(200 * time.Millisecond):
			}
			if time.Now().After(deadline) {
				return nil, false
			}
		}
	}
	ow, _, _ := f.sim.Owner()
	if _, ok := waitAllObserve(ow.in.id, time.Now(), 30*time.Second); !ok {
		m.Note("not all instances observe the first owner")
	}
	setup := m.R().Summarize(0)
	var elected []float64
	w, proc := measure(o, m, 24*time.Hour, func(ctx context.Context) {
		go probe(ctx, o, m)
		for i := 0; i < o.FailoverIters; i++ {
			old, _, _ := f.sim.Owner()
			if old == nil {
				m.Note("iteration %d: no owner", i)
				break
			}
			oldID := old.in.id
			var t0 time.Time
			switch mode {
			case "revoke":
				old.stopLoop()
				s := old.sess.Load()
				t0 = time.Now()
				s.close(m)
			case "resign":
				e := old.elec.Load()
				if e == nil {
					m.Note("iteration %d: owner has no election", i)
					continue
				}
				c, cancel := context.WithTimeout(ctx, 5*time.Second)
				t0 = time.Now()
				err := e.Resign(c)
				cancel()
				m.Op("owner_resign", t0, err)
			case "expire":
				old.stopLoop()
				t0 = time.Now()
				old.sess.Load().orphan()
			}
			limit := 30 * time.Second
			if mode == "expire" {
				limit += time.Duration(2*o.FailoverTTL) * time.Second
			}
			deadline := time.Now().Add(limit)
			var nw *ownerMgr
			var at time.Time
			for {
				var ch chan struct{}
				nw, at, ch = f.sim.Owner()
				if nw != nil && nw.in.id != oldID {
					break
				}
				if mode == "resign" && nw != nil && nw.in.id == oldID && at.After(t0) {
					// The old owner won again. This is legal only if it was the only candidate.
					m.Inc("resign_rewon", 1)
					break
				}
				select {
				case <-ch:
				case <-time.After(time.Until(deadline)):
				}
				if time.Now().After(deadline) {
					nw = nil
					break
				}
			}
			if nw == nil {
				m.Inc("failover_no_new_owner", 1)
				m.Note("iteration %d: no new owner within %v", i, limit)
				break
			}
			el := at.Sub(t0)
			m.Dist("failover_elected", el)
			elected = append(elected, ms(el))
			if mode == "expire" {
				ttl := time.Duration(o.FailoverTTL) * time.Second
				if el < ttl*2/3-500*time.Millisecond {
					m.Inc("lease_expired_early", 1)
					m.Note("iteration %d: lease of ttl %v expired after %v", i, ttl, el)
				}
				if el > ttl+5*time.Second {
					m.Inc("lease_expired_late", 1)
					m.Note("iteration %d: lease of ttl %v expired after %v", i, ttl, el)
				}
			}
			lags, ok := waitAllObserve(nw.in.id, t0, 30*time.Second)
			if !ok {
				m.Inc("failover_not_observed", 1)
				m.Note("iteration %d: not all instances observed owner %s", i, nw.in.id)
			} else {
				maxLag := time.Duration(0)
				for _, l := range lags {
					m.Dist("failover_observed", l)
					if l > maxLag {
						maxLag = l
					}
				}
				m.Dist("failover_observed_all", maxLag)
			}
			if mode != "resign" {
				old.sess.Store(nil)
				old.start()
			}
			time.Sleep(time.Second)
		}
	})
	res := &CaseResult{Case: fmt.Sprintf("failover-%s-n%d", mode, n),
		Params: map[string]any{"instances": n, "mode": mode, "iterations": o.FailoverIters,
			"ddl_owner_ttl_s": map[bool]int{true: o.FailoverTTL, false: cfg.OwnerTTL}[mode == "expire"]},
		Setup: setup, Window: w, Proc: proc, Headline: map[string]float64{}}
	res.Anomalies = baseAnomalies(w)
	for _, k := range []string{"failover_no_new_owner", "failover_not_observed"} {
		if v := w.Counters[k]; v > 0 {
			res.Anomalies = append(res.Anomalies, fmt.Sprintf("%s=%d", k, v))
		}
	}
	h := res.Headline
	headlineDist(h, w, "failover_elected", "elected")
	headlineDist(h, w, "failover_observed_all", "observed_all")
	headlineDist(h, w, "failover_observed", "observed")
	h["errors"] = float64(w.TotalErrors)
	h["iterations"] = float64(len(elected))
	headlineProc(h, proc)
	res.Teardown = f.stop()
	return res, nil
}

// ---------------------------------------------------------------- lease churn

func runChurn(o *Opts, n int, rate float64) (*CaseResult, error) {
	m := NewMetrics()
	cfg := defaultSimConfig()
	f, err := startFleet(o, cfg, m, n)
	if err != nil {
		if f != nil {
			f.stop()
		}
		return nil, err
	}
	defer f.stop()
	setup := m.R().Summarize(0)
	checker, err := newClient(o.Endpoints)
	if err != nil {
		return nil, err
	}
	defer checker.Close()
	rng := rand.New(rand.NewSource(o.Seed))
	pool := int(rate*o.ChurnLife.Seconds()) + 4
	var wg sync.WaitGroup
	var joined, crashed atomic.Int64
	crashTTL := time.Duration(o.ChurnCrashTTL) * time.Second
	w, proc := measure(o, m, o.Duration, func(ctx context.Context) {
		go probe(ctx, o, m)
		tk := time.NewTicker(time.Duration(float64(time.Second) / rate))
		defer tk.Stop()
		seq := 0
		for {
			select {
			case <-ctx.Done():
				// Wait for the joined instances to leave and for crashed leases to expire.
				wg.Wait()
				return
			case <-tk.C:
			}
			seq++
			crash := rng.Float64() < o.ChurnCrashFrac
			// Reuse a small address pool so that some status claims meet an old claim.
			addr := fmt.Sprintf("10.200.%d.%d:4000", (seq%pool)/256, (seq%pool)%256)
			in := f.sim.NewInstance(100000+seq, addr)
			if crash {
				in.cfg.OwnerTTL, in.cfg.SessionTTL, in.cfg.TopologyTTL = o.ChurnCrashTTL,
					o.ChurnCrashTTL, o.ChurnCrashTTL
			}
			wg.Add(1)
			go func() {
				defer wg.Done()
				t := time.Now()
				err := in.Start()
				m.Op("join", t, err)
				if err != nil {
					in.cancel()
					return
				}
				joined.Add(1)
				time.Sleep(o.ChurnLife)
				t = time.Now()
				in.Stop(!crash)
				if !crash {
					m.Op("leave", t, nil)
					return
				}
				crashed.Add(1)
				tc := time.Now()
				key := pathServerInfo + "/" + in.id
				limit := tc.Add(3*crashTTL + 10*time.Second)
				for time.Now().Before(limit) {
					c, cancel := context.WithTimeout(context.Background(), 5*time.Second)
					r, err := checker.Get(c, key, clientv3.WithCountOnly())
					cancel()
					if err == nil && r.Count == 0 {
						el := time.Since(tc)
						m.Dist("crash_key_expiry", el)
						if el < crashTTL*2/3-500*time.Millisecond {
							m.Inc("lease_expired_early", 1)
						}
						if el > crashTTL+5*time.Second {
							m.Inc("lease_expired_late", 1)
							m.Note("instance %d key expired %v after crash, ttl %v", in.idx, el, crashTTL)
						}
						return
					}
					time.Sleep(100 * time.Millisecond)
				}
				m.Inc("lease_never_expired", 1)
				m.Note("instance %d key %s still present %v after crash", in.idx, key, 3*crashTTL+10*time.Second)
			}()
		}
	})
	time.Sleep(2 * time.Second)
	leaked := countPrefix(checker, pathServerInfo+"/") - int64(n)
	res := &CaseResult{Case: fmt.Sprintf("churn-n%d-r%g", n, rate),
		Params: map[string]any{"instances": n, "rate": rate, "life_s": o.ChurnLife.Seconds(),
			"crash_frac": o.ChurnCrashFrac, "crash_ttl_s": o.ChurnCrashTTL,
			"duration_s": o.Duration.Seconds()},
		Setup: setup, Window: w, Proc: proc,
		Checks:   map[string]any{"joined": joined.Load(), "crashed": crashed.Load(), "leaked_server_info_keys": leaked},
		Headline: map[string]float64{}}
	res.Anomalies = baseAnomalies(w)
	if leaked != 0 {
		res.Anomalies = append(res.Anomalies, fmt.Sprintf("leaked_server_info_keys=%d", leaked))
	}
	h := res.Headline
	headlineOp(h, w, "join", "join")
	headlineOp(h, w, "leave", "leave")
	headlineOp(h, w, "lease_grant", "grant")
	headlineOp(h, w, "lease_revoke", "revoke")
	headlineDist(h, w, "crash_key_expiry", "expiry")
	headlineOp(h, w, "probe_get", "probe")
	h["errors"] = float64(w.TotalErrors)
	h["cmp_fail"] = float64(w.TotalCmp)
	h["total_ops_s"] = w.TotalRate
	headlineProc(h, proc)
	res.Teardown = f.stop()
	return res, nil
}
