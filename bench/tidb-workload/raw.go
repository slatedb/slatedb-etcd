package main

import (
	"context"
	"encoding/binary"
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/client/v3/concurrency"
)

const rawKeys = 10000

func rawKey(i int) string { return fmt.Sprintf("/bench/raw/%08d", i) }

func clientsFor(o *Opts, conc int) ([]*clientv3.Client, error) {
	n := (conc + o.WorkersPerConn - 1) / o.WorkersPerConn
	if n < 1 {
		n = 1
	}
	out := make([]*clientv3.Client, 0, n)
	for i := 0; i < n; i++ {
		c, err := newClient(o.Endpoints)
		if err != nil {
			for _, c := range out {
				c.Close()
			}
			return nil, err
		}
		out = append(out, c)
	}
	return out, nil
}

func closeAll(cs []*clientv3.Client) {
	for _, c := range cs {
		c.Close()
	}
}

func randValue(r *rand.Rand, n int) string {
	b := make([]byte, n)
	r.Read(b)
	return string(b)
}

// prepopulate writes rawKeys keys of valueSize bytes.
func prepopulate(o *Opts) error {
	cs, err := clientsFor(o, 64)
	if err != nil {
		return err
	}
	defer closeAll(cs)
	var next atomic.Int64
	var wg sync.WaitGroup
	var firstErr atomic.Value
	for w := 0; w < 64; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			r := rand.New(rand.NewSource(o.Seed + int64(w)))
			cli := cs[w%len(cs)]
			for {
				i := int(next.Add(1)) - 1
				if i >= rawKeys {
					return
				}
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				_, err := cli.Put(ctx, rawKey(i), randValue(r, o.ValueSize))
				cancel()
				if err != nil {
					firstErr.CompareAndSwap(nil, err)
					return
				}
			}
		}(w)
	}
	wg.Wait()
	if e := firstErr.Load(); e != nil {
		return e.(error)
	}
	return nil
}

// runRaw measures one operation at one concurrency.
func runRaw(o *Opts, op string, conc int) (*CaseResult, error) {
	if op == "watch" {
		return runRawWatch(o, conc)
	}
	m := NewMetrics()
	cs, err := clientsFor(o, conc)
	if err != nil {
		return nil, err
	}
	defer closeAll(cs)
	worker := func(ctx context.Context, w int) {
		r := rand.New(rand.NewSource(o.Seed*31 + int64(w)))
		cli := cs[w%len(cs)]
		val := randValue(r, o.ValueSize)
		// Txn workers own the keys w, w+conc, w+2*conc, ... so that their CAS succeeds.
		own := []int{}
		for k := w; k < rawKeys; k += conc {
			own = append(own, k)
		}
		revs := map[int]int64{}
		oi := 0
		for ctx.Err() == nil {
			c, cancel := context.WithTimeout(ctx, 10*time.Second)
			t := time.Now()
			var err error
			switch op {
			case "put":
				_, err = cli.Put(c, rawKey(r.Intn(rawKeys)), val)
			case "range":
				_, err = cli.Get(c, rawKey(r.Intn(rawKeys)))
			case "scan100":
				s := r.Intn(rawKeys - 100)
				_, err = cli.Get(c, rawKey(s), clientv3.WithRange(rawKey(s+100)))
			case "txn":
				k := own[oi%len(own)]
				oi++
				rev, ok := revs[k]
				if !ok {
					gr, gerr := cli.Get(c, rawKey(k))
					if gerr != nil || len(gr.Kvs) == 0 {
						cancel()
						continue
					}
					rev = gr.Kvs[0].ModRevision
					t = time.Now()
				}
				var tr *clientv3.TxnResponse
				tr, err = cli.Txn(c).If(clientv3.Compare(clientv3.ModRevision(rawKey(k)), "=", rev)).
					Then(clientv3.OpPut(rawKey(k), val)).Commit()
				if err == nil {
					if tr.Succeeded {
						revs[k] = tr.Header.Revision
					} else {
						delete(revs, k)
						err = errCmpFailed
					}
				}
			}
			cancel()
			if ctx.Err() == nil {
				m.Op(op, t, err)
			}
		}
	}
	run := func(ctx context.Context) {
		var wg sync.WaitGroup
		for w := 0; w < conc; w++ {
			wg.Add(1)
			go func(w int) { defer wg.Done(); worker(ctx, w) }(w)
		}
		wg.Wait()
	}
	// Warm up outside the window.
	wctx, cancel := context.WithTimeout(context.Background(), o.RawWarmup)
	run(wctx)
	cancel()
	w, proc := measure(o, m, o.RawDuration, run)
	res := &CaseResult{Case: fmt.Sprintf("raw-%s-c%d", op, conc),
		Params: map[string]any{"op": op, "concurrency": conc, "clients": len(cs),
			"value_size": o.ValueSize, "keys": rawKeys, "duration_s": o.RawDuration.Seconds()},
		Window: w, Proc: proc, Headline: map[string]float64{}}
	res.Anomalies = baseAnomalies(w)
	headlineOp(res.Headline, w, op, "op")
	if s := w.Ops[op]; s != nil {
		res.Headline["op_p95_ms"] = s.P95
		res.Headline["cmp_fail"] = float64(s.CmpFail)
	}
	res.Headline["errors"] = float64(w.TotalErrors)
	headlineProc(res.Headline, proc)
	return res, nil
}

// runRawWatch runs conc watchers on one prefix and 8 writers. Each value starts with the send
// time. Every watcher must receive every event.
func runRawWatch(o *Opts, conc int) (*CaseResult, error) {
	m := NewMetrics()
	wcs, err := clientsFor(o, conc)
	if err != nil {
		return nil, err
	}
	defer closeAll(wcs)
	pcs, err := clientsFor(o, 8)
	if err != nil {
		return nil, err
	}
	defer closeAll(pcs)
	const writers = 8
	prefix := "/bench/watch/"
	type wstate struct {
		got     atomic.Int64
		lastRev atomic.Int64
		order   atomic.Int64
	}
	states := make([]*wstate, conc)
	wctx, wcancel := context.WithCancel(context.Background())
	defer wcancel()
	// Start the watchers at the current revision.
	r0, err := pcs[0].Get(context.Background(), "/bench/watch-start")
	if err != nil {
		return nil, err
	}
	startRev := r0.Header.Revision + 1
	var ready sync.WaitGroup
	for i := 0; i < conc; i++ {
		st := &wstate{}
		states[i] = st
		ready.Add(1)
		go func(i int) {
			cli := wcs[i%len(wcs)]
			ch := cli.Watch(clientv3.WithRequireLeader(wctx), prefix, clientv3.WithPrefix(),
				clientv3.WithRev(startRev), clientv3.WithCreatedNotify())
			first := true
			for resp := range ch {
				if first {
					first = false
					ready.Done()
				}
				if err := resp.Err(); err != nil {
					m.Inc("watch_err_"+classify(err), 1)
					continue
				}
				now := time.Now().UnixNano()
				for _, ev := range resp.Events {
					rev := ev.Kv.ModRevision
					if last := st.lastRev.Load(); rev <= last {
						st.order.Add(1)
					}
					st.lastRev.Store(rev)
					st.got.Add(1)
					if rev%8 == 0 && len(ev.Kv.Value) >= 8 {
						sent := int64(binary.BigEndian.Uint64(ev.Kv.Value[:8]))
						m.Dist("watch_lag", time.Duration(now-sent))
					}
				}
				m.Inc("watch_events", int64(len(resp.Events)))
			}
			if first {
				ready.Done()
			}
		}(i)
	}
	ready.Wait()
	var puts atomic.Int64
	var maxRev atomic.Int64
	write := func(ctx context.Context) {
		var wg sync.WaitGroup
		for w := 0; w < writers; w++ {
			wg.Add(1)
			go func(w int) {
				defer wg.Done()
				r := rand.New(rand.NewSource(o.Seed*17 + int64(w)))
				cli := pcs[w%len(pcs)]
				buf := []byte(randValue(r, o.ValueSize))
				for ctx.Err() == nil {
					binary.BigEndian.PutUint64(buf[:8], uint64(time.Now().UnixNano()))
					c, cancel := context.WithTimeout(ctx, 10*time.Second)
					t := time.Now()
					resp, err := cli.Put(c, fmt.Sprintf("%s%04d", prefix, r.Intn(1000)), string(buf))
					cancel()
					if err == nil {
						puts.Add(1)
						for {
							cur := maxRev.Load()
							if resp.Header.Revision <= cur || maxRev.CompareAndSwap(cur, resp.Header.Revision) {
								break
							}
						}
					}
					if ctx.Err() == nil || err == nil {
						m.Op("watch_put", t, err)
					}
				}
			}(w)
		}
		wg.Wait()
	}
	w, proc := measure(o, m, o.RawDuration, write)
	// Drain: every watcher must reach the last revision.
	total := puts.Load()
	drainStart := time.Now()
	missing := int64(0)
	for time.Since(drainStart) < 20*time.Second {
		missing = 0
		for _, st := range states {
			// A Put that timed out at the client can still commit, so only count shortfalls.
			if d := total - st.got.Load(); d > 0 {
				missing += d
			}
		}
		if missing == 0 {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	drain := time.Since(drainStart)
	outOfOrder := int64(0)
	for _, st := range states {
		outOfOrder += st.order.Load()
	}
	wcancel()
	res := &CaseResult{Case: fmt.Sprintf("raw-watch-c%d", conc),
		Params: map[string]any{"op": "watch", "watchers": conc, "writers": writers,
			"value_size": o.ValueSize, "duration_s": o.RawDuration.Seconds()},
		Window: w, Proc: proc, Headline: map[string]float64{},
		Checks: map[string]any{"puts": total, "max_rev": maxRev.Load(), "missing_events": missing,
			"out_of_order": outOfOrder, "drain_ms": round3(ms(drain))}}
	res.Anomalies = baseAnomalies(w)
	if missing != 0 {
		res.Anomalies = append(res.Anomalies, fmt.Sprintf("watch_missed_events=%d after %v drain", missing, drain))
	}
	if outOfOrder != 0 {
		res.Anomalies = append(res.Anomalies, fmt.Sprintf("watch_out_of_order=%d", outOfOrder))
	}
	h := res.Headline
	h["delivered_events_s"] = round3(float64(w.Counters["watch_events"]) / w.Seconds)
	headlineOp(h, w, "watch_put", "put")
	headlineDist(h, w, "watch_lag", "lag")
	h["drain_ms"] = round3(ms(drain))
	h["errors"] = float64(w.TotalErrors)
	headlineProc(h, proc)
	return res, nil
}

// runMutex copies AcquireDistributedLock (pkg/owner/manager.go:665-710): each acquisition makes
// a session, locks a concurrency.Mutex, holds it, unlocks, and closes the session.
func runMutex(o *Opts, k int) (*CaseResult, error) {
	m := NewMetrics()
	cs := make([]*clientv3.Client, k)
	for i := range cs {
		c, err := newClient(o.Endpoints)
		if err != nil {
			closeAll(cs[:i])
			return nil, err
		}
		cs[i] = c
	}
	defer closeAll(cs)
	var holders atomic.Int64
	key := "/tidb/distributed_lock/bench"
	worker := func(ctx context.Context, i int) {
		cli := cs[i]
		for ctx.Err() == nil {
			t0 := time.Now()
			s, err := concurrency.NewSession(cli, concurrency.WithTTL(o.MutexTTL))
			m.Op("mutex_session", t0, err)
			if err != nil {
				time.Sleep(100 * time.Millisecond)
				continue
			}
			mu := concurrency.NewMutex(s, key)
			t := time.Now()
			err = mu.Lock(ctx)
			if err != nil {
				if ctx.Err() == nil {
					m.Op("mutex_lock", t, err)
				}
				s.Close()
				continue
			}
			m.Op("mutex_lock", t, nil)
			if h := holders.Add(1); h > 1 {
				m.Inc("mutex_violation", 1)
				m.Note("worker %d holds the lock with %d holders", i, h)
			}
			time.Sleep(o.MutexHold)
			holders.Add(-1)
			c, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			t = time.Now()
			err = mu.Unlock(c)
			cancel()
			m.Op("mutex_unlock", t, err)
			t = time.Now()
			err = s.Close()
			m.Op("mutex_session_close", t, err)
			m.Dist("mutex_cycle", time.Since(t0))
		}
	}
	run := func(ctx context.Context) {
		var wg sync.WaitGroup
		for i := 0; i < k; i++ {
			wg.Add(1)
			go func(i int) { defer wg.Done(); worker(ctx, i) }(i)
		}
		wg.Wait()
	}
	wctx, cancel := context.WithTimeout(context.Background(), o.RawWarmup)
	run(wctx)
	cancel()
	w, proc := measure(o, m, o.RawDuration, run)
	res := &CaseResult{Case: fmt.Sprintf("mutex-k%d", k),
		Params: map[string]any{"clients": k, "hold_ms": ms(o.MutexHold), "session_ttl_s": o.MutexTTL,
			"duration_s": o.RawDuration.Seconds()},
		Window: w, Proc: proc, Headline: map[string]float64{}}
	res.Anomalies = baseAnomalies(w)
	h := res.Headline
	headlineOp(h, w, "mutex_lock", "lock")
	headlineOp(h, w, "mutex_session", "session")
	headlineOp(h, w, "mutex_unlock", "unlock")
	headlineDist(h, w, "mutex_cycle", "cycle")
	h["errors"] = float64(w.TotalErrors)
	headlineProc(h, proc)
	return res, nil
}
