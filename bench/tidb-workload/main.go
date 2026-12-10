// Command tidb-workload replays the etcd traffic of TiDB servers and one PD leader against an
// etcd v3 endpoint and reports throughput, latency, server CPU and RSS, and anomalies.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"time"
)

const toolVersion = "1"

type Opts struct {
	Endpoints      []string
	Label          string
	Out            string
	Seed           int64
	Pids           []int
	Duration       time.Duration
	StartConc      int
	PD             PDConfig
	CompactEvery   time.Duration
	MaxInflight    int
	FailoverIters  int
	FailoverTTL    int
	ChurnLife      time.Duration
	ChurnCrashFrac float64
	ChurnCrashTTL  int
	RawDuration    time.Duration
	RawWarmup      time.Duration
	ValueSize      int
	WorkersPerConn int
	MutexHold      time.Duration
	MutexTTL       int
}

type Report struct {
	Tool      string        `json:"tool"`
	Version   string        `json:"version"`
	Label     string        `json:"label"`
	Endpoints []string      `json:"endpoints"`
	Scenario  string        `json:"scenario"`
	Seed      int64         `json:"seed"`
	Args      []string      `json:"args"`
	Host      string        `json:"host"`
	GoVersion string        `json:"go_version"`
	Started   time.Time     `json:"started"`
	Finished  time.Time     `json:"finished"`
	Cases     []*CaseResult `json:"cases"`
	Failures  []string      `json:"failures,omitempty"`
}

func ints(s string) []int {
	var out []int
	for _, f := range strings.Split(s, ",") {
		if f = strings.TrimSpace(f); f == "" {
			continue
		}
		v, err := strconv.Atoi(f)
		if err != nil {
			fmt.Fprintf(os.Stderr, "bad integer %q\n", f)
			os.Exit(2)
		}
		out = append(out, v)
	}
	return out
}

func floats(s string) []float64 {
	var out []float64
	for _, f := range strings.Split(s, ",") {
		if f = strings.TrimSpace(f); f == "" {
			continue
		}
		v, err := strconv.ParseFloat(f, 64)
		if err != nil {
			fmt.Fprintf(os.Stderr, "bad number %q\n", f)
			os.Exit(2)
		}
		out = append(out, v)
	}
	return out
}

func strs(s string) []string {
	var out []string
	for _, f := range strings.Split(s, ",") {
		if f = strings.TrimSpace(f); f != "" {
			out = append(out, f)
		}
	}
	return out
}

func main() {
	var (
		endpoints  = flag.String("endpoints", "127.0.0.1:2379", "comma-separated etcd endpoints")
		scenario   = flag.String("scenario", "steady", "steady, ddl, failover, churn, raw, mutex, or a comma list")
		label      = flag.String("label", "", "server label stored in the report")
		out        = flag.String("out", "", "JSON report path; empty prints only the summary")
		seed       = flag.Int64("seed", 1, "random seed")
		pids       = flag.String("pids", "", "comma-separated server PIDs to sample from /proc")
		duration   = flag.Duration("duration", 60*time.Second, "default window of steady, ddl, and churn cases")
		steadyDur  = flag.Duration("steady-duration", 0, "window of steady cases; 0 uses -duration")
		ddlDur     = flag.Duration("ddl-duration", 0, "window of ddl cases; 0 uses -duration")
		churnDur   = flag.Duration("churn-duration", 0, "window of churn cases; 0 uses -duration")
		pollN      = flag.String("poll-instances", "", "TiDB server counts for poll mode; empty uses -ddl-instances")
		instances  = flag.String("instances", "10,100,500", "TiDB server counts for steady")
		ddlN       = flag.String("ddl-instances", "100,500", "TiDB server counts for ddl")
		ddlRates   = flag.String("ddl-rates", "10,50,200", "schema version bumps per second")
		syncModes  = flag.String("sync-modes", "mdl", "mdl and/or poll")
		maxInfl    = flag.Int("max-inflight", 1000, "most concurrent DDL jobs")
		compactEv  = flag.Duration("compact-every", 10*time.Second, "compaction period in ddl; 0 disables")
		foN        = flag.Int("failover-instances", 100, "TiDB server count for failover")
		foModes    = flag.String("failover-modes", "revoke,resign,expire", "revoke, resign, expire")
		foIters    = flag.Int("failover-iters", 10, "failovers per mode")
		foTTL      = flag.Int("failover-ttl", 10, "DDL owner session TTL in seconds for expire mode")
		churnN     = flag.Int("churn-instances", 100, "stable TiDB servers during churn")
		churnRates = flag.String("churn-rates", "2,10,50", "joins per second")
		churnLife  = flag.Duration("churn-life", 10*time.Second, "life of a joined server")
		crashFrac  = flag.Float64("churn-crash-frac", 0.2, "share of joined servers that crash")
		crashTTL   = flag.Int("churn-crash-ttl", 6, "session TTL of servers that will crash")
		rawOps     = flag.String("raw-ops", "put,txn,range,scan100,watch", "raw operations")
		rawConc    = flag.String("raw-conc", "1,16,64", "raw concurrency levels")
		rawDur     = flag.Duration("raw-duration", 10*time.Second, "window of raw and mutex cases")
		rawWarm    = flag.Duration("raw-warmup", 2*time.Second, "warm-up of raw and mutex cases")
		valueSize  = flag.Int("value-size", 1024, "raw value size in bytes")
		perConn    = flag.Int("workers-per-conn", 8, "raw workers that share one client")
		mutexK     = flag.String("mutex-clients", "2,8,32", "clients on one concurrency.Mutex")
		mutexHold  = flag.Duration("mutex-hold", time.Millisecond, "lock hold time")
		mutexTTL   = flag.Int("mutex-ttl", 10, "mutex session TTL (pkg/session/bootstrap.go:215)")
		startConc  = flag.Int("start-concurrency", 32, "TiDB servers that start at once")
		tsoEvery   = flag.Duration("pd-tso-interval", 3*time.Second, "PD TSO window save period")
		pdLease    = flag.Int64("pd-lease", 5, "PD leader lease in seconds")
		waitReady  = flag.Duration("wait-ready", 60*time.Second, "wait for the endpoint to accept a Put")
	)
	flag.Parse()
	o := &Opts{Endpoints: strs(*endpoints), Label: *label, Out: *out, Seed: *seed,
		Pids: ints(*pids), Duration: *duration, StartConc: *startConc,
		PD:           PDConfig{LeaderLease: *pdLease, TSOSaveInterval: *tsoEvery, MinResolvedTS: time.Second, IDAllocInterval: 10 * time.Second},
		CompactEvery: *compactEv, MaxInflight: *maxInfl, FailoverIters: *foIters,
		FailoverTTL: *foTTL, ChurnLife: *churnLife, ChurnCrashFrac: *crashFrac,
		ChurnCrashTTL: *crashTTL, RawDuration: *rawDur, RawWarmup: *rawWarm,
		ValueSize: *valueSize, WorkersPerConn: *perConn, MutexHold: *mutexHold, MutexTTL: *mutexTTL}
	host, _ := os.Hostname()
	rep := &Report{Tool: "tidb-workload", Version: toolVersion, Label: o.Label,
		Endpoints: o.Endpoints, Scenario: *scenario, Seed: o.Seed, Args: os.Args[1:], Host: host,
		GoVersion: runtime.Version(), Started: time.Now()}

	if err := waitForReady(o, *waitReady); err != nil {
		fmt.Fprintln(os.Stderr, "endpoint not ready:", err)
		os.Exit(1)
	}
	cleanupKeys(o.Endpoints)
	add := func(r *CaseResult, err error, name string) {
		if err != nil {
			msg := fmt.Sprintf("%s: %v", name, err)
			fmt.Fprintln(os.Stderr, "FAILED", msg)
			rep.Failures = append(rep.Failures, msg)
			cleanupKeys(o.Endpoints)
			return
		}
		rep.Cases = append(rep.Cases, r)
		printCase(r)
		writeReport(rep, o.Out)
	}
	pick := func(d time.Duration) time.Duration {
		if d > 0 {
			return d
		}
		return *duration
	}
	for _, sc := range strs(*scenario) {
		switch sc {
		case "steady":
			o.Duration = pick(*steadyDur)
		case "ddl":
			o.Duration = pick(*ddlDur)
		case "churn":
			o.Duration = pick(*churnDur)
		}
		switch sc {
		case "steady":
			for _, n := range ints(*instances) {
				r, err := runSteady(o, n)
				add(r, err, fmt.Sprintf("steady-n%d", n))
			}
		case "ddl":
			for _, mode := range strs(*syncModes) {
				ns := ints(*ddlN)
				if mode == "poll" && *pollN != "" {
					ns = ints(*pollN)
				}
				for _, n := range ns {
					for _, rate := range ints(*ddlRates) {
						r, err := runDDL(o, n, rate, mode)
						add(r, err, fmt.Sprintf("ddl-%s-n%d-r%d", mode, n, rate))
					}
				}
			}
		case "failover":
			for _, mode := range strs(*foModes) {
				r, err := runFailover(o, *foN, mode)
				add(r, err, "failover-"+mode)
			}
		case "churn":
			for _, rate := range floats(*churnRates) {
				r, err := runChurn(o, *churnN, rate)
				add(r, err, fmt.Sprintf("churn-r%g", rate))
			}
		case "raw":
			if err := prepopulate(o); err != nil {
				add(nil, err, "raw-prepopulate")
				continue
			}
			for _, op := range strs(*rawOps) {
				for _, c := range ints(*rawConc) {
					r, err := runRaw(o, op, c)
					add(r, err, fmt.Sprintf("raw-%s-c%d", op, c))
				}
			}
			cleanupKeys(o.Endpoints)
		case "leasecheck":
			for _, hold := range []time.Duration{0, 5 * time.Second, 25 * time.Second} {
				r, err := runLeaseCheck(o, 20, 10, hold, 90)
				add(r, err, fmt.Sprintf("leasecheck-h%v", hold))
			}
		case "mutex":
			for _, k := range ints(*mutexK) {
				r, err := runMutex(o, k)
				add(r, err, fmt.Sprintf("mutex-k%d", k))
			}
		default:
			fmt.Fprintln(os.Stderr, "unknown scenario", sc)
			os.Exit(2)
		}
	}
	rep.Finished = time.Now()
	writeReport(rep, o.Out)
	if len(rep.Failures) > 0 {
		os.Exit(1)
	}
}

func waitForReady(o *Opts, limit time.Duration) error {
	deadline := time.Now().Add(limit)
	var last error
	for time.Now().Before(deadline) {
		cli, err := newClient(o.Endpoints)
		if err == nil {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			_, err = cli.Put(ctx, "/bench/ready", "1")
			cancel()
			cli.Close()
			if err == nil {
				return nil
			}
		}
		last = err
		time.Sleep(500 * time.Millisecond)
	}
	return last
}

func writeReport(rep *Report, path string) {
	if path == "" {
		return
	}
	b, err := json.MarshalIndent(rep, "", "  ")
	if err != nil {
		fmt.Fprintln(os.Stderr, "marshal:", err)
		return
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, b, 0o644); err == nil {
		os.Rename(tmp, path)
	}
}

func printCase(r *CaseResult) {
	keys := make([]string, 0, len(r.Headline))
	for k := range r.Headline {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var b strings.Builder
	fmt.Fprintf(&b, "%-28s", r.Case)
	for _, k := range keys {
		fmt.Fprintf(&b, " %s=%g", k, r.Headline[k])
	}
	if len(r.Anomalies) > 0 {
		fmt.Fprintf(&b, " ANOMALIES=%v", r.Anomalies)
	}
	fmt.Println(b.String())
	if r.Window != nil {
		names := make([]string, 0, len(r.Window.Ops))
		for k := range r.Window.Ops {
			names = append(names, k)
		}
		sort.Strings(names)
		for _, k := range names {
			s := r.Window.Ops[k]
			fmt.Printf("    %-26s n=%-7d %9.1f/s p50=%7.2f p95=%7.2f p99=%7.2f max=%8.2f ms cmp_fail=%d err=%v\n",
				k, s.Count, s.Rate, s.P50, s.P95, s.P99, s.Max, s.CmpFail, s.Errors)
		}
	}
}
