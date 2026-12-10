package main

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// errCmpFailed marks a transaction whose compare failed. It is an expected conflict, not a
// transport or server error, so the recorder counts it apart.
var errCmpFailed = errors.New("compare failed")

// Recorder collects samples for one measurement window.
type Recorder struct {
	mu       sync.Mutex
	start    time.Time
	ops      map[string]*opStat
	dists    map[string]*[]float64 // values in milliseconds
	counters map[string]int64
	notes    []string
}

type opStat struct {
	lat     []float64 // milliseconds
	errs    map[string]int64
	samples map[string]string
	cmpFail int64
}

func NewRecorder() *Recorder {
	return &Recorder{start: time.Now(), ops: map[string]*opStat{},
		dists: map[string]*[]float64{}, counters: map[string]int64{}}
}

// Metrics routes samples to the current recorder. A scenario swaps the recorder to exclude its
// setup phase from the measurement window.
type Metrics struct{ cur atomic.Pointer[Recorder] }

func NewMetrics() *Metrics {
	m := &Metrics{}
	m.cur.Store(NewRecorder())
	return m
}

// Swap starts a new window and returns the old one.
func (m *Metrics) Swap() *Recorder { return m.cur.Swap(NewRecorder()) }
func (m *Metrics) R() *Recorder    { return m.cur.Load() }

// Op records one operation with its start time. A nil error is a success. errCmpFailed counts as
// a successful round trip with a failed compare.
func (m *Metrics) Op(name string, start time.Time, err error) {
	m.R().op(name, time.Since(start), err)
}

func (m *Metrics) Dist(name string, d time.Duration) { m.R().dist(name, d) }
func (m *Metrics) Inc(name string, n int64)          { m.R().inc(name, n) }
func (m *Metrics) Note(format string, args ...any)   { m.R().note(fmt.Sprintf(format, args...)) }

func (r *Recorder) op(name string, d time.Duration, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	s := r.ops[name]
	if s == nil {
		s = &opStat{errs: map[string]int64{}, samples: map[string]string{}}
		r.ops[name] = s
	}
	switch {
	case err == nil:
		s.lat = append(s.lat, ms(d))
	case errors.Is(err, errCmpFailed):
		s.lat = append(s.lat, ms(d))
		s.cmpFail++
	default:
		class := classify(err)
		s.errs[class]++
		if _, ok := s.samples[class]; !ok {
			msg := err.Error()
			if len(msg) > 200 {
				msg = msg[:200]
			}
			s.samples[class] = msg
		}
	}
}

func (r *Recorder) dist(name string, d time.Duration) {
	r.mu.Lock()
	defer r.mu.Unlock()
	p := r.dists[name]
	if p == nil {
		p = &[]float64{}
		r.dists[name] = p
	}
	*p = append(*p, ms(d))
}

func (r *Recorder) inc(name string, n int64) {
	r.mu.Lock()
	r.counters[name] += n
	r.mu.Unlock()
}

func (r *Recorder) note(s string) {
	r.mu.Lock()
	if len(r.notes) < 200 {
		r.notes = append(r.notes, time.Now().Format("15:04:05.000")+" "+s)
	}
	r.mu.Unlock()
}

func ms(d time.Duration) float64 { return float64(d) / float64(time.Millisecond) }

// classify maps an error to a short class. Expected compare failures never reach here.
func classify(err error) string {
	if errors.Is(err, context.DeadlineExceeded) {
		return "deadline"
	}
	if errors.Is(err, context.Canceled) {
		return "canceled"
	}
	switch {
	case errors.Is(err, rpctypes.ErrLeaseNotFound):
		return "lease_not_found"
	case errors.Is(err, rpctypes.ErrCompacted):
		return "compacted"
	case errors.Is(err, rpctypes.ErrNoSpace):
		return "nospace"
	case errors.Is(err, rpctypes.ErrTooManyRequests):
		return "too_many_requests"
	case errors.Is(err, rpctypes.ErrNoLeader):
		return "no_leader"
	}
	if st, ok := status.FromError(err); ok && st.Code() != codes.OK && st.Code() != codes.Unknown {
		return "grpc_" + strings.ToLower(st.Code().String())
	}
	var ee rpctypes.EtcdError
	if errors.As(err, &ee) {
		return "etcd_" + strings.ReplaceAll(ee.Error(), " ", "_")
	}
	return "other"
}

// OpSummary is the JSON form of one operation type.
type OpSummary struct {
	Count     int               `json:"count"`
	Rate      float64           `json:"ops_per_s"`
	P50       float64           `json:"p50_ms"`
	P95       float64           `json:"p95_ms"`
	P99       float64           `json:"p99_ms"`
	Max       float64           `json:"max_ms"`
	Mean      float64           `json:"mean_ms"`
	CmpFail   int64             `json:"cmp_fail,omitempty"`
	Errors    map[string]int64  `json:"errors,omitempty"`
	ErrSample map[string]string `json:"error_samples,omitempty"`
}

// DistSummary is the JSON form of one derived distribution.
type DistSummary struct {
	Count int     `json:"count"`
	P50   float64 `json:"p50_ms"`
	P95   float64 `json:"p95_ms"`
	P99   float64 `json:"p99_ms"`
	Max   float64 `json:"max_ms"`
	Min   float64 `json:"min_ms"`
	Mean  float64 `json:"mean_ms"`
}

type WindowSummary struct {
	Seconds  float64                 `json:"seconds"`
	Ops      map[string]*OpSummary   `json:"ops"`
	Dists    map[string]*DistSummary `json:"dists,omitempty"`
	Counters map[string]int64        `json:"counters,omitempty"`
	Notes    []string                `json:"notes,omitempty"`
	// Totals over all ops in the window.
	TotalOps    int     `json:"total_ops"`
	TotalRate   float64 `json:"total_ops_per_s"`
	TotalErrors int64   `json:"total_errors"`
	TotalCmp    int64   `json:"total_cmp_fail"`
}

// Summarize freezes the recorder. elapsed overrides the window length when positive.
func (r *Recorder) Summarize(elapsed time.Duration) *WindowSummary {
	r.mu.Lock()
	defer r.mu.Unlock()
	if elapsed <= 0 {
		elapsed = time.Since(r.start)
	}
	sec := elapsed.Seconds()
	w := &WindowSummary{Seconds: round3(sec), Ops: map[string]*OpSummary{},
		Dists: map[string]*DistSummary{}, Counters: map[string]int64{}}
	for name, s := range r.ops {
		o := &OpSummary{Count: len(s.lat), CmpFail: s.cmpFail}
		if len(s.errs) > 0 {
			o.Errors = map[string]int64{}
			o.ErrSample = map[string]string{}
			for k, v := range s.errs {
				o.Errors[k] = v
				o.ErrSample[k] = s.samples[k]
				w.TotalErrors += v
			}
		}
		o.Rate = round3(float64(len(s.lat)) / sec)
		o.P50, o.P95, o.P99, o.Max, _, o.Mean = pct(s.lat)
		w.Ops[name] = o
		w.TotalOps += len(s.lat)
		w.TotalCmp += s.cmpFail
	}
	w.TotalRate = round3(float64(w.TotalOps) / sec)
	for name, p := range r.dists {
		d := &DistSummary{Count: len(*p)}
		d.P50, d.P95, d.P99, d.Max, d.Min, d.Mean = pct(*p)
		w.Dists[name] = d
	}
	for k, v := range r.counters {
		w.Counters[k] = v
	}
	w.Notes = append(w.Notes, r.notes...)
	return w
}

func pct(v []float64) (p50, p95, p99, max, min, mean float64) {
	if len(v) == 0 {
		return
	}
	s := append([]float64(nil), v...)
	sort.Float64s(s)
	at := func(q float64) float64 {
		i := int(math.Ceil(q*float64(len(s)))) - 1
		if i < 0 {
			i = 0
		}
		return round3(s[i])
	}
	sum := 0.0
	for _, x := range s {
		sum += x
	}
	return at(0.50), at(0.95), at(0.99), round3(s[len(s)-1]), round3(s[0]),
		round3(sum / float64(len(s)))
}

func round3(x float64) float64 { return math.Round(x*1000) / 1000 }
