package main

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

// clockTicks is USER_HZ on Linux. All supported Linux targets use 100.
const clockTicks = 100.0

// ProcSampler reads /proc for the server processes once per second. It reports the CPU share
// (100% = one core) and the resident set size of all processes together.
type ProcSampler struct {
	pids  []int
	stop  chan struct{}
	done  chan struct{}
	mu    sync.Mutex
	cpu   []float64 // per-second CPU% of all pids together
	rss   []float64 // MiB, all pids together
	first map[int]float64
	last  map[int]float64
	t0    time.Time
	t1    time.Time
	errs  int
}

type ProcSummary struct {
	Pids       []int   `json:"pids"`
	Seconds    float64 `json:"seconds"`
	CPUAvgPct  float64 `json:"cpu_avg_pct"`
	CPUP95Pct  float64 `json:"cpu_p95_pct"`
	CPUMaxPct  float64 `json:"cpu_max_pct"`
	RSSPeakMiB float64 `json:"rss_peak_mib"`
	RSSEndMiB  float64 `json:"rss_end_mib"`
	ReadErrors int     `json:"read_errors,omitempty"`
}

func StartProcSampler(pids []int) *ProcSampler {
	p := &ProcSampler{pids: pids, stop: make(chan struct{}), done: make(chan struct{}),
		first: map[int]float64{}, last: map[int]float64{}}
	if len(pids) == 0 {
		close(p.done)
		return p
	}
	p.t0 = time.Now()
	for _, pid := range pids {
		if t, err := cpuTicks(pid); err == nil {
			p.first[pid], p.last[pid] = t, t
		}
	}
	go p.loop()
	return p
}

func (p *ProcSampler) loop() {
	defer close(p.done)
	tk := time.NewTicker(time.Second)
	defer tk.Stop()
	prev := time.Now()
	for {
		select {
		case <-p.stop:
			return
		case now := <-tk.C:
			total, rss := 0.0, 0.0
			p.mu.Lock()
			for _, pid := range p.pids {
				t, err := cpuTicks(pid)
				if err != nil {
					p.errs++
					continue
				}
				total += t - p.last[pid]
				p.last[pid] = t
				if r, err := rssMiB(pid); err == nil {
					rss += r
				}
			}
			dt := now.Sub(prev).Seconds()
			prev = now
			p.cpu = append(p.cpu, 100*total/clockTicks/dt)
			p.rss = append(p.rss, rss)
			p.t1 = now
			p.mu.Unlock()
		}
	}
}

func (p *ProcSampler) Stop() *ProcSummary {
	if len(p.pids) == 0 {
		return nil
	}
	close(p.stop)
	<-p.done
	p.mu.Lock()
	defer p.mu.Unlock()
	s := &ProcSummary{Pids: p.pids, ReadErrors: p.errs}
	if p.t1.IsZero() {
		return s
	}
	s.Seconds = round3(p.t1.Sub(p.t0).Seconds())
	used := 0.0
	for pid, f := range p.first {
		used += p.last[pid] - f
	}
	if s.Seconds > 0 {
		s.CPUAvgPct = round3(100 * used / clockTicks / s.Seconds)
	}
	_, s.CPUP95Pct, _, s.CPUMaxPct, _, _ = pct(p.cpu)
	_, _, _, s.RSSPeakMiB, _, _ = pct(p.rss)
	if len(p.rss) > 0 {
		s.RSSEndMiB = round3(p.rss[len(p.rss)-1])
	}
	return s
}

func cpuTicks(pid int) (float64, error) {
	b, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		return 0, err
	}
	// Field 2 is "(comm)" and can hold spaces. Parse after the last ')'.
	s := string(b)
	i := strings.LastIndexByte(s, ')')
	if i < 0 {
		return 0, fmt.Errorf("bad stat")
	}
	f := strings.Fields(s[i+1:])
	// f[0] is field 3 (state); utime is field 14 and stime is field 15.
	if len(f) < 13 {
		return 0, fmt.Errorf("short stat")
	}
	u, err1 := strconv.ParseFloat(f[11], 64)
	st, err2 := strconv.ParseFloat(f[12], 64)
	if err1 != nil || err2 != nil {
		return 0, fmt.Errorf("bad stat numbers")
	}
	return u + st, nil
}

func rssMiB(pid int) (float64, error) {
	b, err := os.ReadFile(fmt.Sprintf("/proc/%d/status", pid))
	if err != nil {
		return 0, err
	}
	for _, line := range strings.Split(string(b), "\n") {
		if strings.HasPrefix(line, "VmRSS:") {
			f := strings.Fields(line)
			if len(f) >= 2 {
				kb, err := strconv.ParseFloat(f[1], 64)
				return kb / 1024, err
			}
		}
	}
	return 0, fmt.Errorf("no VmRSS")
}
