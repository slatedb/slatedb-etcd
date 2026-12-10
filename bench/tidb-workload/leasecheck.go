package main

import (
	"context"
	"fmt"
	"sync"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/client/v3/concurrency"
)

// runLeaseCheck closes sessions after their keepalive streams ran for a while, then asks the
// server for each lease. A revoked lease must stay gone. It isolates the revoke path of the
// fleet teardown.
func runLeaseCheck(o *Opts, clients, perClient int, hold time.Duration, ttl int) (*CaseResult, error) {
	m := NewMetrics()
	type rec struct {
		id  clientv3.LeaseID
		cli *clientv3.Client
	}
	var mu sync.Mutex
	var leases []rec
	cs := make([]*clientv3.Client, clients)
	for i := range cs {
		c, err := newClient(o.Endpoints)
		if err != nil {
			closeAll(cs[:i])
			return nil, err
		}
		cs[i] = c
	}
	defer closeAll(cs)
	var sessions [][]*concurrency.Session
	sessions = make([][]*concurrency.Session, clients)
	var wg sync.WaitGroup
	for i := 0; i < clients; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			for j := 0; j < perClient; j++ {
				t := time.Now()
				s, err := concurrency.NewSession(cs[i], concurrency.WithTTL(ttl))
				m.Op("session_create", t, err)
				if err != nil {
					continue
				}
				sessions[i] = append(sessions[i], s)
				mu.Lock()
				leases = append(leases, rec{s.Lease(), cs[i]})
				mu.Unlock()
			}
		}(i)
	}
	wg.Wait()
	time.Sleep(hold)
	t0 := time.Now()
	for i := 0; i < clients; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			for _, s := range sessions[i] {
				t := time.Now()
				err := s.Close()
				m.Op("session_close_revoke", t, err)
			}
		}(i)
	}
	wg.Wait()
	closeDur := time.Since(t0)
	alive := func() (int, []string) {
		n := 0
		var samples []string
		for _, r := range leases {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			resp, err := r.cli.TimeToLive(ctx, r.id)
			cancel()
			if err == nil && resp.TTL > 0 {
				n++
				if len(samples) < 5 {
					samples = append(samples, fmt.Sprintf("%x ttl=%d granted=%d", int64(r.id), resp.TTL, resp.GrantedTTL))
				}
			}
		}
		return n, samples
	}
	n1, s1 := alive()
	time.Sleep(3 * time.Second)
	n2, s2 := alive()
	w := m.Swap().Summarize(0)
	res := &CaseResult{Case: fmt.Sprintf("leasecheck-c%d-s%d-h%v", clients, perClient, hold),
		Params: map[string]any{"clients": clients, "sessions_per_client": perClient,
			"hold_s": hold.Seconds(), "ttl_s": ttl},
		Window: w, Headline: map[string]float64{},
		Checks: map[string]any{"leases": len(leases), "alive_after_revoke": n1, "alive_samples": s1,
			"alive_after_3s": n2, "alive_samples_3s": s2, "close_ms": round3(ms(closeDur))}}
	res.Anomalies = []string{}
	if n1 > 0 || n2 > 0 {
		res.Anomalies = append(res.Anomalies, fmt.Sprintf("revoked_leases_alive=%d (after 3s: %d) of %d", n1, n2, len(leases)))
	}
	res.Headline["alive_after_revoke"] = float64(n1)
	res.Headline["alive_after_3s"] = float64(n2)
	res.Headline["leases"] = float64(len(leases))
	return res, nil
}
