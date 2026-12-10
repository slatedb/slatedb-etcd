package main

// This file simulates the etcd traffic of one PD leader. Comments cite github.com/tikv/pd at
// v8.5.8 unless they name master.

import (
	"context"
	"encoding/binary"
	"strconv"
	"sync"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
)

type PDConfig struct {
	LeaderLease     int64         // server/config/config.go:178 defaultLeaderLease = 5
	TSOSaveInterval time.Duration // config.go:230 DefaultTSOSaveInterval = leader lease
	MinResolvedTS   time.Duration // config.go:215 DefaultMinResolvedTSPersistenceInterval = 1s
	IDAllocInterval time.Duration // depends on region splits; pkg/id/id.go step 1000
}

func defaultPDConfig() PDConfig {
	return PDConfig{LeaderLease: 5, TSOSaveInterval: 3 * time.Second,
		MinResolvedTS: time.Second, IDAllocInterval: 10 * time.Second}
}

type PD struct {
	cfg       PDConfig
	m         *Metrics
	cli       *clientv3.Client
	ctx       context.Context
	cancel    context.CancelFunc
	wg        sync.WaitGroup
	lease     clientv3.LeaseID
	leaderKey string
	leaderVal string
	root      string
}

func StartPD(cfg PDConfig, m *Metrics, endpoints []string) (*PD, error) {
	cli, err := newClient(endpoints)
	if err != nil {
		return nil, err
	}
	p := &PD{cfg: cfg, m: m, cli: cli, root: "/pd/7412345678901234567"}
	p.ctx, p.cancel = context.WithCancel(context.Background())
	p.leaderKey = p.root + "/leader"
	// The leader value is a serialized pdpb.Member, about 150 bytes.
	p.leaderVal = "\n\x04pd-0\x10\xb9\xe0\xa8\xf6\x9e\xa5\xd2\xb5f\x1a\x15http://127.0.0.1:2380" +
		"\"\x15http://127.0.0.1:2379*\x06v8.5.8:(e2bc9d7d4a6d1f3e9c2b8a7f6e5d4c3b2a190807" +
		"@\x01J\x07default"
	if err := p.campaign(); err != nil {
		cli.Close()
		return nil, err
	}
	p.loop(time.Duration(cfg.LeaderLease)*time.Second/3, p.keepAlive)
	p.loop(cfg.TSOSaveInterval, p.saveTSO)
	p.loop(cfg.MinResolvedTS, p.saveMinResolvedTS)
	p.loop(cfg.IDAllocInterval, p.allocID)
	p.wg.Add(1)
	go func() { defer p.wg.Done(); p.watchLeader() }()
	return p, nil
}

func (p *PD) Stop() {
	p.cancel()
	p.wg.Wait()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	p.cli.Revoke(ctx, p.lease)
	cancel()
	p.cli.Close()
}

func (p *PD) opCtx() (context.Context, context.CancelFunc) {
	return context.WithTimeout(p.ctx, 3*time.Second)
}

// campaign copies Leadership.Campaign (pkg/election/leadership.go:166-205).
func (p *PD) campaign() error {
	ctx, cancel := p.opCtx()
	defer cancel()
	t := time.Now()
	g, err := p.cli.Grant(ctx, p.cfg.LeaderLease)
	p.m.Op("pd_lease_grant", t, err)
	if err != nil {
		return err
	}
	p.lease = g.ID
	t = time.Now()
	resp, err := p.cli.Txn(ctx).
		If(clientv3.Compare(clientv3.CreateRevision(p.leaderKey), "=", 0)).
		Then(clientv3.OpPut(p.leaderKey, p.leaderVal, clientv3.WithLease(p.lease))).Commit()
	if err == nil && !resp.Succeeded {
		err = errCmpFailed
	}
	p.m.Op("pd_campaign_txn", t, err)
	return err
}

func (p *PD) loop(every time.Duration, f func()) {
	p.wg.Add(1)
	go func() {
		defer p.wg.Done()
		tk := time.NewTicker(every)
		defer tk.Stop()
		for {
			select {
			case <-p.ctx.Done():
				return
			case <-tk.C:
				f()
			}
		}
	}()
}

// keepAlive copies Lease.keepAliveWorker (pkg/election/lease.go): KeepAliveOnce every lease/3.
func (p *PD) keepAlive() {
	ctx, cancel := p.opCtx()
	defer cancel()
	t := time.Now()
	resp, err := p.cli.KeepAliveOnce(ctx, p.lease)
	p.m.Op("pd_keepalive_once", t, err)
	if err == nil && resp.TTL <= 0 {
		p.m.Inc("pd_lease_lost", 1)
	}
}

// saveTSO copies SaveTimestamp on master (pkg/storage/endpoint/tso.go:71-117): read the leader
// key and the timestamp key, then commit a Txn that compares both values.
func (p *PD) saveTSO() {
	ctx, cancel := p.opCtx()
	defer cancel()
	key := p.root + "/timestamp"
	t := time.Now()
	lr, err := p.cli.Get(ctx, p.leaderKey)
	p.m.Op("pd_tso_load_leader", t, err)
	if err != nil {
		return
	}
	if len(lr.Kvs) == 0 || string(lr.Kvs[0].Value) != p.leaderVal {
		p.m.Inc("pd_leader_value_mismatch", 1)
		return
	}
	t = time.Now()
	tr, err := p.cli.Get(ctx, key)
	p.m.Op("pd_tso_load_ts", t, err)
	if err != nil {
		return
	}
	cmps := []clientv3.Cmp{clientv3.Compare(clientv3.Value(p.leaderKey), "=", p.leaderVal)}
	if len(tr.Kvs) == 0 {
		cmps = append(cmps, clientv3.Compare(clientv3.CreateRevision(key), "=", 0))
	} else {
		cmps = append(cmps, clientv3.Compare(clientv3.Value(key), "=", string(tr.Kvs[0].Value)))
	}
	b := make([]byte, 8)
	binary.BigEndian.PutUint64(b, uint64(time.Now().Add(p.cfg.TSOSaveInterval).UnixNano()))
	t = time.Now()
	resp, err := p.cli.Txn(ctx).If(cmps...).Then(clientv3.OpPut(key, string(b))).Commit()
	if err == nil && !resp.Succeeded {
		err = errCmpFailed
	}
	p.m.Op("pd_tso_save_txn", t, err)
}

// saveMinResolvedTS copies runMinResolvedTSJob (server/cluster/cluster.go:2476-2497).
func (p *PD) saveMinResolvedTS() {
	ctx, cancel := p.opCtx()
	defer cancel()
	t := time.Now()
	ts := uint64(time.Now().UnixMilli()) << 18
	_, err := p.cli.Put(ctx, p.root+"/min_resolved_ts", strconv.FormatUint(ts, 16))
	p.m.Op("pd_min_resolved_ts_put", t, err)
}

// allocID copies allocatorImpl.rebaseLocked on master (pkg/id/id.go:159-215): a Txn that checks
// the leader value and the old end, then writes the new end.
func (p *PD) allocID() {
	ctx, cancel := p.opCtx()
	defer cancel()
	key := p.root + "/alloc_id"
	t := time.Now()
	r, err := p.cli.Get(ctx, key)
	p.m.Op("pd_id_load", t, err)
	if err != nil {
		return
	}
	cmps := []clientv3.Cmp{clientv3.Compare(clientv3.Value(p.leaderKey), "=", p.leaderVal)}
	end := uint64(0)
	if len(r.Kvs) == 0 {
		cmps = append(cmps, clientv3.Compare(clientv3.CreateRevision(key), "=", 0))
	} else {
		end = binary.BigEndian.Uint64(r.Kvs[0].Value)
		cmps = append(cmps, clientv3.Compare(clientv3.Value(key), "=", string(r.Kvs[0].Value)))
	}
	b := make([]byte, 8)
	binary.BigEndian.PutUint64(b, end+1000)
	t = time.Now()
	resp, err := p.cli.Txn(ctx).If(cmps...).Then(clientv3.OpPut(key, string(b))).Commit()
	if err == nil && !resp.Succeeded {
		err = errCmpFailed
	}
	p.m.Op("pd_id_alloc_txn", t, err)
}

// watchLeader copies Leadership.Watch (pkg/election/leadership.go:254).
func (p *PD) watchLeader() {
	for p.ctx.Err() == nil {
		for resp := range p.cli.Watch(p.ctx, p.leaderKey) {
			if resp.Err() != nil {
				p.m.Inc("pd_leader_watch_err", 1)
			}
		}
	}
}
