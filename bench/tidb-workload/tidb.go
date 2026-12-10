package main

// This file simulates the etcd traffic of one TiDB server. Each comment cites the TiDB master
// source (commit 77d801c00b) that the code copies. Paths are relative to github.com/pingcap/tidb.

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.etcd.io/etcd/api/v3/mvccpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/client/v3/concurrency"
	"go.uber.org/zap"
)

const (
	pathServerInfo    = "/tidb/server/info"                    // pkg/domain/serverinfo/info.go:30
	pathMinStartTS    = "/tidb/server/minstartts"              // pkg/domain/infosync/info.go:70
	pathStatusAddr    = "/tidb/server/status_addr"             // serverinfo/status_endpoint_claim.go:38
	pathTopology      = "/topology/tidb"                       // pkg/domain/serverinfo/info.go:36
	pathAllSchemaVers = "/tidb/ddl/all_schema_versions"        // pkg/ddl/util/util.go:60
	pathSchemaByJob   = "/tidb/ddl/all_schema_by_job_versions" // pkg/ddl/util/util.go:63
	pathGlobalVer     = "/tidb/ddl/global_schema_version"      // pkg/ddl/util/util.go:65
	pathGlobalState   = "/tidb/server/global_state"            // pkg/ddl/util/util.go:70
	pathServerID      = "/tidb/server_id"                      // pkg/domain/domain.go:2745

	ownerDDL    = "/tidb/ddl/fg/owner"           // pkg/ddl/util/util.go:58
	ownerStats  = "/tidb/stats/owner"            // pkg/statistics/handle/handle.go:45
	ownerBind   = "/tidb/bindinfo/owner"         // pkg/bindinfo/binding_handle.go:30
	ownerAutoID = "tidb/autoid/leader"           // pkg/autoid_service/autoid.go:48
	ownerTTLJob = "/tidb/ttl_job_manager/leader" // pkg/ttl/ttlworker/job_manager.go:51
)

var allOwnerKeys = []string{ownerDDL, ownerStats, ownerBind, ownerAutoID, ownerTTLJob}

// SimConfig holds the TiDB constants. The defaults are the TiDB defaults.
type SimConfig struct {
	OwnerTTL        int           // pkg/owner/manager.go:266 ManagerSessionTTL = 60
	SessionTTL      int           // pkg/ddl/util/util.go:75 SessionTTL = 90
	TopologyTTL     int           // pkg/domain/serverinfo/info.go:38 TopologySessionTTL = 45
	TopologyRefresh time.Duration // pkg/domain/serverinfo/info.go:40 TopologyTimeToRefresh = 30s
	MinTSInterval   time.Duration // pkg/domain/serverinfo/info.go:42 minTSReportInterval = 30s
	ServerIDTTL     int           // pkg/domain/domain.go:2756 serverIDTTL = 12h
	ServerIDRefresh time.Duration // pkg/domain/domain.go:2758 serverIDTimeToKeepAlive = 5m
	OpTimeout       time.Duration // pkg/util/etcd/etcd.go KeyOpDefaultTimeout = 2s; owner uses 5s
	Owners          []string
	SyncMode        string // "mdl" (default since v6.3) or "poll"
	Observe         bool   // run an Observe on the DDL election in each instance
	SetOpOnOwner    bool   // new DDL owner runs SetOwnerOpValue once
	ConnPerInstance bool
	DDLOwnerTTL     int // overrides OwnerTTL for the DDL owner session when positive
}

func defaultSimConfig() SimConfig {
	return SimConfig{OwnerTTL: 60, SessionTTL: 90, TopologyTTL: 45,
		TopologyRefresh: 30 * time.Second, MinTSInterval: 30 * time.Second,
		ServerIDTTL: 12 * 3600, ServerIDRefresh: 5 * time.Minute, OpTimeout: 5 * time.Second,
		Owners: allOwnerKeys, SyncMode: "mdl", ConnPerInstance: true}
}

// issue records when the owner wrote one global schema version.
type issue struct {
	job int64
	at  time.Time
}

// Sim is the set of simulated TiDB servers that share one etcd cluster.
type Sim struct {
	cfg       SimConfig
	m         *Metrics
	endpoints []string
	seed      int64

	mu    sync.Mutex
	insts map[int]*Instance

	issued sync.Map // version -> issue

	ownerMu    sync.Mutex
	ownerCh    chan struct{} // closed and replaced on each owner change
	ddlOwner   *ownerMgr
	ddlOwnerAt time.Time
	obsCh      chan struct{} // closed and replaced on each observed change
	onNewOwner func(o *ownerMgr)
	sharedCli  *clientv3.Client
}

func NewSim(cfg SimConfig, m *Metrics, endpoints []string, seed int64) *Sim {
	return &Sim{cfg: cfg, m: m, endpoints: endpoints, seed: seed, insts: map[int]*Instance{},
		ownerCh: make(chan struct{}), obsCh: make(chan struct{})}
}

func newClient(endpoints []string) (*clientv3.Client, error) {
	return clientv3.New(clientv3.Config{
		Endpoints:            endpoints,
		DialTimeout:          10 * time.Second,
		DialKeepAliveTime:    10 * time.Second,
		DialKeepAliveTimeout: 3 * time.Second,
		Logger:               zap.NewNop(),
		// TiDB sets a large receive limit for the PD etcd client.
		MaxCallRecvMsgSize: 256 << 20,
	})
}

func (s *Sim) client() (*clientv3.Client, error) {
	if s.cfg.ConnPerInstance {
		return newClient(s.endpoints)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.sharedCli == nil {
		c, err := newClient(s.endpoints)
		if err != nil {
			return nil, err
		}
		s.sharedCli = c
	}
	return s.sharedCli, nil
}

func (s *Sim) Instances() []*Instance {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]*Instance, 0, len(s.insts))
	for _, in := range s.insts {
		out = append(out, in)
	}
	return out
}

func (s *Sim) Owner() (*ownerMgr, time.Time, chan struct{}) {
	s.ownerMu.Lock()
	defer s.ownerMu.Unlock()
	return s.ddlOwner, s.ddlOwnerAt, s.ownerCh
}

func (s *Sim) setOwner(o *ownerMgr, owner bool, at time.Time) {
	s.ownerMu.Lock()
	if owner {
		s.ddlOwner, s.ddlOwnerAt = o, at
	} else if s.ddlOwner == o {
		s.ddlOwner = nil
	}
	close(s.ownerCh)
	s.ownerCh = make(chan struct{})
	cb := s.onNewOwner
	s.ownerMu.Unlock()
	if owner && cb != nil {
		cb(o)
	}
}

func (s *Sim) obsChanged() chan struct{} {
	s.ownerMu.Lock()
	defer s.ownerMu.Unlock()
	return s.obsCh
}

func (s *Sim) notifyObs() {
	s.ownerMu.Lock()
	close(s.obsCh)
	s.obsCh = make(chan struct{})
	s.ownerMu.Unlock()
}

// Instance is one simulated TiDB server.
type Instance struct {
	sim    *Sim
	cfg    SimConfig
	m      *Metrics
	idx    int
	id     string
	addr   string
	cli    *clientv3.Client
	ownCli bool
	ctx    context.Context
	cancel context.CancelFunc
	// loopCtx ends the background loops before a shutdown closes the sessions.
	loopCtx    context.Context
	loopCancel context.CancelFunc
	wg         sync.WaitGroup
	rng        *rand.Rand

	infoSess, topoSess, schemaSess, stateSess, sidSess atomic.Pointer[msess]
	owners                                             map[string]*ownerMgr

	lastVer  atomic.Int64 // last global version seen by the watch
	ackQ     chan int64
	obsMu    sync.Mutex
	obsOwner string
	obsAt    time.Time
	started  time.Time
	crashed  atomic.Bool
}

// msess is a concurrency.Session with an observer of its keepalive stream.
type msess struct {
	s         *concurrency.Session
	id        clientv3.LeaseID
	ttl       int
	purpose   string
	cancelObs context.CancelFunc
	closing   atomic.Bool
}

func instanceID(seed int64, idx int) string {
	r := rand.New(rand.NewSource(seed*1000003 + int64(idx)))
	b := make([]byte, 16)
	r.Read(b)
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

func instanceAddr(idx int) string {
	return fmt.Sprintf("10.%d.%d.%d:4000", 1+idx/65536, (idx/256)%256, idx%256)
}

func (s *Sim) NewInstance(idx int, addr string) *Instance {
	if addr == "" {
		addr = instanceAddr(idx)
	}
	in := &Instance{sim: s, cfg: s.cfg, m: s.m, idx: idx, id: instanceID(s.seed, idx), addr: addr,
		owners: map[string]*ownerMgr{}, ackQ: make(chan int64, 4096),
		rng: rand.New(rand.NewSource(s.seed + int64(idx)*7919))}
	in.ctx, in.cancel = context.WithCancel(context.Background())
	in.loopCtx, in.loopCancel = context.WithCancel(in.ctx)
	return in
}

func (in *Instance) opCtx() (context.Context, context.CancelFunc) {
	return context.WithTimeout(in.ctx, in.cfg.OpTimeout)
}

// newSession grants a lease and wraps it in a session, as pkg/util/etcd.go:78 does through
// concurrency.NewSession. The explicit Grant lets the tool time it.
func (in *Instance) newSession(ttl int, purpose string) (*msess, error) {
	ctx, cancel := in.opCtx()
	t := time.Now()
	resp, err := in.cli.Grant(ctx, int64(ttl))
	cancel()
	in.m.Op("lease_grant", t, err)
	if err != nil {
		return nil, err
	}
	s, err := concurrency.NewSession(in.cli, concurrency.WithLease(resp.ID),
		concurrency.WithContext(in.ctx))
	if err != nil {
		return nil, err
	}
	ms := &msess{s: s, id: resp.ID, ttl: ttl, purpose: purpose}
	octx, ocancel := context.WithCancel(in.ctx)
	ms.cancelObs = ocancel
	ch, err := in.cli.KeepAlive(octx, resp.ID)
	if err == nil {
		go in.observeKeepAlive(ms, ch)
	}
	return ms, nil
}

// observeKeepAlive shares the keepalive stream of the session. The client merges both channels
// into one keepalive loop for the lease, so it adds no traffic.
func (in *Instance) observeKeepAlive(ms *msess, ch <-chan *clientv3.LeaseKeepAliveResponse) {
	last := time.Now()
	expect := time.Duration(ms.ttl) * time.Second / 3
	for range ch {
		now := time.Now()
		gap := now.Sub(last)
		last = now
		in.m.Inc("keepalive_resp", 1)
		if gap > expect+2*time.Second {
			in.m.Inc("keepalive_late", 1)
			in.m.Dist("keepalive_late_gap", gap)
		}
	}
	if !ms.closing.Load() && in.ctx.Err() == nil {
		in.m.Inc("lease_lost", 1)
		in.m.Note("lease lost: instance %d %s lease %x ttl %d", in.idx, ms.purpose, ms.id, ms.ttl)
	}
}

func (ms *msess) done() bool {
	select {
	case <-ms.s.Done():
		return true
	default:
		return false
	}
}

// close revokes the lease, as concurrency.Session.Close does.
func (ms *msess) close(m *Metrics) {
	if ms == nil {
		return
	}
	ms.closing.Store(true)
	ms.cancelObs()
	t := time.Now()
	err := ms.s.Close()
	m.Op("lease_revoke", t, err)
}

// orphan stops the keepalive without a revoke, as a crashed process does.
func (ms *msess) orphan() {
	if ms == nil {
		return
	}
	ms.closing.Store(true)
	ms.cancelObs()
	ms.s.Orphan()
}

func (in *Instance) put(op, key, val string, opts ...clientv3.OpOption) error {
	ctx, cancel := in.opCtx()
	defer cancel()
	t := time.Now()
	_, err := in.cli.Put(ctx, key, val, opts...)
	in.m.Op(op, t, err)
	return err
}

// putRetry copies util.PutKVToEtcd (pkg/ddl/util/util.go:372): a plain Put with retries.
func (in *Instance) putRetry(op string, retry int, key, val string, opts ...clientv3.OpOption) error {
	var err error
	for i := 0; i < retry && in.ctx.Err() == nil; i++ {
		if err = in.put(op, key, val, opts...); err == nil {
			return nil
		}
		time.Sleep(200 * time.Millisecond)
	}
	return err
}

func (in *Instance) serverInfoJSON() string {
	host, port, _ := strings.Cut(in.addr, ":")
	p, _ := strconv.Atoi(port)
	// Field names and typical values of serverinfo.ServerInfo (pkg/domain/serverinfo/info.go).
	v := map[string]any{
		"version": "8.0.11-TiDB-v9.0.0-beta.2", "git_hash": "77d801c00b0d2bf96f42a9cfd06da4e2e64f32b6",
		"ddl_id": in.id, "ip": host, "listening_port": p, "status_port": 10080,
		"lease": "45s", "binlog_status": "Off", "start_timestamp": in.started.Unix(),
		"labels":    map[string]string{"zone": fmt.Sprintf("z%d", in.idx%3), "host": host},
		"server_id": 1000 + in.idx, "deploy_path": "/tidb-deploy/tidb-4000/bin",
		"keyspace_name": "", "assumed": false, "storage_class_interval": true,
		"js_server_id": 0, "exported_status_endpoint": host + ":10080",
	}
	b, _ := json.Marshal(v)
	return string(b)
}

func (in *Instance) topologyJSON() string {
	// serverinfo.TopologyInfo: version, git hash, ip, ports, deploy path, start time, labels.
	host, _, _ := strings.Cut(in.addr, ":")
	v := map[string]any{"version": "v9.0.0-beta.2", "git_hash": "77d801c00b0d",
		"ip": host, "listening_port": 4000, "status_port": 10080,
		"deploy_path": "/tidb-deploy/tidb-4000/bin", "start_timestamp": in.started.Unix(),
		"labels": map[string]string{"zone": fmt.Sprintf("z%d", in.idx%3)}}
	b, _ := json.Marshal(v)
	return string(b)
}

// Start runs the etcd part of a TiDB bootstrap in source order and starts the loops.
func (in *Instance) Start() error {
	in.started = time.Now()
	cli, err := in.sim.client()
	if err != nil {
		return err
	}
	in.cli, in.ownCli = cli, in.cfg.ConnPerInstance
	cfg := in.cfg

	// 1. Server ID (pkg/domain/domain.go:2805-2935): Grant 12h, then a create-if-absent Txn.
	if s, err := in.newSession(cfg.ServerIDTTL, "server_id"); err == nil {
		in.sidSess.Store(s)
		in.claimServerID()
	} else {
		return err
	}
	// 2. Server info (pkg/domain/serverinfo/syncer.go:151,202) and the status claim
	// (pkg/domain/serverinfo/status_endpoint_claim.go:196).
	s, err := in.newSession(cfg.SessionTTL, "server_info")
	if err != nil {
		return err
	}
	in.infoSess.Store(s)
	if err := in.putRetry("serverinfo_put", 3, pathServerInfo+"/"+in.id, in.serverInfoJSON(),
		clientv3.WithLease(s.id)); err != nil {
		return err
	}
	in.claimStatusAddr(s.id)
	// 3. Topology (pkg/domain/serverinfo/syncer.go:444-491).
	ts, err := in.newSession(cfg.TopologyTTL, "topology")
	if err != nil {
		return err
	}
	in.topoSess.Store(ts)
	in.storeTopology()
	// 4. Schema version syncer Init (pkg/ddl/schemaver/syncer.go:229-247).
	in.initGlobalVersion()
	ss, err := in.newSession(cfg.SessionTTL, "schema_ver")
	if err != nil {
		return err
	}
	in.schemaSess.Store(ss)
	in.goLoop(in.watchGlobalVersion)
	if err := in.putRetry("schema_self_put", 3, pathAllSchemaVers+"/"+in.id, "0",
		clientv3.WithLease(ss.id)); err != nil {
		return err
	}
	in.goLoop(in.ackLoop)
	// 5. Server state syncer (pkg/ddl/serverstate/syncer.go:118,128).
	st, err := in.newSession(cfg.SessionTTL, "server_state")
	if err != nil {
		return err
	}
	in.stateSess.Store(st)
	in.goLoop(func() { in.watchKey("global_state", pathGlobalState) })
	// 6. Owner managers (pkg/owner/manager.go:181,283).
	for _, k := range cfg.Owners {
		o := &ownerMgr{in: in, key: k, ttl: cfg.OwnerTTL}
		if k == ownerDDL && cfg.DDLOwnerTTL > 0 {
			o.ttl = cfg.DDLOwnerTTL
		}
		in.owners[k] = o
		o.start()
	}
	if cfg.Observe {
		in.goLoop(in.observeDDLOwner)
	}
	// 7. Periodic loops.
	in.goLoop(in.topologyLoop)
	in.goLoop(in.minTSLoop)
	in.goLoop(in.serverIDLoop)
	in.goLoop(in.sessionGuard)
	in.sim.mu.Lock()
	in.sim.insts[in.idx] = in
	in.sim.mu.Unlock()
	return nil
}

func (in *Instance) goLoop(f func()) {
	in.wg.Add(1)
	go func() { defer in.wg.Done(); f() }()
}

func (in *Instance) sleep(d time.Duration) bool {
	select {
	case <-in.loopCtx.Done():
		return false
	case <-time.After(d):
		return true
	}
}

// claimServerID copies proposeServerID and the Txn of pkg/domain/domain.go:2862-2866.
func (in *Instance) claimServerID() {
	s := in.sidSess.Load()
	for i := 0; i < 5 && in.ctx.Err() == nil; i++ {
		sid := 1 + in.rng.Intn(1<<22)
		key := fmt.Sprintf("%s/%d", pathServerID, sid)
		ctx, cancel := in.opCtx()
		t := time.Now()
		resp, err := in.cli.Txn(ctx).
			If(clientv3.Compare(clientv3.CreateRevision(key), "=", 0)).
			Then(clientv3.OpPut(key, in.id, clientv3.WithLease(s.id))).Commit()
		cancel()
		if err == nil && !resp.Succeeded {
			err = errCmpFailed
		}
		in.m.Op("serverid_claim_txn", t, err)
		if err == nil {
			return
		}
	}
}

// claimStatusAddr copies statusEndpointClaim.tryCreate: create-if-absent with Else(Get), then a
// value and ModRevision check to reattach when the same ID already holds the key.
func (in *Instance) claimStatusAddr(lease clientv3.LeaseID) {
	host, _, _ := strings.Cut(in.addr, ":")
	key := pathStatusAddr + "/" + host + ":10080"
	ctx, cancel := in.opCtx()
	defer cancel()
	t := time.Now()
	resp, err := in.cli.Txn(ctx).
		If(clientv3.Compare(clientv3.CreateRevision(key), "=", 0)).
		Then(clientv3.OpPut(key, in.id, clientv3.WithLease(lease))).
		Else(clientv3.OpGet(key)).Commit()
	if err == nil && !resp.Succeeded {
		err = errCmpFailed
	}
	in.m.Op("status_claim_txn", t, err)
	if err != errCmpFailed {
		return
	}
	rr := resp.Responses[0].GetResponseRange()
	if rr == nil || len(rr.Kvs) != 1 {
		in.m.Inc("status_claim_else_get_empty", 1)
		return
	}
	kv := rr.Kvs[0]
	if string(kv.Value) != in.id {
		in.m.Inc("status_claim_conflict", 1)
		return
	}
	t = time.Now()
	resp, err = in.cli.Txn(ctx).
		If(clientv3.Compare(clientv3.Value(key), "=", in.id),
			clientv3.Compare(clientv3.ModRevision(key), "=", kv.ModRevision)).
		Then(clientv3.OpPut(key, in.id, clientv3.WithLease(lease))).
		Else(clientv3.OpGet(key)).Commit()
	if err == nil && !resp.Succeeded {
		err = errCmpFailed
	}
	in.m.Op("status_reattach_txn", t, err)
}

// storeTopology copies StoreTopologyInfo and updateTopologyAliveness
// (pkg/domain/serverinfo/syncer.go:458-491): the info key has no lease, the ttl key has one.
func (in *Instance) storeTopology() {
	base := pathTopology + "/" + in.addr
	in.putRetry("topology_info_put", 3, base+"/info", in.topologyJSON())
	if ts := in.topoSess.Load(); ts != nil {
		in.putRetry("topology_ttl_put", 3, base+"/ttl", strconv.FormatInt(time.Now().UnixNano(), 10),
			clientv3.WithLease(ts.id))
	}
}

func (in *Instance) initGlobalVersion() {
	ctx, cancel := in.opCtx()
	defer cancel()
	t := time.Now()
	resp, err := in.cli.Txn(ctx).
		If(clientv3.Compare(clientv3.CreateRevision(pathGlobalVer), "=", 0)).
		Then(clientv3.OpPut(pathGlobalVer, "0")).Commit()
	if err == nil && !resp.Succeeded {
		err = errCmpFailed
	}
	in.m.Op("global_ver_init_txn", t, err)
}

func (in *Instance) topologyLoop() {
	// The first refresh comes one period after start, at a random phase across instances.
	if !in.sleep(time.Duration(in.rng.Int63n(int64(in.cfg.TopologyRefresh)))) {
		return
	}
	for {
		in.storeTopology()
		if !in.sleep(in.cfg.TopologyRefresh) {
			return
		}
	}
}

// minTSLoop copies ServerInfoSyncLoop (pkg/domain/serverinfo/syncer.go:405), which stores the
// min start TS under the server info lease (pkg/domain/infosync/info.go:700).
func (in *Instance) minTSLoop() {
	if !in.sleep(time.Duration(in.rng.Int63n(int64(in.cfg.MinTSInterval)))) {
		return
	}
	for {
		if s := in.infoSess.Load(); s != nil {
			ts := uint64(time.Now().UnixMilli()) << 18
			in.put("minstartts_put", pathMinStartTS+"/"+in.id, strconv.FormatUint(ts, 10),
				clientv3.WithLease(s.id))
		}
		if !in.sleep(in.cfg.MinTSInterval) {
			return
		}
	}
}

// serverIDLoop copies refreshServerIDTTL (pkg/domain/domain.go:2948,2978).
func (in *Instance) serverIDLoop() {
	if !in.sleep(time.Duration(in.rng.Int63n(int64(in.cfg.ServerIDRefresh)))) {
		return
	}
	for {
		if s := in.sidSess.Load(); s != nil {
			in.put("serverid_refresh_put", fmt.Sprintf("%s/%d", pathServerID, 1000+in.idx), in.id,
				clientv3.WithLease(s.id))
		}
		if !in.sleep(in.cfg.ServerIDRefresh) {
			return
		}
	}
}

// sessionGuard restarts a session whose lease is gone, as the TiDB syncers do on Done().
func (in *Instance) sessionGuard() {
	for in.sleep(500 * time.Millisecond) {
		if s := in.infoSess.Load(); s != nil && s.done() {
			in.m.Inc("session_restart", 1)
			if ns, err := in.newSession(in.cfg.SessionTTL, "server_info"); err == nil {
				in.infoSess.Store(ns)
				in.putRetry("serverinfo_put", 3, pathServerInfo+"/"+in.id, in.serverInfoJSON(),
					clientv3.WithLease(ns.id))
			}
		}
		if s := in.topoSess.Load(); s != nil && s.done() {
			in.m.Inc("session_restart", 1)
			if ns, err := in.newSession(in.cfg.TopologyTTL, "topology"); err == nil {
				in.topoSess.Store(ns)
				in.storeTopology()
			}
		}
		if s := in.schemaSess.Load(); s != nil && s.done() {
			in.m.Inc("session_restart", 1)
			if ns, err := in.newSession(in.cfg.SessionTTL, "schema_ver"); err == nil {
				in.schemaSess.Store(ns)
				in.putRetry("schema_self_put", 3, pathAllSchemaVers+"/"+in.id,
					strconv.FormatInt(in.lastVer.Load(), 10), clientv3.WithLease(ns.id))
			}
		}
	}
}

// watchKey copies util.Watcher (pkg/ddl/util/watcher.go:57,73): watch one key, rewatch on close.
func (in *Instance) watchKey(name, key string) {
	for in.loopCtx.Err() == nil {
		wch := in.cli.Watch(in.loopCtx, key)
		for resp := range wch {
			if err := resp.Err(); err != nil {
				in.m.Inc("watch_err_"+name, 1)
			}
		}
		if in.loopCtx.Err() == nil {
			in.m.Inc("rewatch_"+name, 1)
			in.sleep(100 * time.Millisecond)
		}
	}
}

// watchGlobalVersion copies the SyncLoop case on GlobalVersionCh
// (pkg/infoschema/issyncer/syncer.go:322). Each PUT event triggers a reload and then an ack.
func (in *Instance) watchGlobalVersion() {
	for in.loopCtx.Err() == nil {
		wch := in.cli.Watch(in.loopCtx, pathGlobalVer)
		for resp := range wch {
			if err := resp.Err(); err != nil {
				in.m.Inc("watch_err_global_ver", 1)
				continue
			}
			now := time.Now()
			for _, ev := range resp.Events {
				if ev.Type != mvccpb.PUT {
					continue
				}
				ver, err := strconv.ParseInt(string(ev.Kv.Value), 10, 64)
				if err != nil || ver == 0 {
					continue
				}
				if v, ok := in.sim.issued.Load(ver); ok {
					in.m.Dist("global_watch_lag", now.Sub(v.(issue).at))
				}
				last := in.lastVer.Load()
				switch {
				case last != 0 && ver > last+1:
					in.m.Inc("global_watch_missed_versions", ver-last-1)
					in.m.Note("instance %d saw version %d after %d", in.idx, ver, last)
				case ver <= last:
					in.m.Inc("global_watch_out_of_order", 1)
				}
				if ver > last {
					in.lastVer.Store(ver)
				}
				select {
				case in.ackQ <- ver:
				default:
					in.m.Inc("ack_queue_full", 1)
				}
			}
		}
		if in.loopCtx.Err() == nil {
			in.m.Inc("rewatch_global_ver", 1)
		}
	}
}

// ackLoop reports the loaded version. With MDL, UpdateSelfVersion writes the job key with
// PutKVToEtcdMono (pkg/ddl/schemaver/syncer.go:305-323, pkg/ddl/util/util.go:323). Without MDL
// it writes the leased self key.
func (in *Instance) ackLoop() {
	for {
		select {
		case <-in.loopCtx.Done():
			return
		case ver := <-in.ackQ:
			if in.cfg.SyncMode == "poll" {
				if s := in.schemaSess.Load(); s != nil {
					in.putRetry("schema_self_put", 3, pathAllSchemaVers+"/"+in.id,
						strconv.FormatInt(ver, 10), clientv3.WithLease(s.id))
				}
				continue
			}
			v, ok := in.sim.issued.Load(ver)
			if !ok {
				continue
			}
			key := fmt.Sprintf("%s/%d/%s", pathSchemaByJob, v.(issue).job, in.id)
			in.putMono(key, strconv.FormatInt(ver, 10))
		}
	}
}

// putMono copies PutKVToEtcdMono: Get, then a ModRevision-guarded Put, three tries.
func (in *Instance) putMono(key, val string) {
	for i := 0; i < 3 && in.ctx.Err() == nil; i++ {
		ctx, cancel := in.opCtx()
		t := time.Now()
		resp, err := in.cli.Get(ctx, key)
		in.m.Op("mdl_self_get", t, err)
		if err != nil {
			cancel()
			time.Sleep(200 * time.Millisecond)
			continue
		}
		prev := int64(0)
		if len(resp.Kvs) > 0 {
			prev = resp.Kvs[0].ModRevision
		}
		t = time.Now()
		tr, err := in.cli.Txn(ctx).
			If(clientv3.Compare(clientv3.ModRevision(key), "=", prev)).
			Then(clientv3.OpPut(key, val)).Commit()
		cancel()
		if err == nil && !tr.Succeeded {
			err = errCmpFailed
		}
		in.m.Op("mdl_self_cas", t, err)
		if err == nil {
			return
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// observeDDLOwner follows the DDL election with concurrency.Election.Observe.
func (in *Instance) observeDDLOwner() {
	for in.loopCtx.Err() == nil {
		s := in.infoSess.Load()
		if s == nil {
			in.sleep(100 * time.Millisecond)
			continue
		}
		e := concurrency.NewElection(s.s, ownerDDL)
		for resp := range e.Observe(in.loopCtx) {
			if len(resp.Kvs) == 0 {
				continue
			}
			id, _ := splitOwnerValue(resp.Kvs[0].Value)
			in.obsMu.Lock()
			changed := id != in.obsOwner
			if changed {
				in.obsOwner, in.obsAt = id, time.Now()
			}
			in.obsMu.Unlock()
			if changed {
				in.sim.notifyObs()
			}
		}
		if in.loopCtx.Err() == nil {
			in.m.Inc("observe_restart", 1)
			in.sleep(100 * time.Millisecond)
		}
	}
}

func (in *Instance) observed() (string, time.Time) {
	in.obsMu.Lock()
	defer in.obsMu.Unlock()
	return in.obsOwner, in.obsAt
}

func splitOwnerValue(v []byte) (string, byte) {
	parts := bytes.SplitN(v, []byte("_"), 2)
	if len(parts) == 2 && len(parts[1]) > 0 {
		return string(parts[0]), parts[1][0]
	}
	return string(parts[0]), 0
}

// Stop shuts the instance down. graceful=true copies a TiDB close: delete the keys and revoke
// the leases. graceful=false copies a crash: the keepalives stop and the leases expire.
func (in *Instance) Stop(graceful bool) {
	in.sim.mu.Lock()
	delete(in.sim.insts, in.idx)
	in.sim.mu.Unlock()
	for _, o := range in.owners {
		o.stopLoop()
	}
	in.loopCancel()
	in.wg.Wait()
	if graceful {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		for _, k := range []string{pathServerInfo + "/" + in.id, pathAllSchemaVers + "/" + in.id} {
			t := time.Now()
			_, err := in.cli.Delete(ctx, k)
			in.m.Op("leave_delete", t, err)
		}
		t := time.Now()
		_, err := in.cli.Delete(ctx, pathTopology+"/"+in.addr, clientv3.WithPrefix())
		in.m.Op("leave_delete", t, err)
		cancel()
		for _, o := range in.owners {
			o.sess.Load().close(in.m)
		}
		for _, p := range []*atomic.Pointer[msess]{&in.infoSess, &in.topoSess, &in.schemaSess,
			&in.stateSess, &in.sidSess} {
			p.Load().close(in.m)
		}
	} else {
		in.crashed.Store(true)
		for _, o := range in.owners {
			o.sess.Load().orphan()
		}
		for _, p := range []*atomic.Pointer[msess]{&in.infoSess, &in.topoSess, &in.schemaSess,
			&in.stateSess, &in.sidSess} {
			p.Load().orphan()
		}
	}
	in.cancel()
	if in.ownCli {
		in.cli.Close()
	}
}

// ownerMgr copies pkg/owner/manager.go ownerManager: campaignLoop and campaignAndWatch.
type ownerMgr struct {
	in      *Instance
	key     string
	ttl     int
	sess    atomic.Pointer[msess]
	elec    atomic.Pointer[concurrency.Election]
	isOwner atomic.Bool
	cancel  context.CancelFunc
	done    chan struct{}
	mu      sync.Mutex
}

func (o *ownerMgr) start() {
	ctx, cancel := context.WithCancel(o.in.ctx)
	o.mu.Lock()
	o.cancel = cancel
	o.done = make(chan struct{})
	done := o.done
	o.mu.Unlock()
	go func() {
		defer close(done)
		o.loop(ctx)
	}()
}

func (o *ownerMgr) stopLoop() {
	o.mu.Lock()
	cancel, done := o.cancel, o.done
	o.mu.Unlock()
	if cancel != nil {
		cancel()
		<-done
	}
}

func (o *ownerMgr) loop(ctx context.Context) {
	in := o.in
	for ctx.Err() == nil {
		s := o.sess.Load()
		if s == nil || s.done() {
			if s != nil {
				in.m.Inc("owner_session_refresh", 1)
			}
			ns, err := in.newSession(o.ttl, "owner")
			if err != nil {
				time.Sleep(200 * time.Millisecond) // newSessionRetryInterval, pkg/util/etcd.go:35
				continue
			}
			o.sess.Store(ns)
			s = ns
		}
		if err := o.campaignAndWatch(ctx, s); err != nil && ctx.Err() == nil {
			if err == rpctypes.ErrLeaseNotFound {
				o.sess.Store(nil)
			}
			in.m.Inc("campaign_err_"+classify(err), 1)
			time.Sleep(50 * time.Millisecond)
		}
	}
}

func (o *ownerMgr) campaignAndWatch(ctx context.Context, s *msess) error {
	in := o.in
	elec := concurrency.NewElection(s.s, o.key)
	t := time.Now()
	if err := elec.Campaign(ctx, in.id); err != nil {
		return err
	}
	if o.key == ownerDDL {
		in.m.Dist("ddl_campaign_wait", time.Since(t))
	}
	ownerKey, rev, modRev, err := o.getOwnerInfo(ctx)
	if err != nil {
		return err
	}
	o.elec.Store(elec)
	o.isOwner.Store(true)
	if o.key == ownerDDL {
		at := time.Now()
		if in.cfg.SetOpOnOwner {
			o.setOwnerOp(ctx, ownerKey, modRev, s.id)
		}
		in.sim.setOwner(o, true, at)
	}
	err = o.watchOwner(ctx, s, ownerKey, rev)
	o.isOwner.Store(false)
	o.elec.Store(nil)
	if o.key == ownerDDL {
		in.sim.setOwner(o, false, time.Time{})
	}
	return err
}

// getOwnerInfo copies pkg/owner/manager.go:468: the first-created key under the prefix.
func (o *ownerMgr) getOwnerInfo(ctx context.Context) (string, int64, int64, error) {
	cctx, cancel := context.WithTimeout(ctx, o.in.cfg.OpTimeout)
	defer cancel()
	t := time.Now()
	resp, err := o.in.cli.Get(cctx, o.key, clientv3.WithFirstCreate()...)
	o.in.m.Op("owner_get_first_create", t, err)
	if err != nil {
		return "", 0, 0, err
	}
	if len(resp.Kvs) == 0 {
		return "", 0, 0, concurrency.ErrElectionNoLeader
	}
	id, _ := splitOwnerValue(resp.Kvs[0].Value)
	if id != o.in.id {
		o.in.m.Inc("owner_info_not_match", 1)
		return "", 0, 0, fmt.Errorf("ownerInfoNotMatch")
	}
	return string(resp.Kvs[0].Key), resp.Header.Revision, resp.Kvs[0].ModRevision, nil
}

// setOwnerOp copies SetOwnerOpValue (pkg/owner/manager.go:560-597): a ModRevision-guarded Put
// that keeps the session lease.
func (o *ownerMgr) setOwnerOp(ctx context.Context, key string, modRev int64, lease clientv3.LeaseID) {
	cctx, cancel := context.WithTimeout(ctx, o.in.cfg.OpTimeout)
	defer cancel()
	t := time.Now()
	resp, err := o.in.cli.Txn(cctx).
		If(clientv3.Compare(clientv3.ModRevision(key), "=", modRev)).
		Then(clientv3.OpPut(key, o.in.id+"_\x01", clientv3.WithLease(lease))).Commit()
	if err == nil && !resp.Succeeded {
		err = errCmpFailed
	}
	if ctx.Err() == nil {
		o.in.m.Op("owner_set_op_cas", t, err)
	}
}

// watchOwner copies pkg/owner/manager.go:621: watch the owner key from the read revision + 1
// until a DELETE, the end of the session, or the end of the context.
func (o *ownerMgr) watchOwner(ctx context.Context, s *msess, key string, rev int64) error {
	wctx, cancel := context.WithCancel(ctx)
	defer cancel()
	wch := o.in.cli.Watch(wctx, key, clientv3.WithRev(rev+1))
	for {
		select {
		case resp, ok := <-wch:
			if !ok {
				return fmt.Errorf("watcher is closed")
			}
			if resp.Canceled {
				return fmt.Errorf("watch canceled: %v", resp.Err())
			}
			for _, ev := range resp.Events {
				if ev.Type == mvccpb.DELETE {
					return nil
				}
			}
		case <-s.s.Done():
			return nil
		case <-ctx.Done():
			return nil
		}
	}
}
