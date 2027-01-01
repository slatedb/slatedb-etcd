package compat

import (
	"context"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	epb "go.etcd.io/etcd/server/v3/etcdserver/api/v3election/v3electionpb"
	lpb "go.etcd.io/etcd/server/v3/etcdserver/api/v3lock/v3lockpb"
	"google.golang.org/grpc/status"
)

// lockRun calls the Lock and Election services of one server and records every result. Two servers
// behave the same when their records are equal.
type lockRun struct {
	t        *testing.T
	ctx      context.Context
	api      *clientv3.Client
	lock     lpb.LockClient
	election epb.ElectionClient
	records  []string
	// leases holds the server-assigned lease IDs, which differ by nature.
	leases []int64
}

func newLockRun(t *testing.T, api *clientv3.Client) *lockRun {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	t.Cleanup(cancel)
	r := &lockRun{t: t, api: api, ctx: ctx}
	r.as(api)
	return r
}

// as sends the later Lock and Election calls with the credentials of `api`.
func (r *lockRun) as(api *clientv3.Client) {
	r.lock = lpb.NewLockClient(api.ActiveConnection())
	r.election = epb.NewElectionClient(api.ActiveConnection())
}

type reply interface {
	GetHeader() *pb.ResponseHeader
	String() string
}

// record adds a result with the code and text of its error. It clears only the cluster ID, member
// ID, and term, and it numbers the lease IDs that the server assigned.
func (r *lockRun) record(step string, response reply, err error) {
	line := fmt.Sprintf("%s: %s %q", step, status.Code(err), status.Convert(err).Message())
	if err == nil && response != nil {
		header := response.GetHeader()
		require.NotNil(r.t, header, step)
		require.NotZero(r.t, header.ClusterId, step)
		require.NotZero(r.t, header.MemberId, step)
		require.NotZero(r.t, header.RaftTerm, step)
		header.ClusterId, header.MemberId, header.RaftTerm = 0, 0, 0
		line += " " + response.String()
	}
	r.note(line)
}

func (r *lockRun) note(line string) {
	for i, id := range r.leases {
		line = strings.ReplaceAll(line, fmt.Sprintf("%x", id), fmt.Sprintf("<lease %d>", i))
		line = strings.ReplaceAll(line, fmt.Sprint(id), fmt.Sprintf("<lease %d>", i))
	}
	r.records = append(r.records, line)
}

// dump records every key, and the number and TTL of the leases.
func (r *lockRun) dump(step string) {
	r.t.Helper()
	all, err := r.api.Get(r.ctx, "", clientv3.WithFromKey())
	require.NoError(r.t, err)
	leases, err := r.api.Leases(r.ctx)
	require.NoError(r.t, err)
	ttls := []int64{}
	for _, lease := range leases.Leases {
		ttl, err := r.api.TimeToLive(r.ctx, lease.ID)
		require.NoError(r.t, err)
		if ttl.GrantedTTL != 600 {
			ttls = append(ttls, ttl.GrantedTTL)
		}
	}
	r.note(fmt.Sprintf("%s: revision %d, keys %v, %d leases, other TTLs %v",
		step, all.Header.Revision, all.Kvs, len(leases.Leases), ttls))
}

func (r *lockRun) grant(ids ...int64) {
	r.t.Helper()
	for _, id := range ids {
		_, err := pb.NewLeaseClient(r.api.ActiveConnection()).LeaseGrant(r.ctx,
			&pb.LeaseGrantRequest{ID: id, TTL: 600})
		require.NoError(r.t, err)
	}
}

func (r *lockRun) revoke(id int64) {
	r.t.Helper()
	_, err := r.api.Revoke(r.ctx, clientv3.LeaseID(id))
	require.NoError(r.t, err)
}

// assigned remembers the lease of `key`, which the server assigned.
func (r *lockRun) assigned(key []byte) {
	r.t.Helper()
	got, err := r.api.Get(r.ctx, string(key))
	require.NoError(r.t, err)
	require.Len(r.t, got.Kvs, 1)
	require.NotZero(r.t, got.Kvs[0].Lease)
	r.leases = append(r.leases, got.Kvs[0].Lease)
}

// waitKeys waits until `count` keys have the prefix `name/`.
func (r *lockRun) waitKeys(name string, count int64) {
	r.t.Helper()
	require.Eventually(r.t, func() bool {
		got, err := r.api.Get(r.ctx, name+"/", clientv3.WithPrefix(), clientv3.WithCountOnly())
		return err == nil && got.Count == count
	}, 10*time.Second, 20*time.Millisecond, "%d keys under %s/", count, name)
}

// pending is a call that waits for another owner.
type pending struct {
	r      *lockRun
	cancel context.CancelFunc
	done   chan func(step string)
}

func (r *lockRun) start(ctx context.Context, call func(context.Context) (reply, error)) *pending {
	ctx, cancel := context.WithCancel(ctx)
	r.t.Cleanup(cancel)
	p := &pending{r: r, cancel: cancel, done: make(chan func(string), 1)}
	go func() {
		response, err := call(ctx)
		p.done <- func(step string) { r.record(step, response, err) }
	}()
	return p
}

func (p *pending) waits() {
	p.r.t.Helper()
	select {
	case record := <-p.done:
		record("ended early")
		p.r.t.Fatal("the call did not wait: ", p.r.records[len(p.r.records)-1])
	case <-time.After(300 * time.Millisecond):
	}
}

func (p *pending) ends(step string) {
	p.r.t.Helper()
	select {
	case record := <-p.done:
		record(step)
	case <-time.After(10 * time.Second):
		p.r.t.Fatal(step, ": the call still waits")
	}
}

func (r *lockRun) lockNow(step, name string, lease int64) []byte {
	response, err := r.lock.Lock(r.ctx, &lpb.LockRequest{Name: []byte(name), Lease: lease})
	if err == nil && lease == 0 {
		r.assigned(response.Key)
	}
	r.record(step, response, err)
	return response.GetKey()
}

// lockLater starts a Lock that waits behind `ahead` keys.
func (r *lockRun) lockLater(ctx context.Context, name string, lease, ahead int64) *pending {
	r.t.Helper()
	p := r.start(ctx, func(ctx context.Context) (reply, error) {
		return r.lock.Lock(ctx, &lpb.LockRequest{Name: []byte(name), Lease: lease})
	})
	r.waitKeys(name, ahead+1)
	p.waits()
	return p
}

func (r *lockRun) unlock(step string, key []byte) {
	response, err := r.lock.Unlock(r.ctx, &lpb.UnlockRequest{Key: key})
	r.record(step, response, err)
}

func (r *lockRun) campaign(step, name string, lease int64, value string) *epb.LeaderKey {
	response, err := r.election.Campaign(r.ctx,
		&epb.CampaignRequest{Name: []byte(name), Lease: lease, Value: []byte(value)})
	if err == nil && lease == 0 {
		r.assigned(response.Leader.Key)
	}
	r.record(step, response, err)
	return response.GetLeader()
}

func (r *lockRun) campaignLater(ctx context.Context, name string, lease int64, value string, ahead int64) *pending {
	r.t.Helper()
	p := r.start(ctx, func(ctx context.Context) (reply, error) {
		return r.election.Campaign(ctx,
			&epb.CampaignRequest{Name: []byte(name), Lease: lease, Value: []byte(value)})
	})
	r.waitKeys(name, ahead+1)
	p.waits()
	return p
}

func (r *lockRun) proclaim(step string, leader *epb.LeaderKey, value string) {
	response, err := r.election.Proclaim(r.ctx,
		&epb.ProclaimRequest{Leader: leader, Value: []byte(value)})
	r.record(step, response, err)
}

func (r *lockRun) resign(step string, leader *epb.LeaderKey) {
	response, err := r.election.Resign(r.ctx, &epb.ResignRequest{Leader: leader})
	r.record(step, response, err)
}

func (r *lockRun) leader(step, name string) {
	response, err := r.election.Leader(r.ctx, &epb.LeaderRequest{Name: []byte(name)})
	r.record(step, response, err)
}

// observe starts an Observe stream. The returned function records its next message or its end.
func (r *lockRun) observe(ctx context.Context, name string) func(step string) {
	r.t.Helper()
	stream, err := r.election.Observe(ctx, &epb.LeaderRequest{Name: []byte(name)})
	require.NoError(r.t, err)
	type message struct {
		response *epb.LeaderResponse
		err      error
	}
	messages := make(chan message, 16)
	go func() {
		for {
			response, err := stream.Recv()
			messages <- message{response, err}
			if err != nil {
				return
			}
		}
	}()
	return func(step string) {
		r.t.Helper()
		select {
		case m := <-messages:
			if m.err == io.EOF {
				r.note(step + ": end of stream")
			} else {
				r.record(step, m.response, m.err)
			}
			// etcd starts the next watch after it sends a leader. A watch that starts after a
			// write has a newer header revision.
			time.Sleep(300 * time.Millisecond)
		case <-time.After(10 * time.Second):
			r.t.Fatal(step, ": no message")
		}
	}
}

// gone waits until the key of a canceled waiter is deleted.
func (r *lockRun) gone(name string, left int64) {
	r.t.Helper()
	r.waitKeys(name, left)
}

func lockScenario(r *lockRun) {
	r.grant(0x10, 0x11, 0x12, 0x13, 0x14, 0x15, 0x16)
	held := r.lockNow("uncontended", "m", 0x10)
	r.lockNow("same lease again", "m", 0x10)
	r.dump("after the same lease twice")

	waiter := r.lockLater(r.ctx, "m", 0x11, 1)
	_, err := r.api.Put(r.ctx, "other", "1")
	require.NoError(r.t, err)
	now, err := r.api.Put(r.ctx, "other", "2")
	require.NoError(r.t, err)
	_, err = r.api.Compact(r.ctx, now.Header.Revision)
	require.NoError(r.t, err)
	waiter.waits()
	r.unlock("unlock", held)
	waiter.ends("contended, released by Unlock after a compaction")
	r.dump("after the handover")

	waiter = r.lockLater(r.ctx, "m", 0x12, 1)
	r.revoke(0x11)
	waiter.ends("contended, released by a lease revoke")

	waiter = r.lockLater(r.ctx, "m", 0x13, 1)
	r.revoke(0x13)
	waiter.waits()
	r.unlock("unlock", []byte("m/12"))
	waiter.ends("the waiter lost its lease")
	r.dump("after the lost lease")

	r.lockNow("first of three", "m", 0x14)
	second := r.lockLater(r.ctx, "m", 0x15, 1)
	canceled := r.lockLater(r.ctx, "m", 0x16, 2)
	again := r.start(r.ctx, func(ctx context.Context) (reply, error) {
		return r.lock.Lock(ctx, &lpb.LockRequest{Name: []byte("m"), Lease: 0x15})
	})
	again.waits()
	canceled.cancel()
	canceled.ends("canceled while it waits")
	r.gone("m", 2)
	r.dump("after the cancel")
	r.unlock("unlock", []byte("m/14"))
	second.ends("second of three")
	again.ends("the same waiter again")

	deadline, cancel := context.WithTimeout(r.ctx, time.Second)
	defer cancel()
	late := r.lockLater(deadline, "m", 0x16, 1)
	late.ends("deadline while it waits")
	r.gone("m", 1)
	r.dump("after the deadline")

	key := r.lockNow("new lease", "n", 0)
	r.dump("after a new lease")
	r.unlock("unlock", key)
	r.unlock("empty key", nil)
	r.unlock("unknown key", []byte("unknown"))
	r.unlock("any key", []byte("other"))
	r.lockNow("unknown lease", "m", 0x999)
	r.lockNow("unknown lease, no owner", "free", 0x999)
	r.lockNow("lease -1", "free", -1)
	r.lockNow("smallest lease", "free", -1<<63)
	r.lockNow("empty name", "", 0x10)
	r.lockNow("binary name", "\xff\x00/", 0x10)
	r.lockNow("large name", strings.Repeat("x", 1700<<10), 0x10)
	r.dump("end")
}

func electionScenario(r *lockRun) {
	r.grant(0x20, 0x21, 0x22, 0x23, 0x24)
	r.leader("no leader", "e")
	observing, stop := context.WithCancel(r.ctx)
	defer stop()
	next := r.observe(observing, "e")
	time.Sleep(300 * time.Millisecond)
	first := r.campaign("campaign", "e", 0x20, "one")
	next("observe the first leader")
	r.campaign("the same value again", "e", 0x20, "one")
	r.campaign("another value", "e", 0x20, "two")
	next("observe the value of a second campaign")
	r.leader("leader", "e")

	waiter := r.campaignLater(r.ctx, "e", 0x21, "x", 1)
	again := r.start(r.ctx, func(ctx context.Context) (reply, error) {
		return r.election.Campaign(ctx,
			&epb.CampaignRequest{Name: []byte("e"), Lease: 0x21, Value: []byte("y")})
	})
	again.waits()
	canceled := r.campaignLater(r.ctx, "e", 0x22, "z", 2)
	canceled.cancel()
	canceled.ends("canceled while it waits")
	r.gone("e", 2)
	r.dump("after the cancel")

	r.proclaim("proclaim", first, "three")
	next("observe a proclaim")
	r.proclaim("missing leader", nil, "v")
	stale := *first
	stale.Rev--
	r.proclaim("not leader", &stale, "v")
	r.proclaim("empty leader", &epb.LeaderKey{}, "v")
	unknown := *first
	unknown.Lease = 0x999
	r.proclaim("unknown lease", &unknown, "v")
	named := *first
	named.Name = []byte("ignored")
	r.proclaim("another name", &named, "four")
	next("observe a proclaim with another name")
	r.resign("resign without leadership", &stale)
	r.resign("resign without a leader", nil)
	r.resign("resign an empty leader", &epb.LeaderKey{})
	r.dump("before the resign")
	r.resign("resign", first)
	waiter.ends("contended campaign")
	again.ends("contended campaign with another value")
	next("observe the next leader")
	r.resign("resign twice", first)
	r.proclaim("proclaim after the resign", first, "v")

	late := r.observe(observing, "e")
	late("observe a present leader")
	lost := r.campaignLater(r.ctx, "e", 0x22, "lost", 1)
	r.revoke(0x22)
	lost.waits()
	third := r.campaignLater(r.ctx, "e", 0x23, "third", 1)
	r.revoke(0x21)
	lost.ends("the waiter lost its lease")
	third.ends("contended, released by a lease revoke")
	next("observe the leader after a revoke")
	late("observe the leader after a revoke, second stream")
	stop()
	next("canceled observe")

	assigned := r.campaign("new lease", "f", 0, "v")
	r.campaign("new lease, empty name", "", 0x24, "")
	withoutLease := *assigned
	withoutLease.Lease = 0
	r.proclaim("proclaim without a lease", &withoutLease, "w")
	r.assigned(assigned.Key)
	r.dump("after a proclaim without a lease")
	r.resign("resign without a lease", &withoutLease)
	r.campaign("unknown lease", "f", 0x999, "v")
	r.campaign("lease -1", "f", -1, "v")
	r.leader("empty name", "")
	r.dump("end")
}

// authScenario runs as root, as a user with one key range, and without a user.
func authScenario(r *lockRun) {
	root := r.api
	for _, step := range []func() error{
		func() error { _, err := root.UserAdd(r.ctx, "root", "root"); return err },
		func() error { _, err := root.RoleAdd(r.ctx, "root"); return err },
		func() error { _, err := root.UserGrantRole(r.ctx, "root", "root"); return err },
		func() error { _, err := root.UserAdd(r.ctx, "alice", "alice"); return err },
		func() error { _, err := root.RoleAdd(r.ctx, "alice"); return err },
		func() error { _, err := root.UserGrantRole(r.ctx, "alice", "alice"); return err },
		func() error {
			_, err := root.RoleGrantPermission(r.ctx, "alice", "mine/", "mine0",
				clientv3.PermissionType(clientv3.PermReadWrite))
			return err
		},
	} {
		require.NoError(r.t, step())
	}
	r.grant(0x10, 0x11, 0x12, 0x13, 0x14)
	r.lockNow("before Auth", "theirs", 0x14)
	_, err := root.AuthEnable(r.ctx)
	require.NoError(r.t, err)
	user := func(name string) *clientv3.Client {
		api, err := clientv3.New(clientv3.Config{Endpoints: root.Endpoints(),
			DialTimeout: 3 * time.Second, Username: name, Password: name})
		require.NoError(r.t, err)
		r.t.Cleanup(func() { api.Close() })
		return api
	}
	anonymous := root
	alice := user("alice")
	r.api = user("root")

	r.as(anonymous)
	r.lockNow("anonymous lock", "mine", 0x10)
	r.unlock("anonymous unlock", []byte("theirs/14"))
	r.campaign("anonymous campaign", "mine", 0x10, "v")
	r.leader("anonymous leader", "mine")
	r.observe(r.ctx, "mine")("anonymous observe")
	r.proclaim("anonymous proclaim", &epb.LeaderKey{Key: []byte("mine/10"), Rev: 1, Lease: 0x10}, "v")
	r.resign("anonymous resign", &epb.LeaderKey{Key: []byte("mine/10"), Rev: 1, Lease: 0x10})
	r.dump("after the anonymous calls")

	r.as(alice)
	r.lockNow("denied lock", "theirs", 0x10)
	r.unlock("denied unlock", []byte("theirs/14"))
	r.campaign("denied campaign", "theirs", 0x10, "v")
	r.leader("denied leader", "theirs")
	r.observe(r.ctx, "theirs")("denied observe")
	held := r.lockNow("lock", "mine", 0x10)
	waiter := r.lockLater(r.ctx, "mine", 0x11, 1)
	canceled := r.lockLater(r.ctx, "mine", 0x12, 2)
	canceled.cancel()
	canceled.ends("canceled lock")
	campaigner := r.campaignLater(r.ctx, "mine", 0x13, "v", 3)
	campaigner.cancel()
	campaigner.ends("canceled campaign")
	// etcd sends the delete of a canceled waiter without a user, so it fails.
	time.Sleep(time.Second)
	r.dump("after the cancels")
	r.unlock("unlock", held)
	waiter.ends("contended lock")
	r.leader("leader", "mine")
	r.observe(r.ctx, "mine")("observe")
	r.dump("end")
}

func TestDifferentialLockElection(t *testing.T) {
	for _, scenario := range []struct {
		name string
		run  func(*lockRun)
	}{{"Lock", lockScenario}, {"Election", electionScenario}, {"Auth", authScenario}} {
		t.Run(scenario.name, func(t *testing.T) {
			expected := newLockRun(t, reference(t))
			scenario.run(expected)
			for _, member := range []string{"leader", "follower"} {
				t.Run(member, func(t *testing.T) {
					c := newCluster(t)
					id := c.leader()
					if member == "follower" {
						id = id%3 + 1
					}
					actual := newLockRun(t, client(t, []string{c.addresses[id-1]}))
					scenario.run(actual)
					require.Equal(t, expected.records, actual.records)
				})
			}
			t.Log(strings.Join(expected.records, "\n"))
		})
	}
}
