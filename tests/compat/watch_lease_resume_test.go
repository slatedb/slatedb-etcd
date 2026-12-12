package compat

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
)

// A client resumes at the revision after the last complete response. Splitting the deletes
// of one lease across responses would lose keys on that handoff.
func TestWatchResumeAfterLeaseRevoke(t *testing.T) {
	cluster := newCluster(t)
	leader := cluster.leader() - 1
	member := func(i int) *clientv3.Client {
		return client(t, []string{cluster.addresses[i]})
	}
	ref := reference(t)
	want := watchLeaseHistory(t, ref, ref)
	got := watchLeaseHistory(t, member(leader), member((leader+1)%3))
	require.Equal(t, want, got)
}

func watchLeaseHistory(t *testing.T, writer, reader *clientv3.Client) []*mvccpb.Event {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	const prefix = "resume/"
	const lease = 801
	_, err := pb.NewLeaseClient(writer.ActiveConnection()).LeaseGrant(ctx,
		&pb.LeaseGrantRequest{ID: lease, TTL: 60})
	require.NoError(t, err)
	put := func(key string) clientv3.Op {
		return clientv3.OpPut(prefix+key, "old-"+key, clientv3.WithLease(lease))
	}
	seed, err := writer.Txn(ctx).Then(put("b"), put("keep"), put("a")).Commit()
	require.NoError(t, err)
	start := seed.Header.Revision + 1
	liveCtx, stop := context.WithCancel(ctx)
	defer stop()
	live := writer.Watch(liveCtx, prefix, clientv3.WithPrefix(), clientv3.WithRev(start),
		clientv3.WithPrevKV(), clientv3.WithCreatedNotify())
	receive := func(stream clientv3.WatchChan) clientv3.WatchResponse {
		t.Helper()
		select {
		case response, ok := <-stream:
			require.True(t, ok, "watch ended before the next response")
			return response
		case <-ctx.Done():
			t.Fatal(ctx.Err())
			return clientv3.WatchResponse{}
		}
	}
	require.True(t, receive(live).Created)
	// Detach one key and update a second key on the same lease.
	update, err := writer.Txn(ctx).Then(clientv3.OpPut(prefix+"keep", "detached"),
		clientv3.OpPut(prefix+"b", "new-b", clientv3.WithIgnoreLease())).Commit()
	require.NoError(t, err)
	require.Equal(t, start, update.Header.Revision)
	changes := receive(live)
	require.NoError(t, changes.Err())
	require.Len(t, changes.Events, 2)
	revoke, err := writer.Revoke(ctx, lease)
	require.NoError(t, err)
	deleted := receive(live)
	require.NoError(t, deleted.Err())
	require.Len(t, deleted.Events, 2)
	values := map[string]string{}
	for _, e := range deleted.Events {
		require.Equal(t, mvccpb.DELETE, e.Type)
		require.Equal(t, revoke.Header.Revision, e.Kv.ModRevision)
		require.NotNil(t, e.PrevKv)
		require.Equal(t, e.Kv.Key, e.PrevKv.Key)
		require.Equal(t, int64(lease), e.PrevKv.Lease)
		values[string(e.Kv.Key)] = string(e.PrevKv.Value)
	}
	require.Equal(t, map[string]string{prefix + "a": "old-a", prefix + "b": "new-b"}, values)
	stop()

	// Both writes happen while the client is offline. The marker detects extra events.
	created, err := writer.Put(ctx, prefix+"a", "again")
	require.NoError(t, err)
	marker, err := writer.Put(ctx, prefix+"end", "done")
	require.NoError(t, err)
	kept, err := reader.Get(ctx, prefix+"keep")
	require.NoError(t, err)
	require.Len(t, kept.Kvs, 1)
	require.Equal(t, "detached", string(kept.Kvs[0].Value))
	require.Zero(t, kept.Kvs[0].Lease)

	replay := func(from int64, n int) []*mvccpb.Event {
		t.Helper()
		return collectWatch(t, reader, prefix, n, clientv3.WithRev(from),
			clientv3.WithPrefix(), clientv3.WithPrevKV())
	}
	resumed := replay(revoke.Header.Revision+1, 2)
	require.Equal(t, prefix+"a", string(resumed[0].Kv.Key))
	require.Equal(t, created.Header.Revision, resumed[0].Kv.CreateRevision)
	require.Equal(t, int64(1), resumed[0].Kv.Version)
	require.Nil(t, resumed[0].PrevKv)
	require.Equal(t, marker.Header.Revision, resumed[1].Kv.ModRevision)
	require.Equal(t, prefix+"end", string(resumed[1].Kv.Key))
	history := replay(start, 6)
	for i, e := range append(changes.Events, deleted.Events...) {
		require.Equal(t, (*mvccpb.Event)(e), history[i])
	}
	require.Equal(t, resumed, history[4:])

	_, err = writer.Compact(ctx, revoke.Header.Revision, clientv3.WithCompactPhysical())
	require.NoError(t, err)
	// A watch checks the local compaction point. Fence the reader first.
	_, err = reader.Get(ctx, prefix+"end")
	require.NoError(t, err)
	stale := receive(reader.Watch(ctx, prefix, clientv3.WithPrefix(), clientv3.WithRev(start)))
	require.ErrorIs(t, stale.Err(), rpctypes.ErrCompacted)
	require.Equal(t, revoke.Header.Revision, stale.CompactRevision)
	// A watch can still start exactly at the compact revision. Previous values
	// from older revisions may have gone, so check the delete records themselves.
	boundary := replay(revoke.Header.Revision, 4)
	for i, e := range deleted.Events {
		require.Equal(t, mvccpb.DELETE, boundary[i].Type)
		require.Equal(t, e.Kv, boundary[i].Kv)
	}
	require.Equal(t, resumed, boundary[2:])
	require.Equal(t, resumed, replay(revoke.Header.Revision+1, 2))
	return history
}
