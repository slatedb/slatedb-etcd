package compat

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"
)

// largeClient opens a client that sends and receives up to 64 MiB, so the server decides each
// size limit.
func largeClient(t *testing.T, endpoints []string) *clientv3.Client {
	t.Helper()
	c, err := clientv3.New(clientv3.Config{
		Endpoints: endpoints, DialTimeout: 3 * time.Second, Logger: zap.NewNop(),
		MaxCallSendMsgSize: 64 << 20, MaxCallRecvMsgSize: 64 << 20,
	})
	require.NoError(t, err)
	t.Cleanup(func() { c.Close() })
	return c
}

func puts(n int) []clientv3.Op {
	ops := make([]clientv3.Op, n)
	for i := range ops {
		ops[i] = clientv3.OpPut(fmt.Sprintf("txn-%d", i), "v")
	}
	return ops
}

// TestRaisedRequestLimits compares raised --max-request-bytes and --max-txn-ops with etcd, and
// writes a value near the raised limit through each member of a three-member cluster. The value
// is larger than the default Raft entry and peer frame sizes.
func TestRaisedRequestLimits(t *testing.T) {
	const limit, ops = 10 << 20, 200
	flags := []string{"--max-request-bytes", fmt.Sprint(limit), "--max-txn-ops", fmt.Sprint(ops)}
	cluster := newCluster(t, flags...)
	actual := largeClient(t, []string{cluster.addresses[cluster.leader()-1]})
	expected := largeClient(t, metricsReference(t, flags...).Endpoints())
	check := func(name string, op clientv3.Op) { sameError(t, actual, expected, name, op) }
	check("put_below_proposal_limit", clientv3.OpPut("k", value(limit-64)))
	check("put_over_proposal_limit", clientv3.OpPut("k", value(limit-8)))
	check("put_over_message_limit", clientv3.OpPut("k", value(limit+600*1024)))
	check("txn_at_op_limit", clientv3.OpTxn(nil, puts(ops), nil))
	check("txn_over_op_limit", clientv3.OpTxn(nil, puts(ops+1), nil))
	check("txn_over_op_limit_in_failure", clientv3.OpTxn(nil, nil, puts(ops+1)))

	// Each member takes a large write, a follower by forwarding it, and every member applies it.
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	members := make([]*clientv3.Client, len(cluster.addresses))
	for i, endpoint := range cluster.addresses {
		members[i] = largeClient(t, []string{endpoint})
	}
	for id, member := range members {
		key := fmt.Sprintf("large-%d", id)
		_, err := member.Put(ctx, key, value(limit-64*1024))
		require.NoError(t, err, "member %d", id+1)
		for reader, readerClient := range members {
			require.Eventually(t, func() bool {
				got, err := readerClient.Get(ctx, key, clientv3.WithSerializable())
				return err == nil && len(got.Kvs) == 1 && len(got.Kvs[0].Value) == limit-64*1024
			}, 20*time.Second, 100*time.Millisecond, "%s on member %d", key, reader+1)
		}
	}
}
