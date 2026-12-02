package compat

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	clientv3 "go.etcd.io/etcd/client/v3"
)

// TestMixedPeerProtocols runs member 1 on this build and members 2 and 3 on an older build
// (SLATEDB_ETCD_MIXED_BINARY), as during a rolling upgrade. The older members have no Flow peer
// stream, so member 1 must fall back to Exchange on its links. Writes through each member reach
// every member, across a leader change.
func TestMixedPeerProtocols(t *testing.T) {
	older := os.Getenv("SLATEDB_ETCD_MIXED_BINARY")
	if older == "" {
		t.Skip("set SLATEDB_ETCD_MIXED_BINARY to an older build")
	}
	c := newClusterConfigured(t, 3, func(c *cluster) {
		c.memberBinary = func(id int, binary string) string {
			if id == 1 {
				return binary
			}
			return older
		}
	})
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	check := func(round int) {
		members := make([]*clientv3.Client, len(c.addresses))
		for i, endpoint := range c.addresses {
			members[i] = client(t, []string{endpoint})
		}
		for i, member := range members {
			key := fmt.Sprintf("mixed-%d-%d", round, i)
			_, err := member.Put(ctx, key, "v")
			require.NoError(t, err, "member %d", i+1)
			for j, reader := range members {
				require.Eventually(t, func() bool {
					attempt, cancel := context.WithTimeout(ctx, time.Second)
					defer cancel()
					got, err := reader.Get(attempt, key)
					return err == nil && len(got.Kvs) == 1
				}, 20*time.Second, 100*time.Millisecond, "%s on member %d", key, j+1)
			}
		}
	}
	check(0)
	// Stop the leader. A survivor of the other build, or of this one, leads and commits a write;
	// the old leader takes it after its restart.
	leader := c.leader()
	c.stop(leader)
	survivor := 0
	require.Eventually(t, func() bool {
		for id := range c.processes {
			if s, err := c.http(id, "/status", nil); err == nil && s["role"] == "Leader" {
				survivor = id
				return true
			}
		}
		return false
	}, 20*time.Second, 50*time.Millisecond, "no survivor became leader")
	require.NotEqual(t, leader, survivor)
	_, err := client(t, []string{c.addresses[survivor-1]}).Put(ctx, "mixed-failover", "v")
	require.NoError(t, err)
	c.start(leader)
	restarted := client(t, []string{c.addresses[leader-1]})
	require.Eventually(t, func() bool {
		attempt, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		got, err := restarted.Get(attempt, "mixed-failover", clientv3.WithSerializable())
		return err == nil && len(got.Kvs) == 1
	}, 30*time.Second, 100*time.Millisecond, "the restarted leader did not apply the write")
	c.waitReady()
	check(1)
}
