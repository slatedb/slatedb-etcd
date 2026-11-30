package compat

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	clientv3 "go.etcd.io/etcd/client/v3"
)

// Three voters with `--max-learners 3` take three learners and refuse a fourth. Each learner
// serves linearizable reads and Watch of writes made through the leader. etcd learners serve only
// serializable reads.
func TestLearnersServeLinearizableReadsAndWatch(t *testing.T) {
	const learners = 3
	c := newClusterSize(t, 3, "--max-learners", fmt.Sprint(learners))
	api := client(t, c.addresses)
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	_, err := api.Put(ctx, "replica", "v0")
	require.NoError(t, err)

	var endpoints []string
	for i := 0; i < learners; i++ {
		endpoint := address(t)
		var added *clientv3.MemberAddResponse
		// A membership change waits for the previous one to apply.
		require.Eventually(t, func() bool {
			added, err = api.MemberAddAsLearner(ctx, []string{"http://" + endpoint})
			return err == nil
		}, 10*time.Second, 100*time.Millisecond, "learner %d: %v", i, err)
		startLearner(t, c, fmt.Sprintf("learner-%d", i), endpoint, added)
		endpoints = append(endpoints, endpoint)
	}
	var refused error
	require.Eventually(t, func() bool {
		_, refused = api.MemberAddAsLearner(ctx, []string{"http://" + address(t)})
		return refused != nil && !isRetryableReconfiguration(refused)
	}, 10*time.Second, 100*time.Millisecond)
	require.ErrorContains(t, refused, "too many learner members in cluster")

	for _, endpoint := range endpoints {
		learner := client(t, []string{endpoint})
		status, err := learner.Status(ctx, endpoint)
		require.NoError(t, err)
		require.True(t, status.IsLearner)
		// The learner may still install its snapshot, so the first read can fail.
		require.Eventually(t, func() bool {
			attempt, cancel := context.WithTimeout(ctx, time.Second)
			defer cancel()
			_, err := learner.Get(attempt, "replica")
			return err == nil
		}, 15*time.Second, 100*time.Millisecond, "learner %s does not serve reads", endpoint)
		watch := learner.Watch(ctx, "replica-watch")
		// A linearizable read on the learner sees a write that the leader acknowledged before.
		put, err := api.Put(ctx, "replica", "v-"+endpoint)
		require.NoError(t, err)
		got, err := learner.Get(ctx, "replica")
		require.NoError(t, err)
		require.Len(t, got.Kvs, 1)
		require.Equal(t, "v-"+endpoint, string(got.Kvs[0].Value))
		require.GreaterOrEqual(t, got.Header.Revision, put.Header.Revision)
		_, err = api.Put(ctx, "replica-watch", endpoint)
		require.NoError(t, err)
		select {
		case response := <-watch:
			require.NoError(t, response.Err())
			require.Len(t, response.Events, 1)
			require.Equal(t, endpoint, string(response.Events[0].Kv.Value))
		case <-time.After(10 * time.Second):
			t.Fatalf("learner %s delivered no watch event", endpoint)
		}
	}
}

// isRetryableReconfiguration reports a refusal that only says an earlier change is still
// applying.
func isRetryableReconfiguration(err error) bool {
	return strings.Contains(err.Error(), "reconfiguration is in progress") ||
		strings.Contains(err.Error(), "not enough started members")
}

// startLearner starts the member that `added` describes, with a new directory, and stops it at
// the end of the test.
func startLearner(t *testing.T, c *cluster, name, endpoint string, added *clientv3.MemberAddResponse) {
	t.Helper()
	args := []string{"--id", fmt.Sprint(added.Member.ID), "--listen", endpoint, "--join",
		"--dir", filepath.Join(c.root, name), "--cluster-id", filepath.Base(c.root)}
	args = append(args, c.storeArgs...)
	for _, member := range added.Members {
		args = append(args, "--peer", fmt.Sprintf("%d=%s", member.ID, member.PeerURLs[0]))
	}
	log, err := os.OpenFile(filepath.Join(c.root, name+".log"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0600)
	require.NoError(t, err)
	process := exec.Command(c.binary, args...)
	process.Env = append(os.Environ(), "RUST_LOG=slatedb_etcd=info,slatedb=warn")
	process.Stdout, process.Stderr = log, log
	require.NoError(t, process.Start())
	t.Cleanup(func() {
		process.Process.Kill()
		process.Wait()
		log.Close()
	})
}
