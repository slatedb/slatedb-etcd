//go:build s3

package compat

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	clientv3 "go.etcd.io/etcd/client/v3"
)

// s3Proxy forwards the S3 requests of one member to the shared store. A test can arm one fault
// on the requests of that member.
type s3Proxy struct {
	mu      sync.Mutex
	mode    string
	entered chan struct{}
	release chan struct{}
	target  *url.URL
	url     string
}

func (p *s3Proxy) arm(mode string) (<-chan struct{}, chan struct{}) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.mode = mode
	p.entered, p.release = make(chan struct{}, 1), make(chan struct{})
	return p.entered, p.release
}

func (p *s3Proxy) clear() { p.mu.Lock(); p.mode = ""; p.mu.Unlock() }

func (p *s3Proxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	p.mu.Lock()
	mode, entered, release := p.mode, p.entered, p.release
	// "get" fails every read, and "get-sst" fails only SST reads. The other modes act on SST
	// uploads.
	sst := strings.HasSuffix(r.URL.Path, ".sst")
	matched := r.Method == "PUT" && sst
	switch mode {
	case "get":
		matched = r.Method == "GET"
	case "get-sst":
		matched = r.Method == "GET" && sst
	}
	if matched && (mode == "pause" || mode == "lost-reply") {
		p.mode = ""
	}
	p.mu.Unlock()
	signal := func() {
		select {
		case entered <- struct{}{}:
		default:
		}
	}
	// A lost reply signals only after the store accepted the upload.
	if matched && mode != "" && mode != "lost-reply" {
		signal()
		switch mode {
		case "pause":
			select {
			case <-release:
			case <-r.Context().Done():
				return
			}
		case "put", "get", "get-sst":
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusServiceUnavailable)
			fmt.Fprint(w, "<Error><Code>ServiceUnavailable</Code></Error>")
			return
		}
	}
	request := r.Clone(r.Context())
	request.RequestURI = ""
	request.URL.Scheme, request.URL.Host = p.target.Scheme, p.target.Host
	response, err := http.DefaultTransport.RoundTrip(request)
	if err != nil {
		http.Error(w, "backend unavailable", 502)
		return
	}
	defer response.Body.Close()
	if matched && mode == "lost-reply" && response.StatusCode/100 == 2 {
		io.Copy(io.Discard, response.Body)
		signal()
		w.Header().Set("Content-Type", "application/xml")
		w.WriteHeader(503)
		fmt.Fprint(w, "<Error><Code>ServiceUnavailable</Code></Error>")
		return
	}
	for key, values := range response.Header {
		w.Header()[key] = values
	}
	w.WriteHeader(response.StatusCode)
	io.Copy(w, response.Body)
}

func waitS3Fault(t *testing.T, entered <-chan struct{}) {
	t.Helper()
	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		t.Fatal("S3 fault was not reached")
	}
}

func TestS3Recovery(t *testing.T) {
	endpoint, bucket := os.Getenv("SLATEDB_S3_TEST_ENDPOINT"), os.Getenv("SLATEDB_S3_TEST_BUCKET")
	require.NotEmpty(t, endpoint, "run scripts/check-s3.py")
	require.NotEmpty(t, bucket)
	target, err := url.Parse(endpoint)
	require.NoError(t, err)
	// Each member reaches the shared store through its own proxy, so a fault hits one member. The
	// leader writes the shared SSTs, and every member reads them.
	proxies := map[int]*s3Proxy{}
	for id := 1; id <= 3; id++ {
		proxies[id] = &s3Proxy{target: target}
		server := httptest.NewServer(proxies[id])
		defer server.Close()
		proxies[id].url = server.URL
	}
	// The proxies fail SST reads, so members read SSTs from the store and not from a disk cache.
	c := newClusterConfigured(t, 3, func(c *cluster) {
		// A cut-off member needs a log truncation to get a snapshot. See truncateLog.
		c.snapshotEvery = 10
		prefix := "compat/" + filepath.Base(c.root)
		c.memberStore = func(id int) []string { return storeFlags(proxies[id].url, bucket, prefix) }
	}, "--snapshot-min-bytes", "0", "--state-disk-cache-bytes", "0")
	check := func() {
		t.Helper()
		for _, address := range c.addresses {
			result := mustCall(t, client(t, []string{address}), clientv3.OpGet("anchor")).(*pb.RangeResponse)
			require.Len(t, result.Kvs, 1)
			require.Equal(t, "acknowledged", string(result.Kvs[0].Value))
		}
	}
	// write commits through the leader and reads the key on a follower.
	write := func(leader, follower int, key, value string) {
		t.Helper()
		mustCall(t, client(t, []string{c.addresses[leader-1]}), clientv3.OpPut(key, value))
		mustCall(t, client(t, []string{c.addresses[follower-1]}), clientv3.OpGet(key))
	}
	leader := c.leader()
	write(leader, leader%3+1, "anchor", "acknowledged")
	t.Run("delayed-upload-keeps-raft-active", func(t *testing.T) {
		leader := c.leader()
		// More than one `--snapshot-every` interval of writes makes a log truncation due.
		for i := 0; i < 20; i++ {
			write(leader, leader%3+1, "setup", fmt.Sprint(i))
		}
		before, err := c.http(leader, "/status", nil)
		require.NoError(t, err)
		entered, release := proxies[leader].arm("pause")
		// A failed check must not leave the upload paused for the next subtests.
		resume := sync.OnceFunc(func() { close(release) })
		defer resume()
		done := make(chan error, 1)
		go func() { _, err := c.http(leader, "/checkpoint", map[string]any{}); done <- err }()
		waitS3Fault(t, entered)
		write(leader, leader%3+1, "during-upload", "committed")
		current, err := c.http(leader, "/status", nil)
		require.NoError(t, err)
		require.Equal(t, before["term"], current["term"])
		require.Equal(t, "Leader", current["role"])
		// The base cannot pass a pending upload, so the log is not truncated through it. A truncation
		// for an earlier upload can still end here.
		require.LessOrEqual(t, current["snapshot_index"], before["applied_index"])
		require.LessOrEqual(t, current["snapshot_index"], current["shared_state"].(map[string]any)["base_applied_index"])
		resume()
		require.NoError(t, <-done)
		// After the upload, the base passes the writes, and the log truncates through them.
		require.Eventually(t, func() bool {
			state, err := c.http(leader, "/status", nil)
			return err == nil && state["snapshot_index"].(float64) >= before["applied_index"].(float64)
		}, 10*time.Second, 50*time.Millisecond, "the leader did not truncate its log after the upload")
		check()
	})
	t.Run("lost-upload-response", func(t *testing.T) {
		leader := c.leader()
		write(leader, leader%3+1, "lost-reply", "committed")
		entered, _ := proxies[leader].arm("lost-reply")
		go c.http(leader, "/checkpoint", map[string]any{})
		waitS3Fault(t, entered)
		c.stop(leader)
		c.start(leader)
		c.waitReady()
		check()
		result := mustCall(t, client(t, []string{c.addresses[leader-1]}),
			clientv3.OpGet("lost-reply", clientv3.WithSerializable())).(*pb.RangeResponse)
		require.Len(t, result.Kvs, 1)
		require.Equal(t, "committed", string(result.Kvs[0].Value))
	})
	t.Run("upload-outage-crash-and-recovery", func(t *testing.T) {
		leader := c.leader()
		write(leader, leader%3+1, "outage", "committed")
		before, err := c.http(leader, "/status", nil)
		require.NoError(t, err)
		entered, _ := proxies[leader].arm("put")
		done := make(chan error, 1)
		go func() { _, err := c.http(leader, "/checkpoint", map[string]any{}); done <- err }()
		waitS3Fault(t, entered)
		write(leader, leader%3+1, "before-crash", "committed")
		current, err := c.http(leader, "/status", nil)
		require.NoError(t, err)
		require.LessOrEqual(t, current["snapshot_index"], before["applied_index"])
		require.LessOrEqual(t, current["snapshot_index"], current["shared_state"].(map[string]any)["base_applied_index"])
		c.stop(leader)
		<-done
		proxies[leader].clear()
		next := c.leader()
		mustCall(t, client(t, []string{c.addresses[next-1]}), clientv3.OpPut("during-outage", "committed"))
		c.start(leader)
		c.waitReady()
		check()
		result := mustCall(t, client(t, []string{c.addresses[leader-1]}),
			clientv3.OpGet("during-outage")).(*pb.RangeResponse)
		require.Len(t, result.Kvs, 1)
		require.Equal(t, "committed", string(result.Kvs[0].Value))
		result = mustCall(t, client(t, []string{c.addresses[leader-1]}),
			clientv3.OpGet("before-crash")).(*pb.RangeResponse)
		require.Len(t, result.Kvs, 1)
	})
	t.Run("read-outage-at-restart", func(t *testing.T) {
		follower := c.leader()%3 + 1
		c.stop(follower)
		entered, _ := proxies[follower].arm("get")
		c.start(follower)
		waitS3Fault(t, entered)
		// A failed recovery read must not create an empty replacement state.
		c.stop(follower)
		proxies[follower].clear()
		c.start(follower)
		c.waitReady()
		check()
	})
	t.Run("read-outage-during-snapshot-install", func(t *testing.T) {
		leader := c.leader()
		follower := leader%3 + 1
		c.waitReports(leader)
		c.cutOff(follower, true)
		stale, err := c.http(follower, "/status", nil)
		require.NoError(t, err)
		api := client(t, []string{c.addresses[leader-1]})
		for i := 0; i < 20; i++ {
			mustCall(t, api, clientv3.OpPut("bulk", fmt.Sprint(i)))
		}
		c.truncateLog(leader, stale["applied_index"].(float64))
		// The follower cannot open the checkpoint that the snapshot names. It must keep its state
		// and take the snapshot again after the outage.
		entered, _ := proxies[follower].arm("get-sst")
		c.cutOff(follower, false)
		waitS3Fault(t, entered)
		require.Never(t, func() bool {
			state, err := c.http(follower, "/status", nil)
			return err != nil || state["applied_index"] != stale["applied_index"] ||
				state["installed_snapshots"] != stale["installed_snapshots"]
		}, time.Second, 50*time.Millisecond, "the follower changed its state during the outage")
		proxies[follower].clear()
		require.Eventually(t, func() bool {
			state, err := c.http(follower, "/status", nil)
			return err == nil &&
				state["installed_snapshots"].(float64) > stale["installed_snapshots"].(float64)
		}, 15*time.Second, 50*time.Millisecond)
		result := mustCall(t, client(t, []string{c.addresses[follower-1]}),
			clientv3.OpGet("bulk", clientv3.WithSerializable())).(*pb.RangeResponse)
		require.Len(t, result.Kvs, 1)
		require.Equal(t, "19", string(result.Kvs[0].Value))
		check()
	})
	t.Run("full-restart", func(t *testing.T) {
		for id := 1; id <= 3; id++ {
			c.stop(id)
		}
		for id := 1; id <= 3; id++ {
			c.start(id)
		}
		c.waitReady()
		check()
	})
}
