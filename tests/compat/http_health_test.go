package compat

import (
	"context"
	"io"
	"net"
	"net/http"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	clientv3 "go.etcd.io/etcd/client/v3"
)

// httpReply is the part of an HTTP health reply that must match etcd.
type httpReply struct {
	Code        int
	ContentType string
	Allow       string
	Body        string
}

// getHTTP sends `method` to `base`+`path`. A transport error fails the test.
func getHTTP(t *testing.T, method, base, path string) httpReply {
	t.Helper()
	if !strings.Contains(base, "://") {
		base = "http://" + base
	}
	request, err := http.NewRequest(method, base+path, nil)
	require.NoError(t, err)
	resp, err := (&http.Client{Timeout: 15 * time.Second}).Do(request)
	require.NoError(t, err, path)
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	return httpReply{Code: resp.StatusCode, ContentType: resp.Header.Get("Content-Type"),
		Allow: resp.Header.Get("Allow"), Body: normalizeHealth(string(body))}
}

// normalizeHealth drops the error text of a failed read, which names each server's own error, and
// sorts the check lines, which etcd writes in map order.
func normalizeHealth(body string) string {
	if before, _, ok := strings.Cut(body, "RANGE ERROR:"); ok {
		return before + "RANGE ERROR:<error>"
	}
	lines := strings.Split(body, "\n")
	for i, line := range lines {
		if before, _, ok := strings.Cut(line, " failed: "); ok && !strings.Contains(line, "alarm activated") &&
			!strings.Contains(line, "learner") {
			lines[i] = before + " failed: <error>"
		}
	}
	sort.Strings(lines)
	return strings.Join(lines, "\n")
}

// healthTarget is one member of a reference or service cluster.
type healthTarget struct {
	name     string
	endpoint string
	api      *clientv3.Client
	stop     func(id int)
}

// referenceProcesses starts `size` members of the pinned etcd binary and returns their client URLs.
// Each member gets `options`.
func referenceProcesses(t *testing.T, size int, options ...string) ([]string, func(id int)) {
	t.Helper()
	dir := t.TempDir()
	binary := filepath.Join(dir, "etcd")
	output, err := exec.Command("go", "build", "-mod=readonly", "-o", binary, "./cmd/reference-etcd").CombinedOutput()
	require.NoError(t, err, string(output))
	var apis, peers, initial []string
	for i := 0; i < size; i++ {
		apis = append(apis, "http://"+address(t))
		peers = append(peers, "http://"+address(t))
		initial = append(initial, "ref"+string(rune('1'+i))+"="+peers[i])
	}
	processes := map[int]*exec.Cmd{}
	stop := func(id int) {
		if cmd := processes[id]; cmd != nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
			delete(processes, id)
		}
	}
	t.Cleanup(func() {
		for id := range processes {
			stop(id)
		}
	})
	for i := 0; i < size; i++ {
		args := []string{"--data-dir", filepath.Join(dir, "data"+string(rune('1'+i))), "--name", "ref" + string(rune('1'+i)),
			"--listen-client-urls", apis[i], "--advertise-client-urls", apis[i], "--listen-peer-urls", peers[i],
			"--initial-advertise-peer-urls", peers[i], "--initial-cluster", strings.Join(initial, ","),
			"--log-level", "error"}
		args = append(args, options...)
		cmd := exec.Command(binary, args...)
		require.NoError(t, cmd.Start())
		processes[i+1] = cmd
	}
	cli := client(t, apis[:1])
	require.Eventually(t, func() bool {
		ctx, cancel := context.WithTimeout(context.Background(), 250*time.Millisecond)
		defer cancel()
		result, err := cli.Status(ctx, apis[0])
		return err == nil && result.Leader != 0
	}, 20*time.Second, 50*time.Millisecond)
	return apis, stop
}

// requireSameHTTP checks that every target answers each path like the first target.
func requireSameHTTP(t *testing.T, targets []healthTarget, method string, paths ...string) {
	t.Helper()
	for _, path := range paths {
		want := getHTTP(t, method, targets[0].endpoint, path)
		for _, target := range targets[1:] {
			got := getHTTP(t, method, target.endpoint, path)
			if want.Code == http.StatusNotFound {
				// Go's mux and axum write different 404 bodies.
				require.Equal(t, want.Code, got.Code, "%s %s on %s", method, path, target.name)
				continue
			}
			require.Equal(t, want, got, "%s %s on %s", method, path, target.name)
		}
	}
}

// waitHTTP waits until the reply of every target to `path` contains `body`.
func waitHTTP(t *testing.T, targets []healthTarget, path, body string) {
	t.Helper()
	for _, target := range targets {
		require.Eventually(t, func() bool {
			return strings.Contains(getHTTP(t, http.MethodGet, target.endpoint, path).Body, body)
		}, 30*time.Second, 100*time.Millisecond, "%s on %s", path, target.name)
	}
}

func setAlarm(t *testing.T, api *clientv3.Client, action pb.AlarmRequest_AlarmAction, alarm pb.AlarmType) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	status, err := api.Status(ctx, api.Endpoints()[0])
	require.NoError(t, err)
	_, err = pb.NewMaintenanceClient(api.ActiveConnection()).Alarm(ctx,
		&pb.AlarmRequest{Action: action, MemberID: status.Header.MemberId, Alarm: alarm})
	require.NoError(t, err)
}

// TestHTTPHealthEndpoints compares /health, /livez, /readyz, and /version of a three-member
// reference etcd and the service: healthy, with alarms, and without quorum.
func TestHTTPHealthEndpoints(t *testing.T) {
	refs, stopRef := referenceProcesses(t, 3)
	c := newCluster(t)
	targets := []healthTarget{
		{name: "etcd", endpoint: refs[0], api: client(t, refs[:1]), stop: stopRef},
		{name: "slatedb-etcd", endpoint: c.addresses[0], api: client(t, c.addresses[:1]), stop: c.stop},
	}
	healthy := []string{"/health", "/health?serializable=true", "/health?exclude=NOSPACE", "/livez",
		"/livez?verbose", "/livez/serializable_read", "/readyz", "/readyz?verbose",
		"/readyz?verbose&exclude=linearizable_read&exclude=missing", "/readyz/linearizable_read?verbose",
		"/readyz/non_learner", "/readyz/data_corruption"}
	requireSameHTTP(t, targets, http.MethodGet, healthy...)
	require.Equal(t, `{"health":"true","reason":""}`, getHTTP(t, http.MethodGet, refs[0], "/health").Body)
	requireSameHTTP(t, targets, http.MethodPost, "/health", "/livez", "/readyz")
	requireSameHTTP(t, targets, http.MethodGet, "/health/", "/readyz/missing")

	for _, target := range targets {
		setAlarm(t, target.api, pb.AlarmRequest_ACTIVATE, pb.AlarmType_NOSPACE)
	}
	waitHTTP(t, targets, "/health", `{"health":"false","reason":"ALARM NOSPACE"}`)
	requireSameHTTP(t, targets, http.MethodGet, "/health", "/health?exclude=NOSPACE",
		"/health?exclude=CORRUPT", "/health?serializable=true", "/readyz?verbose")
	for _, target := range targets {
		setAlarm(t, target.api, pb.AlarmRequest_ACTIVATE, pb.AlarmType_CORRUPT)
	}
	waitHTTP(t, targets, "/readyz/data_corruption", "[-]data_corruption failed: alarm activated: CORRUPT")
	requireSameHTTP(t, targets, http.MethodGet, "/health?exclude=NOSPACE", "/health?exclude=NOSPACE&exclude=CORRUPT",
		"/readyz", "/readyz?exclude=data_corruption", "/livez")
	for _, target := range targets {
		setAlarm(t, target.api, pb.AlarmRequest_DEACTIVATE, pb.AlarmType_NOSPACE)
		setAlarm(t, target.api, pb.AlarmRequest_DEACTIVATE, pb.AlarmType_CORRUPT)
	}
	waitHTTP(t, targets, "/health", `{"health":"true","reason":""}`)

	// Stop two members. The remaining one loses its leader and the linearizable checks fail.
	for _, target := range targets {
		target.stop(2)
		target.stop(3)
	}
	waitHTTP(t, targets, "/health", `{"health":"false","reason":"RAFT NO LEADER"}`)
	requireSameHTTP(t, targets, http.MethodGet, "/health", "/health?serializable=true", "/livez?verbose",
		"/readyz", "/readyz/linearizable_read", "/readyz?verbose&exclude=linearizable_read")
}

// TestHTTPHealthMetricsListener checks that --listen-metrics-urls serves the health endpoints,
// but not /version, like etcd.
func TestHTTPHealthMetricsListener(t *testing.T) {
	refMetrics, metrics := "http://"+address(t), "http://"+address(t)
	refs, _ := referenceProcesses(t, 1, "--listen-metrics-urls", refMetrics)
	newClusterSize(t, 1, "--listen-metrics-urls", metrics)
	targets := []healthTarget{{name: "etcd", endpoint: refMetrics}, {name: "slatedb-etcd", endpoint: metrics}}
	requireSameHTTP(t, targets, http.MethodGet, "/health", "/livez", "/readyz?verbose", "/version")
	require.Equal(t, http.StatusNotFound, getHTTP(t, http.MethodGet, refMetrics, "/version").Code)
	require.Equal(t, http.StatusOK, getHTTP(t, http.MethodGet, refs[0], "/version").Code)
}

// TestVersionEndpoint compares /version of the client listener with etcd.
func TestVersionEndpoint(t *testing.T) {
	refs, _ := referenceProcesses(t, 1)
	c := newClusterSize(t, 1)
	targets := []healthTarget{{name: "etcd", endpoint: refs[0]}, {name: "slatedb-etcd", endpoint: c.addresses[0]}}
	// etcd reports storage 3.5.0 until it raises the storage version shortly after it starts.
	// Compare the settled reply.
	settled := `{"etcdserver":"3.6.5","etcdcluster":"3.6.0","storage":"3.6.0"}`
	// Eventually polls in another goroutine, so the poll reports a transport error as not yet
	// settled instead of failing the test there.
	base := refs[0]
	if !strings.Contains(base, "://") {
		base = "http://" + base
	}
	require.Eventually(t, func() bool {
		resp, err := (&http.Client{Timeout: 5 * time.Second}).Get(base + "/version")
		if err != nil {
			return false
		}
		defer resp.Body.Close()
		body, err := io.ReadAll(resp.Body)
		return err == nil && string(body) == settled
	}, 30*time.Second, 50*time.Millisecond)
	requireSameHTTP(t, targets, http.MethodGet, "/version")
	requireSameHTTP(t, targets, http.MethodPost, "/version")
}

// TestHTTPReadyzLearner checks that a learner fails /readyz/non_learner from its start, also
// before it knows its membership, and passes once promoted.
func TestHTTPReadyzLearner(t *testing.T) {
	c := newClusterSize(t, 1, "--max-learners", "1")
	api := client(t, c.addresses)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	endpoint := address(t)
	added, err := api.MemberAddAsLearner(ctx, []string{"http://" + endpoint})
	require.NoError(t, err)
	startLearner(t, c, "learner", endpoint, added)
	// From its first answer until it serves reads, the learner is never ready.
	learner := client(t, []string{endpoint})
	for deadline := time.Now().Add(20 * time.Second); ; {
		require.True(t, time.Now().Before(deadline), "the learner did not catch up")
		if !isListening(endpoint) {
			time.Sleep(10 * time.Millisecond)
			continue
		}
		reply := getHTTP(t, http.MethodGet, endpoint, "/readyz/non_learner")
		require.Equal(t, http.StatusServiceUnavailable, reply.Code)
		require.Contains(t, reply.Body, "[-]non_learner failed: not supported for learner")
		attempt, cancelRead := context.WithTimeout(ctx, time.Second)
		_, err := learner.Get(attempt, "k")
		cancelRead()
		if err == nil {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	require.Eventually(t, func() bool {
		_, err := api.MemberPromote(ctx, added.Member.ID)
		return err == nil
	}, 20*time.Second, 200*time.Millisecond)
	waitHTTP(t, []healthTarget{{name: "promoted", endpoint: endpoint}}, "/readyz/non_learner", "ok")
	require.Equal(t, http.StatusOK, getHTTP(t, http.MethodGet, endpoint, "/readyz").Code)
}

func isListening(endpoint string) bool {
	conn, err := net.DialTimeout("tcp", endpoint, 100*time.Millisecond)
	if err == nil {
		conn.Close()
	}
	return err == nil
}
