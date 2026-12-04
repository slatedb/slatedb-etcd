package compat

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/client/v3/snapshot"
	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// processMemory returns the current and peak resident set size of a process in bytes. It reads
// /proc, so callers check memory on Linux only.
func processMemory(t *testing.T, pid int) (rss, peak int64) {
	file, err := os.Open(fmt.Sprintf("/proc/%d/status", pid))
	require.NoError(t, err)
	defer file.Close()
	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		fields := strings.Fields(scanner.Text())
		if len(fields) < 2 {
			continue
		}
		kib, _ := strconv.ParseInt(fields[1], 10, 64)
		switch fields[0] {
		case "VmRSS:":
			rss = kib * 1024
		case "VmHWM:":
			peak = kib * 1024
		}
	}
	require.NoError(t, scanner.Err())
	return rss, peak
}

// putRetrying writes a key and retries the admission rejections of a busy member.
func putRetrying(ctx context.Context, api *clientv3.Client, key, value string) (*clientv3.PutResponse, error) {
	for {
		response, err := api.Put(ctx, key, value)
		if !errors.Is(err, rpctypes.ErrTooManyRequests) {
			return response, err
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// defragmentRetrying runs Defragment until it succeeds, at most 10 times. On a busy host the
// compaction of a large state can outlast the server's wait, and the server then returns
// Unavailable. A retry submits a new compaction of the whole state.
func defragmentRetrying(ctx context.Context, api *clientv3.Client, endpoint string) error {
	var err error
	for attempt := 0; attempt < 10; attempt++ {
		_, err = api.Defragment(ctx, endpoint)
		if status.Code(err) != codes.Unavailable {
			return err
		}
		time.Sleep(time.Second)
	}
	return fmt.Errorf("Defragment kept failing: %w", err)
}

// TestNativeSnapshotStreamsLargeState saves more than the former 64 MiB limit through the
// etcdctl save path while writes continue, then restores it and writes.
// SLATEDB_SNAPSHOT_TEST_MIB sets the state size. TestFailpointSharedRestore stops such a restore.
func TestNativeSnapshotStreamsLargeState(t *testing.T) {
	mib := 80
	if value := os.Getenv("SLATEDB_SNAPSHOT_TEST_MIB"); value != "" {
		var err error
		mib, err = strconv.Atoi(value)
		require.NoError(t, err)
	}
	source := newClusterSize(t, 1)
	api := client(t, source.addresses)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Minute)
	defer cancel()
	random := rand.New(rand.NewSource(1))
	value := make([]byte, 1024*1024)
	var last []byte
	for i := 0; i < mib; i++ {
		random.Read(value)
		_, err := putRetrying(ctx, api, fmt.Sprintf("large/%06d", i), string(value))
		require.NoError(t, err)
		last = append(last[:0], value...)
	}
	pid := source.processes[1].Process.Pid

	// An interrupted stream releases its checkpoint and does not block a later save.
	interrupted, stop := context.WithCancel(ctx)
	stream, err := api.Snapshot(interrupted)
	require.NoError(t, err)
	_, err = io.ReadFull(stream, make([]byte, 1024*1024))
	require.NoError(t, err)
	stop()
	stream.Close()

	// Flush the loaded rows first. The save would otherwise also pay for that memtable flush.
	// On a busy host the checkpoint can outlast its wait and return 503; it is retryable.
	for attempt := 0; attempt < 10; attempt++ {
		_, err = source.http(1, "/checkpoint", map[string]any{})
		if err == nil || !strings.HasPrefix(err.Error(), "HTTP 503") || ctx.Err() != nil {
			break
		}
		time.Sleep(time.Second)
	}
	require.NoError(t, err)
	// Compact them too. Background compactions of the loaded rows hold their SST upload buffers in
	// memory, about 100 MiB on S3, and would count against the save (#157). Defragment returns
	// after the data is one sorted run, so no compaction runs during the save.
	require.NoError(t, defragmentRetrying(ctx, api, source.addresses[0]))
	save := func(name string) (string, time.Duration) {
		file := filepath.Join(t.TempDir(), name)
		started := time.Now()
		_, err := snapshot.SaveWithVersion(ctx, zap.NewNop(), clientv3.Config{Endpoints: source.addresses[:1]}, file)
		require.NoError(t, err)
		return file, time.Since(started)
	}

	linux := runtime.GOOS == "linux"
	var baseline int64
	if linux {
		baseline, _ = processMemory(t, pid)
		require.NoError(t, os.WriteFile(fmt.Sprintf("/proc/%d/clear_refs", pid), []byte("5"), 0))
	}
	file, elapsed := save("idle.snapshot")
	info, err := os.Stat(file)
	require.NoError(t, err)
	t.Logf("saved %d MiB in %s", info.Size()>>20, elapsed)
	require.Greater(t, info.Size(), int64(mib)<<20)
	if linux {
		_, peak := processMemory(t, pid)
		t.Logf("server RSS %d MiB before, peak %d MiB during the save", baseline>>20, peak>>20)
		require.Less(t, peak-baseline, int64(64)<<20)
	}

	// Writes do not wait for a save. Pause a save after its first MiB: a Put completes
	// meanwhile, and the image, pinned at an earlier boundary, excludes it.
	paused, err := api.Snapshot(ctx)
	require.NoError(t, err)
	file = filepath.Join(t.TempDir(), "concurrent.snapshot")
	out, err := os.Create(file)
	require.NoError(t, err)
	_, err = io.CopyN(out, paused, 1024*1024)
	require.NoError(t, err)
	putCtx, putCancel := context.WithTimeout(ctx, 30*time.Second)
	during, err := putRetrying(putCtx, api, "concurrent/during", "during save")
	putCancel()
	require.NoError(t, err)
	_, err = io.Copy(out, paused)
	require.NoError(t, err)
	require.NoError(t, paused.Close())
	require.NoError(t, out.Close())

	started := time.Now()
	restored := newClusterConfigured(t, 1, func(c *cluster) { c.readyTimeout = 10 * time.Minute },
		"--restore-snapshot", file)
	t.Logf("restored %d MiB and elected a leader in %s", info.Size()>>20, time.Since(started))
	if linux {
		_, restorePeak := processMemory(t, restored.processes[1].Process.Pid)
		t.Logf("restored member peak RSS %d MiB", restorePeak>>20)
	}
	check := client(t, restored.addresses)
	result, err := check.Get(ctx, fmt.Sprintf("large/%06d", mib-1))
	require.NoError(t, err)
	require.Equal(t, last, result.Kvs[0].Value)
	boundary := result.Header.Revision
	count, err := check.Get(ctx, "large/", clientv3.WithPrefix(), clientv3.WithCountOnly())
	require.NoError(t, err)
	require.Equal(t, int64(mib), count.Count)
	require.Greater(t, during.Header.Revision, boundary)
	result, err = check.Get(ctx, "concurrent/during")
	require.NoError(t, err)
	require.Empty(t, result.Kvs)
	after, err := putRetrying(ctx, check, "after/restore", "value")
	require.NoError(t, err)
	require.Equal(t, boundary+1, after.Header.Revision)
}
