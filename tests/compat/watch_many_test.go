package compat

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	clientv3 "go.etcd.io/etcd/client/v3"
)

// One stream holds 5,000 watchers. etcd has no per-stream watcher limit.
func TestWatchManyWatchersOnOneStream(t *testing.T) {
	c := newCluster(t)
	for name, api := range map[string]*clientv3.Client{
		"service": client(t, c.addresses), "etcd": reference(t),
	} {
		t.Run(name, func(t *testing.T) { checkManyWatchers(t, api) })
	}
}

func checkManyWatchers(t *testing.T, api *clientv3.Client) {
	const watchers = 5000
	const prefix = "many-watchers/"
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	stream, err := pb.NewWatchClient(api.ActiveConnection()).Watch(ctx)
	require.NoError(t, err)
	// Read while sending, so neither side waits on flow control.
	responses := make(chan *pb.WatchResponse, 2*watchers)
	// The reader owns Recv. It publishes the status that ends the stream.
	ended := make(chan error, 1)
	go func() {
		defer close(responses)
		for {
			response, err := stream.Recv()
			if err != nil {
				ended <- err
				return
			}
			responses <- response
		}
	}()
	recv := func() *pb.WatchResponse {
		t.Helper()
		select {
		case response, ok := <-responses:
			if !ok {
				t.Fatalf("watch stream ended: %v", <-ended)
			}
			return response
		case <-ctx.Done():
			t.Fatal("no watch response")
			return nil
		}
	}
	send := func(r *pb.WatchRequest) {
		t.Helper()
		if err := stream.Send(r); err != nil {
			// Send returns io.EOF when the stream ended; the reader gets the status.
			for range responses {
			}
			t.Fatalf("send: %v; stream status: %v", err, <-ended)
		}
	}
	key := func(id int64) string { return fmt.Sprintf("%s%d", prefix, id) }
	// Even IDs watch the prefix. Odd IDs watch their own key. The client pipelines every
	// create, as etcd allows.
	for id := int64(1); id <= watchers; id++ {
		create := &pb.WatchCreateRequest{Key: []byte(key(id)), WatchId: id}
		if id%2 == 0 {
			create.Key, create.RangeEnd = []byte(prefix), []byte(clientv3.GetPrefixRangeEnd(prefix))
		}
		send(&pb.WatchRequest{RequestUnion: &pb.WatchRequest_CreateRequest{CreateRequest: create}})
	}
	for id := int64(1); id <= watchers; id++ {
		created := recv()
		require.True(t, created.Created, "response %d: %v", id, created)
		require.False(t, created.Canceled, "watcher %d: %s", id, created.CancelReason)
		require.Equal(t, id, created.WatchId)
	}
	// One put reaches every prefix watcher and the watcher of its key, each once. Its 4 KiB value
	// makes the responses exceed the service's byte budget for one batch, so delivery resumes.
	put, err := api.Put(ctx, key(1), strings.Repeat("v", 4096))
	require.NoError(t, err)
	got := map[int64]int{}
	for range watchers/2 + 1 {
		response := recv()
		require.Len(t, response.Events, 1, "watcher %d", response.WatchId)
		require.Equal(t, put.Header.Revision, response.Events[0].Kv.ModRevision)
		got[response.WatchId]++
	}
	require.Len(t, got, watchers/2+1)
	require.Equal(t, 1, got[1])
	for id := int64(2); id <= watchers; id += 2 {
		require.Equal(t, 1, got[id], "watcher %d", id)
	}
	// Cancel every prefix watcher, pipelined too.
	for id := int64(2); id <= watchers; id += 2 {
		send(&pb.WatchRequest{RequestUnion: &pb.WatchRequest_CancelRequest{
			CancelRequest: &pb.WatchCancelRequest{WatchId: id}}})
	}
	for id := int64(2); id <= watchers; id += 2 {
		canceled := recv()
		require.True(t, canceled.Canceled, "response for %d: %v", id, canceled)
		require.Equal(t, id, canceled.WatchId)
	}
	// No watcher remains on the prefix or on an even key, so only the last put is delivered.
	_, err = api.Put(ctx, key(2), "nobody")
	require.NoError(t, err)
	last, err := api.Put(ctx, key(watchers-1), "last")
	require.NoError(t, err)
	response := recv()
	require.Equal(t, int64(watchers-1), response.WatchId)
	require.Len(t, response.Events, 1)
	require.Equal(t, last.Header.Revision, response.Events[0].Kv.ModRevision)
	require.NoError(t, stream.CloseSend())
}

// A client that closes its request side keeps receiving the events of its watches.
func TestWatchEventsAfterCloseSend(t *testing.T) {
	c := newCluster(t)
	for name, api := range map[string]*clientv3.Client{
		"service": client(t, c.addresses), "etcd": reference(t),
	} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			stream, err := pb.NewWatchClient(api.ActiveConnection()).Watch(ctx)
			require.NoError(t, err)
			require.NoError(t, stream.Send(&pb.WatchRequest{RequestUnion: &pb.WatchRequest_CreateRequest{
				CreateRequest: &pb.WatchCreateRequest{Key: []byte("half-close"), WatchId: 1}}}))
			require.NoError(t, stream.CloseSend())
			created, err := stream.Recv()
			require.NoError(t, err)
			require.True(t, created.Created)
			put, err := api.Put(ctx, "half-close", "v")
			require.NoError(t, err)
			event, err := stream.Recv()
			require.NoError(t, err)
			require.Len(t, event.Events, 1)
			require.Equal(t, put.Header.Revision, event.Events[0].Kv.ModRevision)
		})
	}
}
