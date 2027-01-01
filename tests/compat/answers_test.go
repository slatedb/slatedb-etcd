package compat

import (
	"context"
	"testing"
	"time"

	"github.com/gogo/protobuf/proto"
	"github.com/stretchr/testify/require"
	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc/status"
)

func sameFailure(t *testing.T, call func(*clientv3.Client) error, actual, expected *clientv3.Client) {
	t.Helper()
	a, b := status.Convert(call(actual)), status.Convert(call(expected))
	require.NotZero(t, b.Code())
	require.Equal(t, b.Code(), a.Code(), "service: %v; etcd: %v", a, b)
	require.Equal(t, b.Message(), a.Message())
}

func TestDifferentialAuthenticateErrors(t *testing.T) {
	c := newCluster(t)
	actual, expected := client(t, c.addresses), reference(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	// The client library does not accept an empty password, so use the gRPC method.
	login := func(name, password string) {
		t.Helper()
		sameFailure(t, func(api *clientv3.Client) error {
			_, err := pb.NewAuthClient(api.ActiveConnection()).Authenticate(ctx,
				&pb.AuthenticateRequest{Name: name, Password: password})
			return err
		}, actual, expected)
	}
	login("missing", "x")
	for _, api := range []*clientv3.Client{actual, expected} {
		_, err := api.UserAdd(ctx, "root", "secret")
		require.NoError(t, err)
		_, err = api.UserGrantRole(ctx, "root", "root")
		require.NoError(t, err)
		_, err = api.UserAddWithOptions(ctx, "certificate", "", &clientv3.UserAddOptions{NoPassword: true})
		require.NoError(t, err)
	}
	// The users exist, but authentication is still off.
	login("root", "secret")
	login("root", "wrong")
	for _, api := range []*clientv3.Client{actual, expected} {
		_, err := api.AuthEnable(ctx)
		require.NoError(t, err)
	}
	login("missing", "x")
	login("root", "wrong")
	login("root", "")
	login("certificate", "x")
	login("certificate", "")
}

func TestDifferentialEmptyTxnOperation(t *testing.T) {
	c := newCluster(t)
	actual, expected := client(t, c.addresses), reference(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	empty := []*pb.RequestOp{{}}
	nested := []*pb.RequestOp{{Request: &pb.RequestOp_RequestTxn{RequestTxn: &pb.TxnRequest{Failure: empty}}}}
	for _, request := range []*pb.TxnRequest{{Success: empty}, {Failure: empty}, {Success: nested}} {
		sameFailure(t, func(api *clientv3.Client) error {
			_, err := pb.NewKVClient(api.ActiveConnection()).Txn(ctx, request)
			return err
		}, actual, expected)
	}
}

func TestDifferentialWatchFromNegativeRevision(t *testing.T) {
	c := newCluster(t)
	actual, expected := client(t, c.addresses), reference(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	clients := []*clientv3.Client{actual, expected}
	put := func(value string) {
		t.Helper()
		for _, api := range clients {
			_, err := api.Put(ctx, "k", value)
			require.NoError(t, err)
		}
	}
	// Open a watch from `start`, write, and return the create response and the one after it.
	watch := func(api *clientv3.Client, start int64, value string) []*pb.WatchResponse {
		t.Helper()
		ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		stream, err := pb.NewWatchClient(api.ActiveConnection()).Watch(ctx)
		require.NoError(t, err)
		require.NoError(t, stream.Send(&pb.WatchRequest{RequestUnion: &pb.WatchRequest_CreateRequest{
			CreateRequest: &pb.WatchCreateRequest{Key: []byte("k"), StartRevision: start}}}))
		created, err := stream.Recv()
		require.NoError(t, err)
		// etcd looks for such a watcher every 100 ms. Let it find this one before the write.
		time.Sleep(300 * time.Millisecond)
		_, err = api.Put(ctx, "k", value)
		require.NoError(t, err)
		next, err := stream.Recv()
		require.NoError(t, err, "no response from start %d", start)
		for _, response := range []*pb.WatchResponse{created, next} {
			require.NotNil(t, response.Header)
			response.Header.ClusterId, response.Header.MemberId, response.Header.RaftTerm = 0, 0, 0
		}
		return []*pb.WatchResponse{created, next}
	}
	same := func(start int64, value string) {
		t.Helper()
		a, b := watch(actual, start, value), watch(expected, start, value)
		for i := range a {
			require.True(t, proto.Equal(a[i], b[i]), "start %d, response %d:\nservice: %v\netcd:    %v", start, i, a[i], b[i])
		}
	}
	put("one")
	put("two")
	same(0, "from 0")
	same(-1, "from -1")
	same(-2, "from -2")
	for _, api := range clients {
		_, err := api.Compact(ctx, 3)
		require.NoError(t, err)
	}
	same(0, "compacted, from 0")
	same(-1, "compacted, from -1")
	same(-2, "compacted, from -2")
	same(1, "compacted, from 1")
}

// The ID of a watcher that a compaction canceled stays taken until the client cancels it.
func TestDifferentialWatchIDAfterCompaction(t *testing.T) {
	c := newCluster(t)
	actual, expected := client(t, c.addresses), reference(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	run := func(api *clientv3.Client) []*pb.WatchResponse {
		t.Helper()
		for _, value := range []string{"one", "two", "three"} {
			_, err := api.Put(ctx, "k", value)
			require.NoError(t, err)
		}
		_, err := api.Compact(ctx, 4)
		require.NoError(t, err)
		ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
		defer cancel()
		stream, err := pb.NewWatchClient(api.ActiveConnection()).Watch(ctx)
		require.NoError(t, err)
		var responses []*pb.WatchResponse
		receive := func(count int) {
			t.Helper()
			for range count {
				response, err := stream.Recv()
				require.NoError(t, err, "after %v", responses)
				require.NotNil(t, response.Header)
				response.Header.ClusterId, response.Header.MemberId, response.Header.RaftTerm = 0, 0, 0
				responses = append(responses, response)
			}
		}
		create := func(id, start int64) {
			t.Helper()
			require.NoError(t, stream.Send(&pb.WatchRequest{RequestUnion: &pb.WatchRequest_CreateRequest{
				CreateRequest: &pb.WatchCreateRequest{Key: []byte("k"), WatchId: id, StartRevision: start}}}))
		}
		remove := func(id int64) {
			t.Helper()
			require.NoError(t, stream.Send(&pb.WatchRequest{RequestUnion: &pb.WatchRequest_CancelRequest{
				CancelRequest: &pb.WatchCancelRequest{WatchId: id}}}))
		}
		progress := func() {
			t.Helper()
			require.NoError(t, stream.Send(&pb.WatchRequest{RequestUnion: &pb.WatchRequest_ProgressRequest{
				ProgressRequest: &pb.WatchProgressRequest{}}}))
		}
		// Each compacted watcher is created, and then canceled by the compaction.
		create(1, 2)
		receive(2)
		create(0, 2)
		receive(2)
		// Both IDs are taken. A request without an ID gets the next free one.
		create(1, 0)
		receive(1)
		create(0, 0)
		receive(1)
		// This request has no answer: the next response is the one of the Cancel.
		progress()
		remove(1)
		receive(1)
		// The second Cancel of the ID has no answer: the next response is the one of ID 0.
		remove(1)
		remove(0)
		receive(1)
		progress()
		receive(1)
		create(1, 0)
		receive(1)
		return responses
	}
	a, b := run(actual), run(expected)
	require.Equal(t, len(b), len(a))
	for i := range b {
		require.True(t, proto.Equal(a[i], b[i]), "response %d:\nservice: %v\netcd:    %v", i, a[i], b[i])
	}
}
