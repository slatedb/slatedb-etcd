package compat

import (
	"context"
	"testing"
	"time"

	"github.com/gogo/protobuf/proto"
	"github.com/stretchr/testify/require"
	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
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

// A client can send enum numbers that this etcd version does not know.
func TestDifferentialUnknownCompareNumbers(t *testing.T) {
	c := newCluster(t)
	actual, expected := client(t, c.addresses), reference(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for _, api := range []*clientv3.Client{actual, expected} {
		_, err := api.Put(ctx, "k", "value")
		require.NoError(t, err)
	}
	for _, key := range []string{"k", "missing"} {
		for target := pb.Compare_CompareTarget(-1); target <= 6; target++ {
			for result := pb.Compare_CompareResult(-1); result <= 5; result++ {
				request := &pb.TxnRequest{Compare: []*pb.Compare{{
					Key: []byte(key), Target: target, Result: result,
				}}}
				a, err := pb.NewKVClient(actual.ActiveConnection()).Txn(ctx, request)
				require.NoError(t, err)
				b, err := pb.NewKVClient(expected.ActiveConnection()).Txn(ctx, request)
				require.NoError(t, err)
				require.Equal(t, b.Succeeded, a.Succeeded, "%s: target %d, result %d", key, target, result)
			}
		}
	}
}

func TestDifferentialDowngrade(t *testing.T) {
	c := newCluster(t)
	actual, expected := client(t, c.addresses), reference(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	downgrade := func(api *clientv3.Client, action pb.DowngradeRequest_DowngradeAction, version string) (*pb.DowngradeResponse, error) {
		return pb.NewMaintenanceClient(api.ActiveConnection()).Downgrade(ctx,
			&pb.DowngradeRequest{Action: action, Version: version})
	}
	// A new etcd cluster has version 3.0 until the leader learns the version of each member.
	require.Eventually(t, func() bool {
		_, err := downgrade(expected, pb.DowngradeRequest_VALIDATE, "3.5")
		return err == nil
	}, 10*time.Second, 50*time.Millisecond)
	same := func(action pb.DowngradeRequest_DowngradeAction, version string) {
		t.Helper()
		t.Logf("%v %q", action, version)
		sameFailure(t, func(api *clientv3.Client) error {
			_, err := downgrade(api, action, version)
			return err
		}, actual, expected)
	}
	for _, action := range []pb.DowngradeRequest_DowngradeAction{pb.DowngradeRequest_VALIDATE, pb.DowngradeRequest_ENABLE} {
		for _, version := range []string{
			// Not a version.
			"", "3", "3.", "3.5.", "v3.5", "3.5.0.1", "3.5-rc", "3.5+b", "3.5.0-a..b", "3.5.0-a_b",
			"3.5.0+a+b", " 3.5", "-3.5.0", "+3.5", "3.x", "3.5.9223372036854775808",
			// Not a target.
			"3.4", "3.6", "3.6.5", "3.7", "2.5", "4.5", "0.0", "3.4.0-", "3.4.0+", "3.4.0+a-b",
			"3.4.0-rc.1+build", "03.004", "3.4.9223372036854775807",
		} {
			same(action, version)
		}
	}
	same(pb.DowngradeRequest_DowngradeAction(9), "3.5")

	// There is never a downgrade to cancel.
	a, err := downgrade(actual, pb.DowngradeRequest_CANCEL, "")
	require.NoError(t, err)
	b, err := downgrade(expected, pb.DowngradeRequest_CANCEL, "")
	require.NoError(t, err)
	require.Equal(t, b.Version, a.Version)
	require.Equal(t, b.Header.Revision, a.Header.Revision)

	// etcd accepts the minor version before its own. The SlateDB format has no such version.
	for _, version := range []string{"3.5", "3.5.9", "03.005", "3.5.0-rc.1+build", "3.5.0-", "3.5.0+"} {
		_, err = downgrade(expected, pb.DowngradeRequest_VALIDATE, version)
		require.NoError(t, err, version)
		_, err = downgrade(actual, pb.DowngradeRequest_VALIDATE, version)
		require.Equal(t, rpctypes.ErrInvalidDowngradeTargetVersion, rpctypes.Error(err), version)
	}
}

// openWatch opens a Watch stream to a member that has applied all writes and compactions so far.
// `api` must be a client of one member, because a watch does not wait for the other ones.
func openWatch(t *testing.T, ctx context.Context, api *clientv3.Client) pb.Watch_WatchClient {
	t.Helper()
	_, err := api.Get(ctx, "k")
	require.NoError(t, err)
	stream, err := pb.NewWatchClient(api.ActiveConnection()).Watch(ctx)
	require.NoError(t, err)
	return stream
}

func TestDifferentialWatchFromNegativeRevision(t *testing.T) {
	c := newCluster(t)
	actual, expected := client(t, c.addresses[:1]), reference(t)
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
		stream := openWatch(t, ctx, api)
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
	actual, expected := client(t, c.addresses[:1]), reference(t)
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
		stream := openWatch(t, ctx, api)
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

// A watch that starts in the past gets the history in one response, at the current revision.
func TestDifferentialWatchHistory(t *testing.T) {
	c := newCluster(t)
	actual, expected := client(t, c.addresses[:1]), reference(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	run := func(api *clientv3.Client) []*pb.WatchResponse {
		t.Helper()
		ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
		defer cancel()
		put := func(key, value string) {
			t.Helper()
			_, err := api.Put(ctx, key, value)
			require.NoError(t, err)
		}
		put("k", "one")
		put("k", "two")
		put("other", "x")
		_, err := api.Delete(ctx, "k")
		require.NoError(t, err)
		_, err = api.Txn(ctx).Then(clientv3.OpPut("k", "three"), clientv3.OpPut("k2", "x")).Commit()
		require.NoError(t, err)
		put("other", "y")
		stream := openWatch(t, ctx, api)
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
		for _, request := range []*pb.WatchCreateRequest{
			{WatchId: 1, Key: []byte("k"), StartRevision: 2},
			{WatchId: 2, Key: []byte("k"), StartRevision: 3, PrevKv: true},
			{WatchId: 3, Key: []byte("k"), RangeEnd: []byte("l"), StartRevision: 4},
			{WatchId: 4, Key: []byte("k"), StartRevision: 2, Filters: []pb.WatchCreateRequest_FilterType{pb.WatchCreateRequest_NOPUT}},
		} {
			require.NoError(t, stream.Send(&pb.WatchRequest{RequestUnion: &pb.WatchRequest_CreateRequest{CreateRequest: request}}))
			receive(2)
		}
		return responses
	}
	same := func() {
		t.Helper()
		a, b := run(actual), run(expected)
		for i := range b {
			require.True(t, proto.Equal(a[i], b[i]), "response %d:\nservice: %v\netcd:    %v", i, a[i], b[i])
		}
	}
	same()
	// After a compaction, two of the watches are canceled.
	for _, api := range []*clientv3.Client{actual, expected} {
		_, err := api.Compact(ctx, 3)
		require.NoError(t, err)
	}
	same()
}
