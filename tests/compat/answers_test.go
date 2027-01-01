package compat

import (
	"context"
	"testing"
	"time"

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
