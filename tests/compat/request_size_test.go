package compat

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/server/v3/embed"
	"go.uber.org/zap"
	"google.golang.org/grpc/status"
)

// sizeClient opens a client that sends up to 8 MiB, so the server decides each size limit.
func sizeClient(t *testing.T, endpoints []string, user, password string) *clientv3.Client {
	t.Helper()
	c, err := clientv3.New(clientv3.Config{
		Endpoints: endpoints, DialTimeout: 3 * time.Second, Logger: zap.NewNop(),
		MaxCallSendMsgSize: 8 << 20, Username: user, Password: password,
	})
	require.NoError(t, err)
	t.Cleanup(func() { c.Close() })
	return c
}

// sameError requires the service and etcd to return the same gRPC code and message for op.
func sameError(t *testing.T, actual, expected *clientv3.Client, name string, op clientv3.Op) {
	t.Helper()
	t.Run(name, func(t *testing.T) {
		_, ae := call(actual, op)
		_, be := call(expected, op)
		if status.Code(ae) != status.Code(be) || status.Convert(ae).Message() != status.Convert(be).Message() {
			t.Fatalf("Errors differ: service=%v; etcd=%v", ae, be)
		}
	})
}

const requestLimit = 1536 * 1024

func value(n int) string { return strings.Repeat("v", n) }

// TestRequestSizeLimits compares the request size limits with etcd. etcd's gRPC server receives
// a message up to 2 MiB, and it rejects a proposed write above 1.5 MiB. A Range, or a Txn whose
// immediate branches hold only Ranges, is no proposal, so a large one succeeds.
func TestRequestSizeLimits(t *testing.T) {
	cluster := newCluster(t)
	actual := sizeClient(t, []string{cluster.addresses[cluster.leader()-1]}, "", "")
	expected := sizeClient(t, reference(t).Endpoints(), "", "")
	check := func(name string, op clientv3.Op) { sameError(t, actual, expected, name, op) }
	check("put_below_proposal_limit", clientv3.OpPut("k", value(requestLimit-64)))
	// The request header of the proposal takes the request past the limit.
	check("put_over_proposal_limit", clientv3.OpPut("k", value(requestLimit-8)))
	check("put_too_large", clientv3.OpPut("k", value(1700*1024)))
	check("range_large_key", clientv3.OpGet(value(1700*1024)))
	large := clientv3.Compare(clientv3.Value(value(1700*1024)), "=", "x")
	check("read_only_txn_large_compare", clientv3.OpTxn(
		[]clientv3.Cmp{large}, []clientv3.Op{clientv3.OpGet("k")}, nil))
	// A nested Txn is no Range, so etcd proposes the outer Txn and checks its size.
	check("nested_read_only_txn", clientv3.OpTxn(nil, []clientv3.Op{
		clientv3.OpTxn(nil, []clientv3.Op{clientv3.OpGet(value(1700 * 1024))}, nil)}, nil))
	check("put_over_message_limit", clientv3.OpPut("k", value(2<<20)))
	check("put_over_decode_limit", clientv3.OpPut("k", value(4<<20)))
}

// TestRequestSizeLimitsWithAuth checks the proposal limit of an authenticated write. The user
// name and the auth revision in etcd's request header count toward the limit.
func TestRequestSizeLimitsWithAuth(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cluster := newCluster(t)
	service := []string{cluster.addresses[cluster.leader()-1]}
	etcd := reference(t).Endpoints()
	for _, endpoints := range [][]string{service, etcd} {
		c := sizeClient(t, endpoints, "", "")
		_, err := c.UserAdd(ctx, "root", "size-password")
		require.NoError(t, err)
		_, err = c.UserGrantRole(ctx, "root", "root")
		require.NoError(t, err)
		_, err = c.AuthEnable(ctx)
		require.NoError(t, err)
	}
	actual := sizeClient(t, service, "root", "size-password")
	expected := sizeClient(t, etcd, "root", "size-password")
	for _, margin := range []int{8, 20, 28, 36, 48, 64} {
		sameError(t, actual, expected, fmt.Sprintf("put_margin_%d", margin),
			clientv3.OpPut("k", value(requestLimit-margin)))
	}
}

// TestRequestSizeLimitCoversEveryProposal compares a 1 KiB `--max-request-bytes` with etcd. etcd
// checks each request that it proposes, so Auth requests have the limit too. Small Lease and
// Compact requests pass.
func TestRequestSizeLimitCoversEveryProposal(t *testing.T) {
	const limit = 1024
	cluster := newClusterSize(t, 1, "--max-request-bytes", fmt.Sprint(limit))
	actual := sizeClient(t, cluster.addresses, "", "")
	expected := sizeClient(t, referenceConfigured(t, func(cfg *embed.Config) {
		cfg.MaxRequestBytes = limit
	}).Endpoints(), "", "")
	long := value(1200)
	requests := []struct {
		name string
		call func(c *clientv3.Client) error
	}{
		{"role_add_short", func(c *clientv3.Client) error {
			_, err := c.RoleAdd(context.Background(), "short")
			return err
		}},
		{"role_add_long", func(c *clientv3.Client) error {
			_, err := c.RoleAdd(context.Background(), long)
			return err
		}},
		{"user_add_long", func(c *clientv3.Client) error {
			_, err := c.UserAdd(context.Background(), long, "size-password")
			return err
		}},
		{"grant_key_short", func(c *clientv3.Client) error {
			_, err := c.RoleGrantPermission(context.Background(), "short", "k", "",
				clientv3.PermissionType(clientv3.PermReadWrite))
			return err
		}},
		// etcd measures the protobuf request, so a 400-byte key fits in 1 KiB.
		{"grant_key_400", func(c *clientv3.Client) error {
			_, err := c.RoleGrantPermission(context.Background(), "short", value(400), "",
				clientv3.PermissionType(clientv3.PermRead))
			return err
		}},
		{"grant_key_long", func(c *clientv3.Client) error {
			_, err := c.RoleGrantPermission(context.Background(), "short", long, "",
				clientv3.PermissionType(clientv3.PermReadWrite))
			return err
		}},
		{"lease_grant", func(c *clientv3.Client) error {
			_, err := c.Grant(context.Background(), 60)
			return err
		}},
		{"compact", func(c *clientv3.Client) error {
			put, err := c.Put(context.Background(), "small", "value")
			if err != nil {
				return err
			}
			_, err = c.Compact(context.Background(), put.Header.Revision)
			return err
		}},
		{"put_long", func(c *clientv3.Client) error {
			_, err := c.Put(context.Background(), "k", long)
			return err
		}},
	}
	for _, request := range requests {
		t.Run(request.name, func(t *testing.T) {
			ae, be := request.call(actual), request.call(expected)
			if status.Code(ae) != status.Code(be) || status.Convert(ae).Message() != status.Convert(be).Message() {
				t.Fatalf("Errors differ: service=%v; etcd=%v", ae, be)
			}
			if strings.HasSuffix(request.name, "_long") {
				require.ErrorContains(t, ae, "etcdserver: request is too large")
			} else {
				require.NoError(t, ae)
			}
		})
	}
	// The longest RoleAdd name that each server accepts. Each name is new.
	boundary := func(c *clientv3.Client) int {
		longest, refused := 0, false
		for n := 990; n <= 1020; n++ {
			name := fmt.Sprintf("%04d", n) + strings.Repeat("b", n-4)
			_, err := c.RoleAdd(context.Background(), name)
			if err == nil {
				require.False(t, refused, "a longer name passed after a refusal")
				longest = n
			} else {
				require.ErrorContains(t, err, "etcdserver: request is too large")
				refused = true
			}
		}
		require.True(t, longest > 990 && refused, "the scan must cross the boundary")
		return longest
	}
	// etcd's request ID carries the low 16 bits of its member ID in its top bits, so its varint
	// takes 7 to 10 bytes. The service counts 10, so it is never more lenient than etcd, and at
	// most 3 bytes stricter.
	service, etcd := boundary(actual), boundary(expected)
	t.Logf("longest RoleAdd name with a %d-byte limit: service %d, etcd %d", limit, service, etcd)
	require.LessOrEqual(t, service, etcd)
	require.LessOrEqual(t, etcd-service, 3)
}
