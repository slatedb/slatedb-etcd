package compat

import (
	"context"
	"fmt"
	"math/rand"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/gogo/protobuf/proto"
	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/api/v3/authpb"
	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/server/v3/embed"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type headed interface {
	proto.Message
	GetHeader() *pb.ResponseHeader
}

// A request to one of the two servers.
type authRequest func(ctx context.Context, conn *grpc.ClientConn) (headed, error)

// authPair sends the same requests to the service and to etcd. Each server has tokens of its own.
type authPair struct {
	t      *testing.T
	ctx    context.Context
	conns  [2]*grpc.ClientConn
	tokens [2]map[string]string
}

// connect opens a connection of its own, as etcd's client tries a request with a bad token again
// and again.
func connect(t *testing.T, address string) *grpc.ClientConn {
	t.Helper()
	conn, err := grpc.NewClient(strings.TrimPrefix(address, "http://"),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close() })
	return conn
}

func newAuthPair(t *testing.T) *authPair {
	return newAuthPairOn(t, newCluster(t), func(*embed.Config) {})
}

func newAuthPairOn(t *testing.T, c *cluster, configure func(*embed.Config)) *authPair {
	expected := referenceConfigured(t, func(cfg *embed.Config) {
		cfg.BcryptCost = 4
		configure(cfg)
	})
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	t.Cleanup(cancel)
	return &authPair{t: t, ctx: ctx,
		conns:  [2]*grpc.ClientConn{connect(t, c.addresses[0]), connect(t, expected.Endpoints()[0])},
		tokens: [2]map[string]string{{"bogus": "bogus.1"}, {"bogus": "bogus.1"}}}
}

// same runs `request` as `user` and compares the answers. Only the revision of a header compares.
func (p *authPair) same(user, name string, request authRequest) error {
	p.t.Helper()
	var answers [2]headed
	var failures [2]error
	for i, conn := range p.conns {
		ctx, cancel := context.WithTimeout(p.ctx, 10*time.Second)
		defer cancel()
		if token := p.tokens[i][user]; token != "" {
			ctx = metadata.AppendToOutgoingContext(ctx, "token", token)
		}
		answers[i], failures[i] = request(ctx, conn)
	}
	a, b := status.Convert(failures[0]), status.Convert(failures[1])
	require.Equal(p.t, b.Code(), a.Code(), "%s as %q\nservice: %v\netcd:    %v", name, user, a, b)
	require.Equal(p.t, b.Message(), a.Message(), "%s as %q", name, user)
	if failures[1] != nil {
		return failures[1]
	}
	for _, answer := range answers {
		header := answer.GetHeader()
		require.NotNil(p.t, header, name)
		*header = pb.ResponseHeader{Revision: header.Revision}
	}
	require.True(p.t, proto.Equal(answers[1], answers[0]), "%s as %q\nservice: %v\netcd:    %v", name, user, answers[0], answers[1])
	return nil
}

func (p *authPair) login(name, password string) {
	p.t.Helper()
	i := 0
	p.same("", "login "+name, func(ctx context.Context, conn *grpc.ClientConn) (headed, error) {
		r, err := pb.NewAuthClient(conn).Authenticate(ctx, &pb.AuthenticateRequest{Name: name, Password: password})
		if err == nil {
			p.tokens[i][name], r.Token = r.Token, ""
		}
		i++
		return r, err
	})
}

func (p *authPair) auth(user, name string, request func(ctx context.Context, api pb.AuthClient) (headed, error)) {
	p.t.Helper()
	p.same(user, name, func(ctx context.Context, conn *grpc.ClientConn) (headed, error) {
		return request(ctx, pb.NewAuthClient(conn))
	})
}

func (p *authPair) status(user string) {
	p.t.Helper()
	p.auth(user, "status", func(ctx context.Context, api pb.AuthClient) (headed, error) {
		return api.AuthStatus(ctx, &pb.AuthStatusRequest{})
	})
}

func (p *authPair) enable(user string) {
	p.t.Helper()
	p.auth(user, "enable", func(ctx context.Context, api pb.AuthClient) (headed, error) {
		return api.AuthEnable(ctx, &pb.AuthEnableRequest{})
	})
}

func (p *authPair) userAdd(user, name, password string, options *authpb.UserAddOptions) {
	p.t.Helper()
	p.auth(user, "user add "+name, func(ctx context.Context, api pb.AuthClient) (headed, error) {
		return api.UserAdd(ctx, &pb.AuthUserAddRequest{Name: name, Password: password, Options: options})
	})
}

func (p *authPair) userPassword(user, name, password string) {
	p.t.Helper()
	p.auth(user, "password "+name, func(ctx context.Context, api pb.AuthClient) (headed, error) {
		return api.UserChangePassword(ctx, &pb.AuthUserChangePasswordRequest{Name: name, Password: password})
	})
}

func (p *authPair) userGrant(user, name, role string) {
	p.t.Helper()
	p.auth(user, "grant role "+role+" to "+name, func(ctx context.Context, api pb.AuthClient) (headed, error) {
		return api.UserGrantRole(ctx, &pb.AuthUserGrantRoleRequest{User: name, Role: role})
	})
}

func (p *authPair) roleAdd(user, name string) {
	p.t.Helper()
	p.auth(user, "role add "+name, func(ctx context.Context, api pb.AuthClient) (headed, error) {
		return api.RoleAdd(ctx, &pb.AuthRoleAddRequest{Name: name})
	})
}

func (p *authPair) roleGet(user, name string) {
	p.t.Helper()
	p.auth(user, "role get "+name, func(ctx context.Context, api pb.AuthClient) (headed, error) {
		return api.RoleGet(ctx, &pb.AuthRoleGetRequest{Role: name})
	})
}

func (p *authPair) roleGrant(user, role string, perm *authpb.Permission) {
	p.t.Helper()
	p.auth(user, "permission for "+role+" "+perm.String(), func(ctx context.Context, api pb.AuthClient) (headed, error) {
		return api.RoleGrantPermission(ctx, &pb.AuthRoleGrantPermissionRequest{Name: role, Perm: perm})
	})
}

func (p *authPair) get(user, key, end string) {
	p.t.Helper()
	p.same(user, "get "+key+" "+end, func(ctx context.Context, conn *grpc.ClientConn) (headed, error) {
		return pb.NewKVClient(conn).Range(ctx, &pb.RangeRequest{Key: []byte(key), RangeEnd: []byte(end)})
	})
}

func (p *authPair) put(user, key string, previous bool) {
	p.t.Helper()
	p.same(user, "put "+key, func(ctx context.Context, conn *grpc.ClientConn) (headed, error) {
		return pb.NewKVClient(conn).Put(ctx, &pb.PutRequest{Key: []byte(key), Value: []byte("v"), PrevKv: previous})
	})
}

func TestDifferentialAuthStore(t *testing.T) {
	p := newAuthPair(t)
	p.status("")
	p.enable("")
	p.roleGet("", "root")
	p.userAdd("", "", "x", nil)
	p.userAdd("", "root", "root", nil)
	p.userAdd("", "root", "root", nil)
	p.enable("")
	p.userGrant("", "root", "root")
	p.status("")
	p.userGrant("", "root", "root")
	p.status("")
	// The root role exists only after a RoleAdd.
	p.roleGet("", "root")
	p.roleAdd("", "root")
	p.roleGet("", "root")
	p.enable("")
	p.status("")
	p.login("root", "root")
	p.status("root")
	p.enable("root")
	p.status("root")

	p.userAdd("root", "user", "first", nil)
	p.login("user", "first")
	p.roleAdd("root", "role")
	p.userGrant("root", "user", "role")
	// Grants on one key keep the order of their arrival.
	for _, end := range []string{"m", "l", "", "\x00"} {
		p.roleGrant("root", "role", &authpb.Permission{Key: []byte("k"), RangeEnd: []byte(end)})
	}
	p.roleGrant("root", "role", &authpb.Permission{Key: []byte("a"), RangeEnd: []byte("b")})
	p.roleGrant("root", "role", &authpb.Permission{Key: []byte("k"), RangeEnd: []byte("m"), PermType: authpb.WRITE})
	p.roleGet("root", "role")
	// The token of the user is older than all these changes.
	p.roleGet("user", "role")
	p.get("user", "a", "")
	p.put("user", "k", false)
	p.put("user", "a", false)

	// A new password ends the logins of that user only.
	p.userPassword("root", "user", "second")
	p.get("user", "a", "")
	p.get("root", "a", "")
	p.login("user", "first")
	p.login("user", "second")
	p.get("user", "a", "")
	p.userPassword("root", "user", "")
	p.login("user", "")
	p.login("user", "second")

	// A user without a password does not get one.
	p.userAdd("root", "certificate", "", &authpb.UserAddOptions{NoPassword: true})
	p.userPassword("root", "certificate", "x")
	p.login("certificate", "x")

	p.userAdd("root", "long", strings.Repeat("x", 72), nil)
	p.login("long", strings.Repeat("x", 72))
	p.userAdd("root", "longer", strings.Repeat("x", 73), nil)
	p.userPassword("root", "long", strings.Repeat("x", 73))
	p.status("root")
}

// Random Auth requests from several users must get the answers of etcd.
func TestDifferentialRandomAuth(t *testing.T) {
	p := newAuthPair(t)
	seed := time.Now().UnixNano()
	t.Logf("seed %d", seed)
	r := rand.New(rand.NewSource(seed))
	pick := func(values ...string) string { return values[r.Intn(len(values))] }
	p.userAdd("", "root", "root", nil)
	p.userGrant("", "root", "root")
	p.enable("")
	p.login("root", "root")
	// One range for each key: for a second range with the same key see `RoleGrantPermission`.
	ranges := map[string]string{"a": "", "b": "d", "c": "f", "f": "\x00", "": "x", "x": "x", "z": "y"}
	for step := 0; step < 1000; step++ {
		user := pick("root", "root", "root", "u", "u", "v", "", "bogus")
		name := pick("root", "u", "u", "v", "v", "none")
		role := pick("root", "r", "r", "s", "s", "none")
		key := pick("a", "b", "b2", "c", "d", "e", "f", "g")
		switch r.Intn(24) {
		case 0:
			p.userAdd(user, pick("u", "v", "", "root"), "p", nil)
		case 1:
			if r.Intn(4) == 0 {
				p.auth(user, "user delete "+name, func(ctx context.Context, api pb.AuthClient) (headed, error) {
					return api.UserDelete(ctx, &pb.AuthUserDeleteRequest{Name: name})
				})
			}
		case 2:
			if name != "root" && r.Intn(3) == 0 {
				p.userPassword(user, name, pick("p", "q"))
			}
		case 3, 4:
			p.userGrant(user, name, role)
		case 5:
			if name != "root" {
				p.auth(user, "revoke role "+role+" from "+name, func(ctx context.Context, api pb.AuthClient) (headed, error) {
					return api.UserRevokeRole(ctx, &pb.AuthUserRevokeRoleRequest{Name: name, Role: role})
				})
			}
		case 6:
			p.auth(user, "user get "+name, func(ctx context.Context, api pb.AuthClient) (headed, error) {
				return api.UserGet(ctx, &pb.AuthUserGetRequest{Name: name})
			})
		case 7:
			p.auth(user, "user list", func(ctx context.Context, api pb.AuthClient) (headed, error) {
				return api.UserList(ctx, &pb.AuthUserListRequest{})
			})
		case 8:
			p.roleAdd(user, pick("root", "r", "s", "s", ""))
		case 9:
			if r.Intn(4) == 0 {
				p.auth(user, "role delete "+role, func(ctx context.Context, api pb.AuthClient) (headed, error) {
					return api.RoleDelete(ctx, &pb.AuthRoleDeleteRequest{Role: role})
				})
			}
		case 10:
			p.roleGet(user, role)
		case 11:
			p.auth(user, "role list", func(ctx context.Context, api pb.AuthClient) (headed, error) {
				return api.RoleList(ctx, &pb.AuthRoleListRequest{})
			})
		case 12, 13, 14:
			if r.Intn(20) == 0 {
				p.roleGrant(user, role, nil)
				break
			}
			from := pick("a", "b", "b", "c", "c", "f", "", "x", "z")
			p.roleGrant(user, role, &authpb.Permission{Key: []byte(from), RangeEnd: []byte(ranges[from]),
				PermType: authpb.Permission_Type(r.Intn(4))})
		case 15:
			from := pick("a", "b", "c", "f")
			p.auth(user, "revoke "+from+" from "+role, func(ctx context.Context, api pb.AuthClient) (headed, error) {
				return api.RoleRevokePermission(ctx, &pb.AuthRoleRevokePermissionRequest{Role: role,
					Key: []byte(from), RangeEnd: []byte(ranges[from])})
			})
		case 16:
			if r.Intn(10) == 0 {
				p.auth(user, "disable", func(ctx context.Context, api pb.AuthClient) (headed, error) {
					return api.AuthDisable(ctx, &pb.AuthDisableRequest{})
				})
				p.status(user)
				p.enable(user)
				p.login("root", "root")
			}
		case 17:
			p.login(pick("u", "u", "v", "none"), pick("p", "p", "p", "q"))
		case 18, 19:
			p.get(user, key, pick("", "", "c", "d", "f", "h", "\x00"))
		case 20, 21:
			p.put(user, key, r.Intn(3) == 0)
		case 22:
			end, previous := pick("", "c", "h", "\x00"), r.Intn(2) == 0
			p.same(user, "delete "+key+" "+end, func(ctx context.Context, conn *grpc.ClientConn) (headed, error) {
				return pb.NewKVClient(conn).DeleteRange(ctx, &pb.DeleteRangeRequest{Key: []byte(key),
					RangeEnd: []byte(end), PrevKv: previous})
			})
		case 23:
			other := pick("a", "b", "c", "g")
			p.same(user, "txn "+key+" "+other, func(ctx context.Context, conn *grpc.ClientConn) (headed, error) {
				return pb.NewKVClient(conn).Txn(ctx, &pb.TxnRequest{
					Compare: []*pb.Compare{{Key: []byte(key)}},
					Success: []*pb.RequestOp{{Request: &pb.RequestOp_RequestPut{RequestPut: &pb.PutRequest{Key: []byte(other)}}}},
					Failure: []*pb.RequestOp{{Request: &pb.RequestOp_RequestRange{RequestRange: &pb.RangeRequest{Key: []byte(other)}}}},
				})
			})
		}
		if step%25 == 0 {
			p.status("root")
		}
	}
}

// Auth refuses one watch and not its stream, and a watch does not end with the token.
func TestDifferentialWatchAuth(t *testing.T) {
	p := newAuthPair(t)
	p.userAdd("", "root", "root", nil)
	p.userGrant("", "root", "root")
	p.userAdd("", "u", "p", nil)
	p.roleAdd("", "r")
	p.roleGrant("", "r", &authpb.Permission{Key: []byte("a"), RangeEnd: []byte("c")})
	p.userGrant("", "u", "r")
	p.enable("")
	p.login("root", "root")
	p.login("u", "p")
	open := func(user string) [2]pb.Watch_WatchClient {
		var streams [2]pb.Watch_WatchClient
		for i, conn := range p.conns {
			ctx := p.ctx
			if token := p.tokens[i][user]; token != "" {
				ctx = metadata.AppendToOutgoingContext(ctx, "token", token)
			}
			stream, err := pb.NewWatchClient(conn).Watch(ctx)
			require.NoError(t, err)
			streams[i] = stream
		}
		return streams
	}
	next := func(name string, streams [2]pb.Watch_WatchClient) *pb.WatchResponse {
		t.Helper()
		var responses [2]*pb.WatchResponse
		for i, stream := range streams {
			response, err := stream.Recv()
			require.NoError(t, err, "%s from server %d", name, i)
			response.Header = &pb.ResponseHeader{Revision: response.Header.Revision}
			responses[i] = response
		}
		require.True(t, proto.Equal(responses[1], responses[0]), "%s\nservice: %v\netcd:    %v", name, responses[0], responses[1])
		return responses[1]
	}
	create := func(streams [2]pb.Watch_WatchClient, id int64, key, end string) *pb.WatchResponse {
		t.Helper()
		for _, stream := range streams {
			require.NoError(t, stream.Send(&pb.WatchRequest{RequestUnion: &pb.WatchRequest_CreateRequest{
				CreateRequest: &pb.WatchCreateRequest{WatchId: id, Key: []byte(key), RangeEnd: []byte(end)}}}))
		}
		return next("create "+key+" "+end, streams)
	}
	for _, user := range []string{"", "bogus"} {
		streams := open(user)
		require.True(t, create(streams, 0, "a", "").Canceled)
		require.True(t, create(streams, 7, "a", "").Canceled)
	}
	streams := open("u")
	require.True(t, create(streams, 0, "x", "").Canceled)
	require.False(t, create(streams, 0, "a", "").Canceled)
	require.True(t, create(streams, 0, "a", "d").Canceled)
	require.True(t, create(streams, 9, "x", "").Canceled)
	// The refusal comes before the other faults of a request.
	require.True(t, create(streams, 0, "y", "x").Canceled)
	require.True(t, create(streams, 0, "b", "a").Canceled)
	require.False(t, create(streams, 0, "a", "c").Canceled)
	// The token ends here, and other users change the Auth store.
	p.userPassword("root", "u", "q")
	p.get("u", "a", "")
	p.roleAdd("root", "s")
	p.login("root", "root")
	p.put("root", "b", false)
	require.Len(t, next("event", streams).Events, 1)
	require.True(t, create(streams, 0, "a", "").Canceled)
}

// Each use keeps a simple token for its lifetime, on the leader and on another member. A token
// that nobody uses ends.
func TestDifferentialTokenTTL(t *testing.T) {
	c := newCluster(t, "--auth-token-ttl", "4")
	p := newAuthPairOn(t, c, func(cfg *embed.Config) { cfg.AuthTokenTTL = 4 })
	p.userAdd("", "root", "root", nil)
	p.userGrant("", "root", "root")
	p.roleAdd("", "r")
	p.roleGrant("", "r", &authpb.Permission{Key: []byte("a"), RangeEnd: []byte("c")})
	etcd := p.conns[1]
	leader := c.leader() - 1
	members := map[string][2]*grpc.ClientConn{
		"leader":   {connect(t, c.addresses[leader]), etcd},
		"follower": {connect(t, c.addresses[(leader+1)%3]), etcd},
	}
	read := func(user string, serializable bool) {
		t.Helper()
		p.same(user, "read", func(ctx context.Context, conn *grpc.ClientConn) (headed, error) {
			return pb.NewKVClient(conn).Range(ctx, &pb.RangeRequest{Key: []byte("a"), Serializable: serializable})
		})
	}
	uses := map[string]func(user string){
		"linear":       func(user string) { read(user, false) },
		"serializable": func(user string) { read(user, true) },
		"watch": func(user string) {
			p.same(user, "watch", func(ctx context.Context, conn *grpc.ClientConn) (headed, error) {
				stream, err := pb.NewWatchClient(conn).Watch(ctx)
				if err != nil {
					return nil, err
				}
				err = stream.Send(&pb.WatchRequest{RequestUnion: &pb.WatchRequest_CreateRequest{
					CreateRequest: &pb.WatchCreateRequest{Key: []byte("a")}}})
				if err != nil {
					return nil, err
				}
				return stream.Recv()
			})
		},
		// The user has no grant for the key, and its token is good.
		"denied": func(user string) { p.get(user, "x", "") },
		"idle":   func(string) {},
	}
	each := func(run func(user, use string)) {
		for member, conns := range members {
			p.conns = conns
			for use := range uses {
				run(use+"-"+member, use)
			}
		}
	}
	each(func(user, _ string) {
		p.userAdd("", user, "p", nil)
		p.userGrant("", user, "r")
	})
	p.enable("")
	each(func(user, _ string) { p.login(user, "p") })
	for end := time.Now().Add(10 * time.Second); time.Now().Before(end); time.Sleep(200 * time.Millisecond) {
		each(func(user, use string) { uses[use](user) })
	}
	refused := func(user string) bool {
		return status.Code(p.same(user, "check", func(ctx context.Context, conn *grpc.ClientConn) (headed, error) {
			return pb.NewKVClient(conn).Range(ctx, &pb.RangeRequest{Key: []byte("a")})
		})) == codes.Unauthenticated
	}
	each(func(user, use string) { require.Equal(t, use == "idle", refused(user), user) })
	// The last use was the check.
	time.Sleep(7 * time.Second)
	each(func(user, _ string) { require.True(t, refused(user), user) })
}

// Auth asks for a user only where a lease request deletes or shows keys.
func TestDifferentialLeaseAuth(t *testing.T) {
	p := newAuthPair(t)
	p.userAdd("", "root", "root", nil)
	p.userGrant("", "root", "root")
	p.roleAdd("", "r")
	p.roleGrant("", "r", &authpb.Permission{Key: []byte("a"), RangeEnd: []byte("c")})
	p.roleGrant("", "r", &authpb.Permission{PermType: authpb.READWRITE, Key: []byte("w")})
	for _, name := range []string{"u", "stranger"} {
		p.userAdd("", name, "p", nil)
	}
	p.userGrant("", "u", "r")
	p.enable("")
	p.login("root", "root")
	p.login("u", "p")
	p.login("stranger", "p")
	lease := func(user, name string, request func(ctx context.Context, api pb.LeaseClient) (headed, error)) {
		t.Helper()
		p.same(user, name, func(ctx context.Context, conn *grpc.ClientConn) (headed, error) {
			return request(ctx, pb.NewLeaseClient(conn))
		})
	}
	grant := func(user string, id int64) {
		t.Helper()
		lease(user, fmt.Sprint("grant ", id), func(ctx context.Context, api pb.LeaseClient) (headed, error) {
			return api.LeaseGrant(ctx, &pb.LeaseGrantRequest{ID: id, TTL: 600})
		})
	}
	revoke := func(user string, id int64) {
		t.Helper()
		lease(user, fmt.Sprint("revoke ", id), func(ctx context.Context, api pb.LeaseClient) (headed, error) {
			return api.LeaseRevoke(ctx, &pb.LeaseRevokeRequest{ID: id})
		})
	}
	put := func(user, key string, id int64) {
		t.Helper()
		p.same(user, fmt.Sprint("put ", key, " on ", id), func(ctx context.Context, conn *grpc.ClientConn) (headed, error) {
			return pb.NewKVClient(conn).Put(ctx, &pb.PutRequest{Key: []byte(key), Lease: id})
		})
	}
	// Lease 1 has no key, 2 a key that u can write, 3 one that u can read, and 4 another one.
	// No lease has the ID 5.
	all := func() {
		t.Helper()
		for id := int64(1); id <= 4; id++ {
			grant("root", id)
		}
		put("root", "w", 2)
		put("root", "a", 3)
		put("root", "x", 4)
	}
	all()
	for _, user := range []string{"", "bogus", "stranger", "u", "root"} {
		for id := int64(1); id <= 5; id++ {
			for _, keys := range []bool{false, true} {
				lease(user, fmt.Sprint("time to live ", id, keys), func(ctx context.Context, api pb.LeaseClient) (headed, error) {
					r, err := api.LeaseTimeToLive(ctx, &pb.LeaseTimeToLiveRequest{ID: id, Keys: keys})
					if r != nil && r.TTL > 0 {
						r.TTL = 1
					}
					return r, err
				})
			}
			lease(user, fmt.Sprint("keep alive ", id), func(ctx context.Context, api pb.LeaseClient) (headed, error) {
				stream, err := api.LeaseKeepAlive(ctx)
				if err != nil {
					return nil, err
				}
				if err = stream.Send(&pb.LeaseKeepAliveRequest{ID: id}); err != nil {
					return nil, err
				}
				return stream.Recv()
			})
		}
		lease(user, "leases", func(ctx context.Context, api pb.LeaseClient) (headed, error) {
			r, err := api.LeaseLeases(ctx, &pb.LeaseLeasesRequest{})
			if r != nil {
				sort.Slice(r.Leases, func(i, j int) bool { return r.Leases[i].ID < r.Leases[j].ID })
			}
			return r, err
		})
		grant(user, 6)
		put(user, "w", 4)
		for id := int64(1); id <= 6; id++ {
			revoke(user, id)
		}
		// Start again with the same leases for the next user.
		for id := int64(1); id <= 6; id++ {
			revoke("root", id)
		}
		all()
	}
}
