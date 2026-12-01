package compat

import (
	"context"
	"fmt"
	"sort"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	clientv3 "go.etcd.io/etcd/client/v3"
)

// TestAlarmRequestSemantics sends the same raw Alarm requests to etcd and the service and
// compares each reply. It covers AlarmType NONE, member ID 0, other members, an unknown alarm
// type, repeated requests, and the client's disarm of all alarms.
func TestAlarmRequestSemantics(t *testing.T) {
	c := newClusterSize(t, 1)
	const other, unknown = 12345, pb.AlarmType(3)
	type step struct {
		action pb.AlarmRequest_AlarmAction
		member uint64 // `self` names the member that serves the request.
		alarm  pb.AlarmType
	}
	const self = ^uint64(0)
	get, activate, deactivate := pb.AlarmRequest_GET, pb.AlarmRequest_ACTIVATE, pb.AlarmRequest_DEACTIVATE
	steps := []step{
		{activate, 0, pb.AlarmType_NONE},
		{get, 0, pb.AlarmType_NONE},
		// Alone, the unknown alarm type lets the Put probe check that it does not block writes.
		{activate, 0, unknown},
		{activate, 0, pb.AlarmType_NOSPACE},
		{activate, 0, pb.AlarmType_NOSPACE},
		{activate, self, pb.AlarmType_NOSPACE},
		{activate, other, pb.AlarmType_CORRUPT},
		{get, 0, pb.AlarmType_NONE},
		{get, self, pb.AlarmType_NOSPACE},
		{get, 0, pb.AlarmType_CORRUPT},
		{get, other, unknown},
		{deactivate, 0, pb.AlarmType_NONE},
		{deactivate, 0, pb.AlarmType_CORRUPT},
		{get, 0, pb.AlarmType_NONE},
		{deactivate, other, pb.AlarmType_CORRUPT},
		{deactivate, other, pb.AlarmType_CORRUPT},
		{deactivate, 0, unknown},
		{deactivate, 0, pb.AlarmType_NOSPACE},
		{get, 0, pb.AlarmType_NONE},
	}
	run := func(t *testing.T, api *clientv3.Client) []string {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		status, err := api.Status(ctx, api.Endpoints()[0])
		require.NoError(t, err)
		id := status.Header.MemberId
		show := func(alarms []*pb.AlarmMember) string {
			var out []string
			for _, a := range alarms {
				member := fmt.Sprint(a.MemberID)
				if a.MemberID == id {
					member = "self"
				}
				out = append(out, fmt.Sprintf("%s/%s", member, a.Alarm))
			}
			sort.Strings(out)
			return fmt.Sprint(out)
		}
		maintenance := pb.NewMaintenanceClient(api.ActiveConnection())
		var replies []string
		for _, s := range steps {
			member := s.member
			if member == self {
				member = id
			}
			reply, err := maintenance.Alarm(ctx, &pb.AlarmRequest{Action: s.action, MemberID: member, Alarm: s.alarm})
			require.NoError(t, err, "%v", s)
			replies = append(replies, fmt.Sprintf("%s %d %s -> %s", s.action, s.member, s.alarm, show(reply.Alarms)))
			// Compare the effect of the alarms on a write too.
			_, err = api.Put(ctx, "alarm", "value")
			replies = append(replies, fmt.Sprintf("  put -> %v", err))
		}
		// The client disarms all alarms through a list and a request for each alarm.
		_, err = maintenance.Alarm(ctx, &pb.AlarmRequest{Action: activate, MemberID: other, Alarm: pb.AlarmType_NOSPACE})
		require.NoError(t, err)
		disarmed, err := api.AlarmDisarm(ctx, &clientv3.AlarmMember{})
		require.NoError(t, err)
		replies = append(replies, "disarm all -> "+show(disarmed.Alarms))
		replies = append(replies, "after -> "+show(mustAlarms(t, ctx, maintenance)))
		_, err = api.Put(ctx, "alarm", "value")
		require.NoError(t, err)
		return replies
	}
	want := run(t, reference(t))
	got := run(t, client(t, c.addresses))
	require.Equal(t, want, got)
}

func mustAlarms(t *testing.T, ctx context.Context, maintenance pb.MaintenanceClient) []*pb.AlarmMember {
	t.Helper()
	reply, err := maintenance.Alarm(ctx, &pb.AlarmRequest{Action: pb.AlarmRequest_GET})
	require.NoError(t, err)
	return reply.Alarms
}
