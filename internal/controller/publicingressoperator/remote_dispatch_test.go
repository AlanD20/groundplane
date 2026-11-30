package publicingressoperator

import (
	"context"
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/publicingress"
	"github.com/AlanD20/groundplane/internal/controller/workdispatch"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	storage "github.com/AlanD20/groundplane/internal/infra/etcd/publicingress"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func TestRemoteIngressDispatchChecksReviewedExecutorWithoutStarting(t *testing.T) {
	now := time.Now().UTC()
	host, agent := ids.New(ids.KindHost), ids.New(ids.KindAgent)
	task := workexecution.Task{ID: ids.New(ids.KindTask), Action: TaskAction, TargetID: host, CreatedAt: now}
	address := netip.MustParseAddr("192.0.2.34")
	seal, err := ingressexecution.NewRemoteAuthority(3, [16]byte{1}, &agentpb.ObservePublicIngress{
		HostId: host, AgentId: agent, EnrollmentGeneration: 2,
		Addresses: []string{address.String()}, PolicySha256: strings.Repeat("a", 64),
	}, &agentpb.PublicIngressObservation{})
	if err != nil {
		t.Fatal(err)
	}
	configuration := []byte(`{"apps":{}}`)
	state := storage.State{HostID: host, Revision: 10, LastIssued: 1, Pending: &storage.Publication{
		TaskID: task.ID, Revision: 1, Configuration: configuration, Digest: storage.Digest(configuration),
		Desired: storage.Desired{Enabled: true, Addresses: []netip.Addr{address}}, Remote: seal,
		ForwardGuards: []keyvalue.Condition{{Key: "/test/route", ModRevision: 4}},
	}}
	task.Intent, err = planReference(state.PendingPlan(), task.CreatedAt)
	if err != nil {
		t.Fatal(err)
	}
	item := workexecution.Item{ID: ids.New(ids.KindWorkItem), TaskID: task.ID, TargetID: host,
		Operation: workexecution.PublicIngress, Input: &task.Intent, Deadline: now.Add(time.Minute),
		Placement: workexecution.Placement{Executor: workexecution.Agent, HostID: host}}
	executor := workexecution.Identity{Executor: workexecution.Agent, HostID: host, AgentID: agent, Generation: 3}
	repo := &moveEdgeTestRepository{state: state}
	work := &Work{operator: &Operator{ingress: publicingress.New(repo, nil)}}
	checks := 0
	work.ConfigureRemoteIngressStart(func(_ context.Context, gotHost string, addrs []netip.Addr,
		gotSeal *ingressexecution.RemoteAuthority, revision int64,
	) ([]keyvalue.Condition, error) {
		checks++
		if gotHost != host || len(addrs) != 1 || addrs[0] != address ||
			gotSeal.ExecutorGeneration != 3 || revision != 11 {
			t.Fatal("dispatch did not recheck the exact review")
		}
		return []keyvalue.Condition{{Key: "/test/approval", ModRevision: 9}}, nil
	})
	view := workqueue.View{Task: workqueue.TaskSnapshot{Task: task}, Item: workqueue.ItemSnapshot{Item: item},
		ReadRevision: 11}
	stale := executor
	stale.Generation--
	if _, _, err := work.prepareForwardDispatch(t.Context(), view, state, state.PendingPlan(), stale); err == nil ||
		checks != 0 {
		t.Fatal("assignment for a replaced executor reached the approval check")
	}
	decision, err := work.Admit(t.Context(), workqueue.Assignment{
		Task: view.Task, Item: view.Item, ReadRevision: view.ReadRevision, Direction: workexecution.Forward,
		Executor: workqueue.ExecutorSnapshot{Record: workqueue.ExecutorRecord{Identity: executor}},
	}, now)
	if err != nil || decision.Disposition != workdispatch.Dispatch || checks != 1 ||
		len(decision.Change.Conditions) == 0 || len(decision.Change.Mutations) != 0 || state.Pending.Authorized {
		t.Fatalf("dispatch failed or tried to persist the Start grant: decision %+v, checks %d, error %v",
			decision, checks, err)
	}
}
