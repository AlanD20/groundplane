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
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	storage "github.com/AlanD20/groundplane/internal/infra/etcd/publicingress"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func TestMoveEdgeReportsScopeToCapturedHostAndReceipt(t *testing.T) {
	now := time.Now().UTC()
	task := workexecution.Task{ID: ids.New(ids.KindTask), Action: workexecution.ActionMove,
		TargetID: ids.New(ids.KindService), Scope: workexecution.Scope{EnvironmentID: ids.New(ids.KindEnvironment)},
		ExpectedItems: 4, CreatedAt: now}
	host := ids.New(ids.KindHost)
	item := workexecution.Item{TaskID: task.ID, ID: ids.New(ids.KindWorkItem), Operation: workexecution.PublicIngress,
		TargetID: host, Placement: workexecution.Placement{Executor: workexecution.Agent, HostID: host},
		Claims: []workexecution.Claim{{HostID: host, ScopeID: host}}, Dependencies: []string{ids.New(ids.KindWorkItem)}}
	config := []byte(`{"apps":{}}`)
	digest := storage.Digest(config)
	manifest := ingressexecution.PrivateEdgeManifest{
		Generation:   2,
		Publications: []ingressexecution.PrivateEdgePublication{},
	}
	observed, err := manifest.Observation()
	if err != nil {
		t.Fatal(err)
	}
	prior := storage.Receipt{Revision: 1, RuntimeID: strings.Repeat("a", 64), Digest: digest}
	privateEdge := &ingressexecution.PrivateEdgeUpdate{
		PreviousGeneration: 1,
		PreviousDigest:     "sha256:" + strings.Repeat("b", 64),
		Manifest:           manifest,
	}
	state := storage.State{HostID: host, Revision: 10, LastIssued: 2, Active: &prior,
		Move: &storage.MoveReservation{
			TaskID:        task.ID,
			ServiceID:     task.TargetID,
			EnvironmentID: task.Scope.EnvironmentID,
		},
		Pending: &storage.Publication{TaskID: task.ID, Revision: 2, Configuration: config, Digest: digest,
			PrivateEdge: privateEdge, Authorized: true, Desired: storage.Desired{
				Enabled: true, Addresses: []netip.Addr{netip.MustParseAddr("192.0.2.10")},
			}},
	}
	ref, err := edgeWorkReference(task, item.ID, state.PendingPlan())
	if err != nil {
		t.Fatal(err)
	}
	item.Input = &ref
	repo := &moveEdgeTestRepository{state: state}
	work := &Work{operator: &Operator{ingress: publicingress.New(repo, nil)}}
	wrongService := task
	wrongService.TargetID = ids.New(ids.KindService)
	if _, _, err := work.captured(t.Context(), wrongService, item); err == nil {
		t.Fatal("another Service could load the Move cutover")
	}
	otherItem := item
	otherItem.ID = ids.New(ids.KindWorkItem)
	if _, _, err := work.captured(t.Context(), task, otherItem); err == nil {
		t.Fatal("sibling Work could load the captured plan")
	}
	proof := ingressexecution.Report{Result: ingressexecution.Applied, PrivateEdge: &observed,
		Receipt: &ingressexecution.Receipt{RuntimeID: prior.RuntimeID, Digest: digest, Revision: 3}}
	attempt := workexecution.Attempt{StartedAt: &now, Direction: workexecution.Forward}
	if _, _, err := work.prepareResult(t.Context(), task, item, attempt, proof, ref, now); err == nil {
		t.Fatal("an unrelated receipt could settle the staged cutover")
	}
	proof.Receipt.Revision = state.Pending.Revision
	if _, _, err := work.prepareResult(t.Context(), task, item, attempt, proof, ref, now); err == nil {
		t.Fatal("Move returned an edge write without canonical promotion authority")
	}
	const promotionKey = "/test/serving"
	work.ConfigureMovePromotion(func(_ context.Context, state storage.State, receipt ingressexecution.Report,
		evidence workexecution.Input, at time.Time,
	) (workqueue.Change, error) {
		if state.HostID != host || *receipt.Receipt != *proof.Receipt || evidence != ref || !at.Equal(now) {
			t.Fatal("promotion received the wrong edge result")
		}
		return workqueue.Change{
			Mutations: []keyvalue.Mutation{
				{Type: keyvalue.MutationPut, Key: promotionKey, Value: []byte("destination")},
			},
		}, nil
	})
	change, settled, err := work.prepareResult(t.Context(), task, item, attempt, proof, ref, now)
	if err != nil || !settled.EffectsSettled || settled.Outcome != workexecution.Succeeded ||
		repo.next.HostID != host || repo.next.Move != repo.state.Move || repo.next.Pending != nil ||
		repo.next.Active == nil || repo.next.Active.Revision != proof.Receipt.Revision {
		t.Fatalf("exact receipt did not settle the edge on the Work Host and retain the Move: %v", err)
	}
	if len(change.Mutations) != 2 || change.Mutations[0].Key != storage.Key(host) ||
		change.Mutations[1].Key != promotionKey {
		t.Fatalf("edge and serving writes did not join: %+v", change.Mutations)
	}
}

type moveEdgeTestRepository struct {
	publicingress.Repository
	state storage.State
	next  storage.State
}

func (repo *moveEdgeTestRepository) Read(_ context.Context, hostID string) (storage.State, error) {
	if hostID != repo.state.HostID {
		return storage.State{}, conflict("unexpected edge Host")
	}
	return repo.state, nil
}

func (repo *moveEdgeTestRepository) PrepareReplace(
	_ context.Context,
	before, after storage.State,
	_ []keyvalue.Condition,
) (workqueue.Change, error) {
	if before.HostID != repo.state.HostID || before.Revision != repo.state.Revision {
		return workqueue.Change{}, conflict("unexpected edge replacement")
	}
	repo.next = after
	change := stateGuard(before)
	change.Mutations = []keyvalue.Mutation{
		{Type: keyvalue.MutationPut, Key: storage.Key(before.HostID), Value: []byte("edge")},
	}
	return change, nil
}
