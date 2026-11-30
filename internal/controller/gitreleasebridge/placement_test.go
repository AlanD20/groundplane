package gitreleasebridge

import (
	"context"
	"errors"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/gitdelivery"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hostbindings"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/releasequeries"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/internal/infra/serviceruntimerecord"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// RUN-13 must refuse new delivery once a Move holds its Environment, including
// a Move that acquires the reservation after capture but before admission.
func TestGitPlacementFencesMoveReservation(t *testing.T) {
	ctx := t.Context()
	target := gitdelivery.Target{
		TenantID:      "tnt_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		ProjectID:     "prj_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		EnvironmentID: "env_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		ServiceID:     "svc_01ARZ3NDEKTSV4RRFFQ69G5FAV",
	}
	scope := releasequeries.ReleasePlanningScope{ReadRevision: 10}
	scope.Tenant.Revision = 2
	scope.Project.Revision = 3
	scope.Environment.Revision = 4
	scope.Compose.Revision = 5
	scope.EnvironmentEpochRevision = 6
	store := placementReadFixture{revision: 10, values: map[string]int64{
		hierarchy.TenantKey(target.TenantID):                         2,
		hierarchy.ProjectKey(target.ProjectID):                       3,
		hierarchy.EnvironmentKey(target.EnvironmentID):               4,
		blueprints.EnvironmentBlueprintHeadKey(target.EnvironmentID): 5,
		hierarchy.EnvironmentMutationEpochKey(target.EnvironmentID):  6,
		hostbindings.LocalIdentityKey():                              7,
	}}
	conditions, err := placementConditions(ctx, &store, target, scope, 0, 7)
	if err != nil || !store.canCommit(conditions) {
		t.Fatalf("could not capture an unreserved Environment: %v", err)
	}
	reservationKey := workqueue.TaskReservationKey(workexecution.Claim{ScopeID: target.EnvironmentID})
	store.revision++
	store.values[reservationKey] = store.revision
	if store.canCommit(conditions) {
		t.Fatal("placement captured before Move still authorizes admission")
	}
	scope.ReadRevision = store.revision
	if _, err := placementConditions(ctx, &store, target, scope, 0, 7); !errors.Is(
		err, errs.New(errs.KindResourceInUse, ""),
	) {
		t.Fatalf("placement did not refuse an existing reservation: %v", err)
	}
}

// RUN-13 requires an exact image on the Host selected from durable runtime
// evidence. Missing serving history alone cannot authorize local placement.
func TestGitFirstPlacementRequiresExactRuntimeAbsence(t *testing.T) {
	ctx := t.Context()
	const serviceID = "svc_01ARZ3NDEKTSV4RRFFQ69G5FAV"
	store := placementReadFixture{revision: 10, values: map[string]int64{}}
	condition, err := readUnplacedRuntime(ctx, &store, serviceID, 10)
	if err != nil || !store.canCommit([]keyvalue.Condition{condition}) {
		t.Fatalf("could not prove absent runtime: %v", err)
	}
	store.revision++
	store.values[serviceruntimerecord.Key(serviceID)] = store.revision
	if store.canCommit([]keyvalue.Condition{condition}) {
		t.Fatal("first placement could commit over a newly acknowledged runtime")
	}
	if _, err := readUnplacedRuntime(ctx, &store, serviceID, 11); !errors.Is(
		err, errs.New(errs.KindResourceInUse, ""),
	) {
		t.Fatalf("first placement accepted an acknowledged runtime: %v", err)
	}
	if _, err := readUnplacedRuntime(ctx, &store, serviceID, 10); !errors.Is(
		err, errs.New(errs.KindStateConflict, ""),
	) {
		t.Fatalf("first placement accepted a read from another revision: %v", err)
	}
}

type placementReadFixture struct {
	revision int64
	values   map[string]int64
}

func (store *placementReadFixture) GetMany(_ context.Context,
	request keyvalue.GetManyRequest,
) (*keyvalue.GetManyResult, error) {
	values := make([]*keyvalue.KeyValue, len(request.Keys))
	for index, key := range request.Keys {
		if revision := store.values[key]; revision > 0 {
			values[index] = &keyvalue.KeyValue{Key: key, ModRevision: revision}
		}
	}
	return &keyvalue.GetManyResult{ReadRevision: store.revision, Values: values}, nil
}

func (store *placementReadFixture) canCommit(conditions []keyvalue.Condition) bool {
	for _, condition := range conditions {
		if store.values[condition.Key] != condition.ModRevision {
			return false
		}
	}
	return true
}
