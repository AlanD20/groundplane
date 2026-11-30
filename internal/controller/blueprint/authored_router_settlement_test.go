package blueprint

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprintunits"
	projectionrecord "github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/publicingress"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func TestAcceptedBlueprintRouteWithdrawalChecksCurrentHostClaim(t *testing.T) {
	envID, taskID, routeID := ids.New(ids.KindEnvironment), ids.New(ids.KindTask), ids.New(ids.KindRoute)
	owner := &routerSettlementFixture{environment: envID, blocked: true}
	service := &Service{repository: owner}
	const revision = 42
	snapshot := blueprintunits.Snapshot{EnvironmentID: envID, HeadTaskID: taskID, ReadRevision: revision}
	unit := blueprintunits.Unit{
		Target: blueprintunits.ResourceKey{Kind: ids.KindRoute, ID: routeID}, Removal: true,
	}
	view := workqueue.View{
		Task: workqueue.TaskSnapshot{Task: workexecution.Task{
			ID: taskID, Scope: workexecution.Scope{EnvironmentID: envID},
		}},
		Item:         workqueue.ItemSnapshot{Item: workexecution.Item{TargetID: routeID}},
		ReadRevision: revision,
	}
	at := time.Now().UTC()
	if _, err := service.PrepareDefinitionSettlement(t.Context(), view, unit, snapshot, at); !errors.Is(
		err, errs.New(errs.KindResourceInUse, ""),
	) || owner.settlements != 0 || owner.lastRevision != revision {
		t.Fatalf("claimed Route withdrawal reached settlement, calls=%d revision=%d err=%v",
			owner.settlements, owner.lastRevision, err)
	}
	owner.blocked = false
	change, err := service.PrepareDefinitionSettlement(t.Context(), view, unit, snapshot, at)
	want := keyvalue.Condition{Key: publicingress.EnvironmentRouterClaimKey(envID)}
	if err != nil || owner.settlements != 1 || !slices.Contains(change.Conditions, want) {
		t.Fatalf("unclaimed Route withdrawal lacks transaction fence: change=%#v calls=%d err=%v",
			change, owner.settlements, err)
	}
}

type routerSettlementFixture struct {
	environmentBlueprintRepository
	environment  string
	blocked      bool
	settlements  int
	lastRevision int64
}

func (fixture *routerSettlementFixture) RequireBlueprintRouterUnclaimed(
	_ context.Context, envID string, revision int64,
) (keyvalue.Condition, error) {
	fixture.lastRevision = revision
	if fixture.blocked || envID != fixture.environment {
		return keyvalue.Condition{}, errs.New(errs.KindResourceInUse, "Host publication owns this router")
	}
	return keyvalue.Condition{Key: publicingress.EnvironmentRouterClaimKey(envID)}, nil
}

func (fixture *routerSettlementFixture) PrepareBlueprintRouteOmission(
	context.Context, workqueue.View, blueprintunits.Unit, time.Time,
) (workqueue.Change, error) {
	fixture.settlements++
	return workqueue.Change{}, nil
}

func (*routerSettlementFixture) PrepareBlueprintRouteSettlement(
	context.Context, workqueue.View, blueprintunits.Unit, projectionrecord.EnvironmentRouteProjection, time.Time,
) (workqueue.Change, error) {
	return workqueue.Change{}, errs.New(errs.KindInternal, "unexpected Route addition")
}
