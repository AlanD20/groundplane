package gitreleasebridge

import (
	"errors"
	"testing"

	"github.com/AlanD20/groundplane/internal/controller/gitdelivery"
	"github.com/AlanD20/groundplane/internal/controller/releaseoperation"
	"github.com/AlanD20/groundplane/internal/controller/remoteimage"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/internal/core/release"
	"github.com/AlanD20/groundplane/internal/infra/etcd"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func TestManagedGitDeployPolicyRequiresStartupCompositionAndReversibleRollout(t *testing.T) {
	service := New(
		nil,
		&releaseoperation.Service{},
		&workqueue.Repository{},
		&etcd.ReleaseLedger{},
		&placementReadFixture{},
	)
	remote := Placement{Remote: true, servingSingletonRecreate: true,
		Desired: core.Service{Strategy: core.StrategyRecreate, Replicas: 1}}
	if err := service.EnableManagedGitDeploy(); err == nil {
		t.Fatal("startup enabled remote deployment without the managed Fetch owner")
	}
	if err := service.ConfigureManagedGitFetch(&remoteimage.Service{}); err != nil {
		t.Fatal(err)
	}
	if _, err := service.placementPolicy(remote); !errors.Is(err, errs.New(errs.KindStateConflict, "")) {
		t.Fatalf("managed Fetch composition alone opened remote Git deployment: %v", err)
	}
	local := Placement{Desired: core.Service{Strategy: core.StrategyBlueGreen, OnFailure: core.OnFailureLeaveActive}}
	retained := gitdelivery.RolloutPolicy{Strategy: release.StrategyBlueGreen, OnFailure: release.OnFailureLeaveActive}
	if policy, err := service.placementPolicy(local); err != nil || policy != retained {
		t.Fatalf("local rollout changed under the disabled remote gate: %+v, %v", policy, err)
	}
	if err := service.EnableManagedGitDeploy(); err != nil {
		t.Fatal(err)
	}
	accepted := gitdelivery.RolloutPolicy{Strategy: release.StrategyRecreate, OnFailure: release.OnFailureSwitchBack}
	if policy, err := service.placementPolicy(remote); err != nil || policy != accepted {
		t.Fatalf("composed singleton Recreate did not admit its captured rollout: %+v, %v", policy, err)
	}
	for name, changed := range map[string]Placement{
		"blue-green": {Remote: true, servingSingletonRecreate: true, Desired: core.Service{Strategy: core.StrategyBlueGreen}},
		"leave active": {Remote: true, servingSingletonRecreate: true,
			Desired: core.Service{Strategy: core.StrategyRecreate, OnFailure: core.OnFailureLeaveActive}},
		"multiple replicas": {Remote: true, servingSingletonRecreate: true,
			Desired: core.Service{Strategy: core.StrategyRecreate, Replicas: 2}},
		"unsupported incumbent": {Remote: true, Desired: core.Service{Strategy: core.StrategyRecreate}},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := service.placementPolicy(changed); !errors.Is(err, errs.New(errs.KindStateConflict, "")) {
				t.Fatalf("unsupported remote rollout reached build admission: %v", err)
			}
		})
	}
}
