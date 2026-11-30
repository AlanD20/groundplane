package gitdelivery

import (
	"context"
	"errors"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/core/release"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func TestManagedGitAdmissionRequiresEnabledExactRolloutBeforeDispatch(t *testing.T) {
	previous := &testReleases{placement: Placement{
		HostID: ids.New(ids.KindHost), ServingReleaseID: ids.New(ids.KindDeployment), Remote: true,
	}}
	service, binding, github := testService(t, previous)
	native := &readyGitReleases{Releases: previous, enabled: true,
		policy: RolloutPolicy{Strategy: release.StrategyRecreate, OnFailure: release.OnFailureLeaveActive}}
	service.releases = native
	if _, err := service.Begin(t.Context(), binding.ServiceID, StartInput{IdempotencyKey: "leave-active"}); !errors.Is(
		err,
		errs.New(errs.KindStateConflict, ""),
	) {
		t.Fatalf("unsupported policy reached build admission: %v", err)
	}
	native.policy.OnFailure = release.OnFailureSwitchBack
	run, err := service.Begin(t.Context(), binding.ServiceID, StartInput{IdempotencyKey: "reversible"})
	if err != nil || run.Placement != previous.placement || run.Policy != native.policy {
		t.Fatalf("composed remote Git run did not capture its exact target and policy: %v", err)
	}
	native.enabled = false
	settled, err := service.Advance(t.Context(), run.ID)
	if err != nil || settled.Phase != Failed || github.dispatches != 0 {
		t.Fatalf("remote Run dispatched after startup authority closed: %v, %v", settled.Phase, err)
	}
}

type readyGitReleases struct {
	Releases
	enabled bool
	policy  RolloutPolicy
}

func (native *readyGitReleases) ManagedGitDeployEnabled() bool { return native.enabled }

func (native *readyGitReleases) Policy(ctx context.Context, target Target) (
	RolloutPolicy, Placement, []keyvalue.Condition, error,
) {
	_, placement, guards, err := native.Releases.Policy(ctx, target)
	return native.policy, placement, guards, err
}

// RUN-13 preserves exact target placement when a build is queued. A Move before
// dispatch cannot send a workflow or create a native Task for another Host.
func TestGitPlacementChangePreventsDispatch(t *testing.T) {
	ctx := t.Context()
	native := &testReleases{
		placement: Placement{HostID: ids.New(ids.KindHost), ServingReleaseID: ids.New(ids.KindDeployment)},
	}
	service, binding, github := testService(t, native)
	run, err := service.Begin(ctx, binding.ServiceID, StartInput{IdempotencyKey: "local"})
	if err != nil || run.Placement != native.placement {
		t.Fatalf("Git run did not capture placement: %v", err)
	}
	store := service.repository.store.(*testStore)
	record, companion := store.lookup(runKey(run.ID)), store.lookup(placementKey(run.ID))
	if record == nil || companion == nil || record.ModRevision != companion.ModRevision {
		t.Fatal("run and placement were not admitted in the same transaction")
	}
	if predecessor, err := decodeRun(record, run.ID); err != nil || predecessor.Placement != (Placement{}) {
		t.Fatalf("durable run cannot be read by the predecessor: %v", err)
	}
	if placed, err := service.Get(ctx, binding.ServiceID, run.ID); err != nil || placed.Placement != native.placement {
		t.Fatalf("coordinator did not join durable placement: %v", err)
	}
	native.placement = Placement{
		HostID:           ids.New(ids.KindHost),
		ServingReleaseID: ids.New(ids.KindDeployment),
		Remote:           true,
	}
	settled, err := service.Advance(ctx, run.ID)
	if err != nil || settled.Phase != Failed || settled.Placement != run.Placement || github.dispatches != 0 {
		t.Fatalf("changed placement did not prevent dispatch: phase %s, dispatches %d, error %v",
			settled.Phase, github.dispatches, err)
	}
	if _, err := service.Begin(ctx, binding.ServiceID, StartInput{IdempotencyKey: "remote"}); !errors.Is(
		err,
		errs.New(errs.KindStateConflict, ""),
	) {
		t.Fatalf("remote delivery was accepted without verified traffic cutover: %v", err)
	}
}

// RUN-13 must recover accepted native Fetch after a lost response even after
// placement changes, without letting the old run submit a new Fetch or Deploy.
func TestGitPlacementChangeReconcilesAcceptedFetch(t *testing.T) {
	ctx := t.Context()
	native := &testReleases{fetchReceiptID: ids.New(ids.KindTask)}
	service, binding, _ := testService(t, native)
	run, err := service.Begin(ctx, binding.ServiceID, StartInput{IdempotencyKey: "initial"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := service.Advance(ctx, run.ID); !errs.IsRetryable(err) {
		t.Fatalf("lost dispatch response: %v", err)
	}
	for _, phase := range []Phase{Building, AwaitingApproval} {
		step, err := service.Advance(ctx, run.ID)
		if err != nil || step.Phase != phase {
			t.Fatalf("advance to %s: phase %s, error %v", phase, step.Phase, err)
		}
	}
	if _, err := service.Approve(ctx, binding.ServiceID, run.ID); err != nil {
		t.Fatal(err)
	}
	native.placement = Placement{
		HostID:           ids.New(ids.KindHost),
		ServingReleaseID: ids.New(ids.KindDeployment),
		Remote:           true,
	}
	fetching, err := service.Advance(ctx, run.ID)
	if err != nil || fetching.Phase != Fetching || fetching.FetchTaskID != native.fetchReceiptID ||
		native.fetches != 0 {
		t.Fatalf("lost accepted Fetch was not replayed exactly: phase %s, new Fetches %d, error %v",
			fetching.Phase, native.fetches, err)
	}
	for _, phase := range []Phase{DeployPending, Failed} {
		step, err := service.Advance(ctx, run.ID)
		if err != nil || step.Phase != phase || native.deploys != 0 {
			t.Fatalf("changed placement advanced Deploy: phase %s, Deploys %d, error %v",
				step.Phase, native.deploys, err)
		}
	}
}
