package etcd

import (
	"strings"
	"testing"
	"time"

	buildversion "github.com/AlanD20/groundplane/internal/common/version"
	"github.com/AlanD20/groundplane/internal/infra/etcd/gitgroupauthority"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/runners"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func TestRunnerRuntimeRefreshAdvancesAuthorityOnlyWhenRuntimeChanges(t *testing.T) {
	ctx := t.Context()
	store, repository, tenantID, projectID := newRunnerRepositoryFixture(t)
	desired := runnerTestDesired(920, runners.RunnerOwnerProject, projectID, tenantID)
	fixture, err := prepareRunnerCreationFixture(
		t, repository, runnerTestAllocationConfig(), desired, 921, "runner-runtime-refresh",
	)
	if err != nil {
		t.Fatal(err)
	}
	fixture.publish(t, repository)
	lifecycle := fixture.source.Runner().RunnerLifecycleRecord
	lifecycle.ProvisioningState = runners.RunnerProvisioningReady
	lifecycle.ContainerID = strings.Repeat("a", 64)
	lifecycle.Software = buildversion.ContainerIdentity{
		Image: desired.ImageRef, ConfigDigest: "sha256:" + strings.Repeat("b", 64),
	}
	lifecycleValue, err := runners.EncodeRunnerLifecycleRecord(lifecycle)
	if err != nil {
		t.Fatal(err)
	}
	ownership := runnerTestRuntimeOwnership(desired.ID, lifecycle.RuntimeEpoch)
	ownershipValue, err := runners.EncodeRunnerRuntimeOwnership(ownership)
	if err != nil {
		t.Fatal(err)
	}
	seeded, err := store.Transact(ctx, nil, []keyvalue.Mutation{
		{Type: keyvalue.MutationPut, Key: runners.RunnerLifecycleKey(desired.ID), Value: lifecycleValue},
		{Type: keyvalue.MutationPut, Key: runners.RunnerRuntimeOwnershipKey(desired.ID), Value: ownershipValue},
	})
	if err != nil || !seeded.Succeeded {
		t.Fatalf("seed ready runtime: %v", err)
	}
	current, err := repository.GetRunner(ctx, desired.ID)
	if err != nil {
		t.Fatal(err)
	}
	prior, found, err := repository.GetRunnerRuntimeOwnership(ctx, desired.ID)
	if err != nil || !found {
		t.Fatalf("read initial ownership: %v", err)
	}
	epochKey := gitgroupauthority.Tenant(tenantID).Key()
	epoch := keyvalue.RevisionOf(mustOptionalKey(t, store, epochKey))
	observation := runners.RunnerObservationRecord{RunnerID: desired.ID, Online: true, ObservedAt: runnerStorageTime()}
	if err := repository.RefreshRuntime(ctx, current, prior, lifecycle.ContainerID, ownership, observation); err != nil {
		t.Fatal(err)
	}
	unchanged, found, err := repository.GetRunnerRuntimeOwnership(ctx, desired.ID)
	if err != nil || !found || unchanged.Revision != prior.Revision || unchanged.Record != ownership ||
		keyvalue.RevisionOf(mustOptionalKey(t, store, epochKey)) != epoch {
		t.Fatalf("unchanged runtime advanced its authority: %#v, %v", unchanged, err)
	}
	first, found, err := repository.GetRunnerObservation(ctx, desired.ID)
	if err != nil || !found || first.Record != observation || first.Revision <= prior.Revision {
		t.Fatalf("unchanged runtime did not publish its observation: %#v, %v", first, err)
	}
	changed := ownership
	changed.SocketInode++
	observation.ObservedAt = observation.ObservedAt.Add(15 * time.Second)
	if err := repository.RefreshRuntime(ctx, current, prior, lifecycle.ContainerID, changed, observation); err != nil {
		t.Fatal(err)
	}
	next, found, err := repository.GetRunnerRuntimeOwnership(ctx, desired.ID)
	if err != nil || !found || next.Record != changed || next.Revision <= first.Revision ||
		keyvalue.RevisionOf(mustOptionalKey(t, store, epochKey)) != next.Revision {
		t.Fatalf("replacement socket did not advance its authority: %#v, %v", next, err)
	}
	after, found, err := repository.GetRunnerObservation(ctx, desired.ID)
	if err != nil || !found || after.Record != observation || after.Revision != next.Revision {
		t.Fatalf("socket change and observation did not settle together: %#v, %v", after, err)
	}
	observation.ObservedAt = observation.ObservedAt.Add(15 * time.Second)
	err = repository.RefreshRuntime(ctx, current, prior, lifecycle.ContainerID, ownership, observation)
	if kind, _ := errs.KindOf(err); kind != errs.KindStateConflict {
		t.Fatalf("stale ownership refresh: %v", err)
	}
	final, found, err := repository.GetRunnerObservation(ctx, desired.ID)
	if err != nil || !found || final.Revision != after.Revision || final.Record != after.Record {
		t.Fatalf("stale refresh changed the observation: %#v, %v", final, err)
	}
}
