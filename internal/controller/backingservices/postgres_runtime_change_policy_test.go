package backingservices

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"slices"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/hostplacement"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingpostgresrelease"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingpostgresruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hostbindings"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

func TestPostgresRuntimeChangeSlotPolicyPinsIncumbentTools(t *testing.T) {
	fixture := newInstanceRestoreReviewFixture(t, "postgres")
	owner, profile := fixture.selection.Owner, fixture.profile
	volume := profile.Service.Mounts[0].Volume
	owner.Volumes = []environmentprojection.EnvironmentVolumeIdentity{
		{ID: volume, Key: managedBackingVolumeKey(volume)},
	}
	runtime, live := managedPostgresAdoptionRuntimeFixture(t, owner, profile)
	installation, _ := managedPostgresCreationFixture(t)
	catalog := installation.Tools
	catalog.Image, catalog.Images[0].RepositoryDigest = runtime.ToolsImage, runtime.ToolsImage
	catalog.DatabaseImage = profile.Image.SelectedReference()
	release, err := backingpostgresrelease.New(owner.EnvironmentID, owner.ServiceID, catalog)
	if err != nil {
		t.Fatal(err)
	}
	catalogBytes, err := backingpostgresrelease.Encode(release)
	if err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256(catalogBytes)
	runtime.CatalogSHA256 = hex.EncodeToString(digest[:])
	runtime.Provisioning.ManagedReleaseSHA256 = runtime.CatalogSHA256
	runtimeBytes, err := backingpostgresruntime.Encode(runtime)
	if err != nil {
		t.Fatal(err)
	}
	applied, workload, err := backingpostgresruntime.Select(runtime)
	if err != nil {
		t.Fatal(err)
	}
	runtimeKey := backingpostgresruntime.Key(owner.EnvironmentID, owner.ServiceID)
	catalogKey := backingpostgresrelease.Key(owner.EnvironmentID, owner.ServiceID)
	runtimeGuard := keyvalue.Condition{Key: runtimeKey, ModRevision: 4}
	identity := runtime.Provisioning.Attempt.Executor
	primary := PostgresRuntimeChangePrimary{Applied: applied,
		Source: backingchange.PostgresReplicationRuntimePin{
			Target: backingchange.FenceTarget{Engine: backingchange.Postgres,
				ContainerID: live.ContainerID, StartedAt: live.StartedAt, ImageID: runtime.LocalImageID,
				ProjectID: owner.ProjectID, EnvironmentID: owner.EnvironmentID, ServiceID: owner.ServiceID,
				ComposeName: workload.GetComposeName(), AppliedPlanID: runtime.Provisioning.Attempt.Input.ID,
				RenderGeneration: profile.RenderGeneration, DataVolumeID: volume, DataVolumeKey: owner.Volumes[0].Key,
				RestartPolicy: live.RestartPolicy},
			Storage: backingchange.PostgresStorageIdentity{Device: 1, Inode: 2}, ConfigHash: strings.Repeat("c", 64),
		},
		Placement: hostplacement.Snapshot{Identity: identity, ReadRevision: owner.ReadRevision,
			Placement: workexecution.Placement{Executor: workexecution.Agent, HostID: identity.HostID},
			Platform:  hostbindings.Platform{HostID: identity.HostID, OS: "linux", Architecture: "amd64"}},
		Conditions: []keyvalue.Condition{runtimeGuard},
	}
	sealed, err := primary.Source.Reference(ids.New(ids.KindPlan))
	if err != nil {
		t.Fatal(err)
	}
	plan := backingchange.Plan{
		ID:             ids.New(ids.KindPlan),
		Operation:      backingchange.ChangeRuntime,
		Mode:           backingchange.Direct,
		Service:        owner.ServiceID,
		BackingProject: owner.ProjectID,
		Environment:    owner.EnvironmentID,
		PriorRuntime:   &sealed.Runtime,
		PriorVolume:    sealed.VolumeID,
	}
	store := testReplacementCatalogStore(
		func(_ context.Context, request keyvalue.GetManyRequest) (*keyvalue.GetManyResult, error) {
			if !slices.Equal(request.Keys, []string{runtimeKey, catalogKey}) || request.Revision != owner.ReadRevision {
				t.Fatal("review read catalog outside the acknowledged primary revision")
			}
			return &keyvalue.GetManyResult{ReadRevision: owner.ReadRevision, Values: []*keyvalue.KeyValue{
				{Key: runtimeKey, ModRevision: 4, Version: 2, Value: bytes.Clone(runtimeBytes)},
				{Key: catalogKey, ModRevision: 3, Version: 1, Value: bytes.Clone(catalogBytes)},
			}}, nil
		},
	)
	slot, guards, err := ReadPostgresRuntimeChangeSlotPolicy(t.Context(), store, plan, primary)
	if err != nil || slot.Source != primary.Source || slot.AllocationNonce == ([16]byte{}) ||
		slot.SeedTools != catalog.Images[0] ||
		slot.MaximumRetainedWALBytes != 1<<30 ||
		!slices.Equal(guards, []keyvalue.Condition{runtimeGuard, {Key: catalogKey, ModRevision: 3}}) {
		t.Fatalf("review did not pin the incumbent host's tools and WAL budget: %v", err)
	}
	replayed, _, err := ReadPostgresRuntimeChangeSlotPolicy(t.Context(), store, plan, primary)
	if err != nil || replayed.AllocationNonce != slot.AllocationNonce {
		t.Fatal("same review allocated a different slot nonce")
	}
	plan.ID = ids.New(ids.KindPlan)
	newReview, _, err := ReadPostgresRuntimeChangeSlotPolicy(t.Context(), store, plan, primary)
	if err != nil || newReview.AllocationNonce == slot.AllocationNonce {
		t.Fatal("a fresh review reused the previous slot nonce")
	}
	wrong := primary
	wrong.Placement.Platform.Architecture = "arm64"
	if _, _, err := ReadPostgresRuntimeChangeSlotPolicy(t.Context(), store, plan, wrong); err == nil {
		t.Fatal("a mismatched host platform selected seed tools")
	}
	release.Release.Images[0].Manifest.PSQLSHA256 = strings.Repeat("d", 64)
	catalogBytes, err = backingpostgresrelease.Encode(release)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := ReadPostgresRuntimeChangeSlotPolicy(t.Context(), store, plan, primary); err == nil {
		t.Fatal("a different release manifest under the same image reference was accepted")
	}
}
