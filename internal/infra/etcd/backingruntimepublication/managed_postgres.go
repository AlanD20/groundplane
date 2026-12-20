package backingruntimepublication

import (
	"context"
	"crypto/sha256"
	"encoding/hex"

	"github.com/AlanD20/groundplane/internal/infra/etcd/backingpostgresrelease"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingpostgresruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

// PrepareManagedPostgresInstallation publishes the three durable runtime
// records as one transaction fragment for authenticated creation completion.
// The caller joins the native attempt result and Environment readiness.
func PrepareManagedPostgresInstallation(
	ctx context.Context,
	storage CatalogReader,
	owner backingservices.BackupOwner,
	prepared environmentprojection.EnvironmentComposeProjection,
	installed backingservices.ManagedPostgresInstallation,
	envoyReadback []byte,
) (workqueue.Change, error) {
	var zero workqueue.Change
	plan := prepared.ManagedPostgresProvision
	attempt, topology := installed.InstalledBy, installed.Topology
	if ctx == nil || storage == nil || plan == nil || prepared.BackingRuntime != nil || attempt.FinishedAt == nil ||
		prepared.EnvironmentID != owner.EnvironmentID || prepared.RevisionID != attempt.TaskID ||
		owner.ServiceID != plan.ServiceID || owner.ProjectID != plan.ProjectID || !owner.OwnsRetainedVolume(topology.Primary.DataVolumeID, topology.Primary.DataVolumeKey) {
		return zero, invalidBackingAcknowledgement()
	}
	conditions, mutation, err := backingservices.PrepareManagedPostgresInstallation(owner, installed, envoyReadback)
	if err != nil {
		return zero, err
	}
	keep := false
	defer func() {
		if !keep {
			clear(mutation.Value)
		}
	}()
	releaseKey := backingpostgresrelease.Key(plan.EnvironmentID, plan.ServiceID)
	read, err := storage.GetMany(ctx, keyvalue.GetManyRequest{Keys: []string{releaseKey}, Revision: owner.ReadRevision})
	if err != nil {
		return zero, err
	}
	if read == nil || read.ReadRevision != owner.ReadRevision || len(read.Values) != 1 || read.Values[0] == nil {
		return zero, invalidBackingAcknowledgement()
	}
	defer keyvalue.ClearValues(read.Values)
	row := read.Values[0]
	release, err := backingpostgresrelease.Decode(row.Value)
	if err != nil || row.Key != releaseKey || row.ModRevision <= 0 || row.ModRevision > owner.ReadRevision ||
		release.EnvironmentID != plan.EnvironmentID || release.ServiceID != plan.ServiceID {
		return zero, invalidBackingAcknowledgement()
	}
	applied := environmentprojection.CloneEnvironmentComposeProjection(prepared)
	artifactDigest, releaseDigest := sha256.Sum256(applied.ComposeArtifact), sha256.Sum256(row.Value)
	applied.BackingRuntime = &environmentprojection.BackingRuntimeReceipt{
		ServiceID: plan.ServiceID, Adapter: "postgres", ArtifactSHA256: hex.EncodeToString(artifactDigest[:]),
		LocalImageID: topology.Primary.ImageID, ManagedReleaseSHA256: hex.EncodeToString(releaseDigest[:]),
		Attempt: attempt, AcknowledgedAt: *attempt.FinishedAt, RenderGeneration: topology.RenderGeneration,
		ManagedProvision: &environmentprojection.ManagedPostgresProvisionRuntime{
			Plan:     *applied.ManagedPostgresProvision,
			Topology: topology,
		},
	}
	current, err := backingpostgresruntime.FromProvisioning(applied)
	if err != nil || current.ToolsImage != release.Release.Image ||
		release.Release.DatabaseImage != applied.DesiredServices[0].Desired.Image {
		return zero, invalidBackingAcknowledgement()
	}
	runtime, err := backingpostgresruntime.Encode(current)
	if err != nil {
		return zero, err
	}
	projection, err := environmentprojection.EncodeEnvironmentComposeProjectionStorage(applied)
	if err != nil {
		clear(runtime)
		return zero, err
	}
	runtimeKey := backingpostgresruntime.Key(plan.EnvironmentID, plan.ServiceID)
	appliedKey := environmentprojection.EnvironmentComposeProjectionStorageKey(plan.EnvironmentID)
	keep = true
	return workqueue.Change{
		Conditions: append(conditions, keyvalue.Condition{Key: releaseKey, ModRevision: row.ModRevision},
			keyvalue.Condition{Key: runtimeKey}, keyvalue.Condition{Key: appliedKey}),
		Mutations: []keyvalue.Mutation{mutation, {Type: keyvalue.MutationPut, Key: runtimeKey, Value: runtime},
			{Type: keyvalue.MutationPut, Key: appliedKey, Value: projection}},
	}, nil
}
