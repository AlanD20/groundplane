package backingchange

import (
	"bytes"
	"context"
	"slices"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingpostgresruntime"
	backingrecords "github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

func (repository *Repository) readDirectPostgresReplicationRollback(
	ctx context.Context,
	ref AttemptRef,
	loaded snapshot,
	reviewID string,
	discardCandidateWrites bool,
) (PostgresRollbackSource, error) {
	var zero PostgresRollbackSource
	plan, cutover, view := loaded.state.Plan, loaded.state.Cutover, loaded.view
	if plan.Mode != change.Direct || plan.PriorRuntime == nil {
		return zero, invalidPostgresReplicationRollbackPublication()
	}
	published, err := repository.readPostgresReplicationRollbackPublication(ctx, ref, loaded)
	if err != nil {
		return zero, err
	}
	history := published.History
	defer clear(history.OriginalApplied)
	defer clear(history.OriginalPostgres)
	defer clear(published.Current.Artifact)
	defer clear(published.Applied.ComposeArtifact)
	restart := published.Runtime.RuntimeChange.RestartGrant
	fence := restart.OriginalGrant.Basis.Fence
	fenceProof, err := fence.Reference()
	if err != nil || fenceProof != cutover.Receipts[1].Proof {
		return zero, invalidPostgresReplicationRollbackPublication()
	}
	intent := fence.Intent
	pin, stopped, serving := intent.Original, restart.OriginalRetired, restart.OriginalGrant.Basis.Serving
	original, originalGuards, err := backingrecords.ReadDirectPostgresReplicationRollbackPredecessor(ctx,
		repository.store, backingrecords.PostgresReplicationWriterFenceSource{
			ProjectID: plan.BackingProject, EnvironmentID: plan.Environment, ServiceID: plan.Service,
			HostID: ref.Executor.HostID, Revision: view.Work.ReadRevision, Original: pin, TaskID: ref.TaskID,
			WorkID: ref.WorkID, WorkInput: cutover.Plan,
		}, intent)
	if err != nil {
		return zero, err
	}
	source, err := openDirectPostgresReplicationRollbackOriginal(published, original, loaded)
	if err != nil {
		return zero, err
	}
	rollback, err := change.PlanRollback(plan, cutover, change.RollbackRequest{ID: reviewID,
		Retained:               change.RuntimeGeneration{Runtime: *plan.PriorRuntime, VolumeID: plan.PriorVolume},
		DiscardCandidateWrites: discardCandidateWrites})
	if err != nil {
		return zero, err
	}
	source.ReadRevision, source.ForwardAttempt, source.ForwardTask = view.Work.ReadRevision, ref, view.Work.Task
	source.Plan, source.Forward, source.Cutover, source.Serving = rollback, plan, cutover, serving
	source.OriginalReplication = &pin
	source.OriginalReplicationFence = &fence
	source.replicationCleanup = published.Cleanup
	source.OriginalFence = PostgresFencePresent{ContainerID: stopped.ContainerID, StartedAt: stopped.StartedAt,
		FinishedAt: stopped.FinishedAt, Status: "exited", RestartDisabled: true, Storage: stopped.Storage}
	source.originalRetentionProof = restart.OriginalRetiredProof
	source.forwardPublicationProof = history.Proof
	desired, found, err := blueprints.ReadDesiredInputRevision(
		ctx,
		repository.store,
		plan.Environment,
		history.OriginalDesiredID,
		source.ReadRevision,
	)
	if err != nil {
		return zero, err
	}
	if !found || desired.Revision != history.OriginalDesiredRev ||
		desired.Record.RevisionID != history.OriginalDesiredID ||
		desired.Record.RenderGeneration != source.OriginalApplied.RenderGeneration {
		return zero, invalidPostgresReplicationRollbackPublication()
	}
	source.OriginalDesired = desired.Record
	retained, err := repository.readExact(
		ctx,
		source.ReadRevision,
		PostgresRetainedPhysicalKey(plan.Environment, plan.PriorVolume, ref.WorkID),
	)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(retained)
	_, retainedGuard, err := readPostgresRetainedOriginal(
		source,
		retained[0],
		view.Attempt.Revision,
		source.ReadRevision,
	)
	if err != nil {
		return zero, err
	}
	source.Conditions, err = JoinPostgresCredentialReadConditions(
		published.Conditions,
		originalGuards,
		[]keyvalue.Condition{
			retainedGuard, {Key: blueprints.EnvironmentBlueprintRootKey(plan.Environment, history.OriginalDesiredID), ModRevision: history.OriginalDesiredRev},
		},
	)
	return source, err
}

func openDirectPostgresReplicationRollbackOriginal(published publishedPostgresReplicationRollback,
	original change.DirectPredecessor, loaded snapshot,
) (PostgresRollbackSource, error) {
	var zero PostgresRollbackSource
	history, plan := published.History, loaded.state.Plan
	postgres, err := backingpostgresruntime.Decode(history.OriginalPostgres)
	if err != nil || postgres.EnvironmentID != plan.Environment || postgres.ServiceID != plan.Service ||
		postgres.LocalImageID != original.Target.ImageID || original.AppliedArtifactSHA256 != managedRollbackArtifactSHA(postgres.Artifact) ||
		original.ServingRevision >= loaded.state.LockRevision {
		return zero, invalidPostgresReplicationRollbackPublication()
	}
	applied, err := environmentprojection.DecodeEnvironmentComposeProjectionStorage(history.OriginalApplied)
	if err != nil || applied.EnvironmentID != plan.Environment || applied.RevisionID != history.OriginalDesiredID ||
		applied.RenderGeneration != original.Target.RenderGeneration || !bytes.Equal(applied.ComposeArtifact, postgres.Artifact) ||
		len(applied.DesiredServices) != 1 || applied.DesiredServices[0].Desired.ID != plan.Service ||
		len(
			published.Applied.DesiredServices,
		) != 1 || published.Applied.DesiredServices[0].Desired.Name != applied.DesiredServices[0].Desired.Name ||
		!slices.ContainsFunc(applied.Volumes, func(volume environmentprojection.EnvironmentVolumeIdentity) bool {
			return volume.ID == plan.PriorVolume && volume.Key == original.Target.DataVolumeKey
		}) {
		return zero, invalidPostgresReplicationRollbackPublication()
	}
	artifact, service, err := backingpostgresruntime.Select(postgres)
	if err != nil || artifact.GetArtifactId() != original.AppliedArtifactID ||
		artifact.GetAuthorizedVolumeDir() != original.AuthorizedVolumeDirectory || service.GetComposeName() != original.Target.ComposeName {
		return zero, invalidPostgresReplicationRollbackPublication()
	}
	if socket, err := postgres16protocol.SelectSocketVolume(artifact, service); err != nil || socket == nil {
		return zero, invalidPostgresReplicationRollbackPublication()
	}
	return PostgresRollbackSource{OriginalRuntime: original, OriginalApplied: applied, OriginalPostgres: postgres}, nil
}

func exactPostgresReplicationRollbackRetained(source PostgresRollbackSource, row PostgresRetainedPhysical) bool {
	return row.Action == workexecution.ActionUpdate && row.FenceProof == source.originalRetentionProof &&
		row.ServingProof == source.forwardPublicationProof &&
		row.Volume.Key == source.OriginalRuntime.Target.DataVolumeKey && row.VolumeDirectory == source.OriginalRuntime.AuthorizedVolumeDirectory &&
		row.ProjectID == source.Forward.BackingProject && row.EnvironmentID == source.Forward.Environment && row.ServiceID == source.Forward.Service &&
		row.ManagedPredecessor == nil
}
