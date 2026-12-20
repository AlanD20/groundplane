package backingchange

import (
	"context"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func (repository *Repository) prepareManagedPostgresRollbackRetention(
	ctx context.Context,
	ref AttemptRef,
	bound managedPostgresRollbackAssignment,
	assignment executionplan.ManagedPostgresRollbackAssignment,
	terminal workexecution.Attempt,
	volumeDir string,
) (workqueue.Change, error) {
	var zero workqueue.Change
	source, revision := bound.source, bound.view.Work.ReadRevision
	plan, current := source.Forward, source.Current
	key := PostgresRetainedPhysicalKey(plan.Environment, plan.PriorVolume, source.ForwardAttempt.WorkID)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	retained, err := decode[PostgresRetainedPhysical](postgresRetainedPhysicalKind, rows[0], key, revision)
	guard := keyvalue.Condition{Key: key, ModRevision: rollbackOptionalRevision(rows[0])}
	servingProof := source.Cutover.Receipts[len(source.Cutover.Receipts)-1].Proof
	if plan.Operation == change.ChangeRuntime {
		servingProof = source.TerminalProof
	}
	if err != nil || rows[0].Version != 1 ||
		!matchesManagedPostgresRollbackRetained(source, retained, source.OriginalFence,
			servingProof, volumeDir) {
		return zero, conflict(
			"Managed PostgreSQL rollback cannot reactivate a different or expired retained generation",
		)
	}
	if assignment.Fenced == nil || terminal.FinishedAt == nil || terminal.Result == nil ||
		assignment.Fenced.Candidate.ContainerID != current.Primary.ContainerID || assignment.Fenced.Candidate.Storage != current.PrimaryStorage {
		return zero, conflict("Managed PostgreSQL rollback retention requires the exact stopped replacement")
	}
	fence := assignment.Fenced.Candidate
	record := PostgresRetainedPhysical{
		RetiredBy:              ref,
		Action:                 workexecution.ActionRollback,
		ForwardTaskID:          source.ForwardAttempt.TaskID,
		ApprovedPlan:           terminal.Input,
		ServingProof:           *terminal.Result,
		FenceProof:             assignment.FenceProof,
		PublishedAt:            *terminal.FinishedAt,
		ProjectID:              plan.BackingProject,
		EnvironmentID:          plan.Environment,
		ServiceID:              plan.Service,
		VolumeDirectory:        volumeDir,
		ServingVolumeAtCutover: plan.PriorVolume,
		ArtifactSHA256:         current.PrimaryArtifactSHA256,
		Volume: change.RetainedPredecessorVolume{
			ID:  current.Primary.DataVolumeID,
			Key: current.Primary.DataVolumeKey,
		},
		Runtime:            &current.Primary,
		ManagedPredecessor: &current,
		Fence: &PostgresFencePresent{
			ContainerID:     fence.ContainerID,
			StartedAt:       fence.StartedAt,
			FinishedAt:      fence.FinishedAt,
			Storage:         fence.Storage,
			Status:          "exited",
			RestartDisabled: true,
		},
	}
	publication, err := postgresRetainedOwnerPublication(record)
	if err != nil {
		return zero, err
	}
	retained.ReactivatedBy, retained.ReactivationProof = &ref, terminal.Result
	if err := retained.validate(); err != nil {
		keyvalue.ClearMutationValues(publication.Mutations)
		return zero, err
	}
	raw, err := encode(postgresRetainedPhysicalKind, retained)
	if err != nil {
		keyvalue.ClearMutationValues(publication.Mutations)
		return zero, err
	}
	publication.Conditions = append(publication.Conditions, guard)
	publication.Mutations = append(
		publication.Mutations,
		keyvalue.Mutation{Type: keyvalue.MutationPut, Key: key, Value: raw},
	)
	return publication, nil
}
