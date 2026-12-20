package backingchange

import (
	"context"
	"slices"
	"strings"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"google.golang.org/protobuf/proto"
)

// PostgresRollbackInspectionMaterial contains private configuration bytes. It
// is separate from task assignment and may only travel to the exact running
// Agent. The channel must recheck Conditions with its own authenticated guards
// immediately before delivery and clear the bytes after sending.
type PostgresRollbackInspectionMaterial struct {
	CandidateRuntime []byte
	PriorRuntime     []byte
	OriginalArtifact []byte
	Conditions       []keyvalue.Condition
}

// ReadDirectPostgresRollbackInspectionMaterial reopens the configuration from
// the original forward replacement. A caller identifies the preflight with zero
// fence revision. Original artifact delivery requires the committed fence.
func (repository *Repository) ReadDirectPostgresRollbackInspectionMaterial(ctx context.Context, ref AttemptRef,
	revision, fenceRevision int64, original bool, at time.Time,
) (PostgresRollbackInspectionMaterial, error) {
	var zero PostgresRollbackInspectionMaterial
	loaded, err := repository.loadPostgresRollback(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	defer clear(loaded.source.OriginalPostgres.Artifact)
	if err := validatePostgresRollbackInspectionMaterial(loaded, fenceRevision, at); err != nil {
		return zero, err
	}
	claims, err := repository.work.ReadRunningClaimGuards(ctx, loaded.view)
	if err != nil {
		return zero, err
	}
	if original {
		if fenceRevision == 0 {
			return zero, conflict("PostgreSQL rollback retained artifact requires the committed candidate fence")
		}
		return PostgresRollbackInspectionMaterial{
			OriginalArtifact: slices.Clone(loaded.source.OriginalPostgres.Artifact),
			Conditions:       slices.Concat(loaded.guards, claims),
		}, nil
	}
	if loaded.source.Forward.Operation == change.ChangeRuntime {
		return repository.readDirectPostgresReplicationRollbackInspection(ctx, loaded, revision, claims)
	}
	inputs, inputsGuard, err := repository.ReadInstanceInputs(ctx, loaded.source.ForwardAttempt, revision)
	if err != nil {
		return zero, err
	}
	defer clear(inputs.Artifact)
	defer clear(inputs.PriorAbsence)
	return PostgresRollbackInspectionMaterial{CandidateRuntime: inputs.Runtime, PriorRuntime: inputs.PriorRuntime,
		Conditions: slices.Concat(loaded.guards, claims, []keyvalue.Condition{inputsGuard})}, nil
}

func (repository *Repository) readDirectPostgresReplicationRollbackInspection(ctx context.Context,
	loaded postgresRollbackSnapshot, revision int64, claims []keyvalue.Condition,
) (PostgresRollbackInspectionMaterial, error) {
	var zero PostgresRollbackInspectionMaterial
	source := loaded.source
	prior, err := repository.load(ctx, source.ForwardAttempt, revision)
	if err != nil {
		return zero, err
	}
	runtime, runtimeGuards, err := repository.readReviewedPostgresReplicationRuntimeInput(
		ctx,
		source.ForwardAttempt,
		revision,
		prior,
	)
	if err != nil {
		return zero, err
	}
	guards, err := JoinPostgresCredentialReadConditions(loaded.guards, claims, runtimeGuards)
	if err != nil {
		return zero, err
	}
	plan := source.Forward
	root, found := strings.CutSuffix(
		source.OriginalRuntime.AuthorizedVolumeDirectory,
		"/platform/"+plan.BackingProject+"/"+plan.Environment,
	)
	if !found {
		return zero, invalidPostgresReplicationRollbackPublication()
	}
	predecessor, err := executionplan.EncodePostgresRollbackOriginalPredecessor(source.OriginalRuntime, root)
	if err != nil {
		return zero, err
	}
	candidate, err := (proto.MarshalOptions{Deterministic: true}).Marshal(runtime)
	if err != nil {
		clear(predecessor)
		return zero, err
	}
	return PostgresRollbackInspectionMaterial{
		CandidateRuntime: candidate,
		PriorRuntime:     predecessor,
		Conditions:       guards,
	}, nil
}

func validatePostgresRollbackInspectionMaterial(
	loaded postgresRollbackSnapshot,
	fenceRevision int64,
	at time.Time,
) error {
	view := loaded.view
	attempt := view.Attempt.Attempt
	if attempt.StartedAt == nil || view.Work.Item.Item.Phase != workexecution.Running ||
		!backupruntime.ValidBackupRuntimeInstant(at) || at.Before(*attempt.StartedAt) || !at.Before(attempt.Deadline) ||
		!at.Before(view.Work.Task.Task.Deadline) {
		return conflict("PostgreSQL rollback inspection material requires its running Agent assignment")
	}
	if fenceRevision < 0 || fenceRevision != loaded.fenceRevision || (fenceRevision > 0 && loaded.receipt == nil) {
		return conflict("PostgreSQL rollback inspection material does not match the current fence revision")
	}
	return nil
}
