package backupruntime

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type PostgresRollbackFenceGrant struct {
	Attempt       workexecution.Attempt
	Cutover       backingchange.RollbackCutover
	GrantRevision int64
	// ReplayOnly records replay of the step grant. Each host action still
	// requires its own separate, first committed admission.
	ReplayOnly bool
}

type PostgresRollbackFenceMutation struct {
	Attempt       workexecution.Attempt
	Effect        backingchange.RollbackEffect
	GrantRevision int64
	Action        backingfence.Action
	Candidate     executionplan.StartedBackingPostgresCandidate
}

type PostgresRollbackFenceObservation struct {
	GrantRevision int64
	ObservedAt    time.Time
	Original      backingfence.Observation
	OriginalData  backingchange.PostgresStorageIdentity
	Candidate     backingfence.Observation
	CandidateData backingchange.PostgresStorageIdentity
}

// FenceDirectPostgresRollback runs only under the assigned Agent's
// authenticated FenceCurrent grant and the held Backing lifecycle claim.
// The action owner returns true only after committing a new admission to the
// Controller. On reconnect the Agent can request the next missing action;
// previously admitted actions stay inspection-only.
func FenceDirectPostgresRollback(ctx context.Context, input composehelper.PostgresRollbackInspectionInput,
	grant PostgresRollbackFenceGrant, admit func(context.Context, PostgresRollbackFenceMutation) (bool, error),
) (PostgresRollbackFenceObservation, error) {
	var zero PostgresRollbackFenceObservation
	attempt, pending, at := grant.Attempt, grant.Cutover.Pending, time.Now().UTC()
	if ctx == nil || admit == nil || grant.GrantRevision <= 0 ||
		attempt.Validate() != nil || attempt.Direction != workexecution.Forward || attempt.Executor.Executor != workexecution.Agent ||
		attempt.Executor.HostID != input.HostID || attempt.Input != grant.Cutover.Plan || attempt.StartedAt == nil ||
		attempt.FinishedAt != nil || at.Before(*attempt.StartedAt) || !at.Before(attempt.Deadline) ||
		grant.Cutover.Validate(input.Rollback) != nil || pending == nil || pending.Step != backingchange.FenceCurrent ||
		pending.Sequence != 1 || pending.Target != input.Rollback.Candidate {
		return zero, invalidPostgresRollbackFenceGrant()
	}
	ctx, cancel := context.WithDeadline(ctx, attempt.Deadline)
	defer cancel()
	current := input.Serving.Observation.Candidate
	admission := func(ctx context.Context, action backingfence.Action, target backingchange.FenceTarget) (bool, error) {
		if action != backingfence.DisableRestart && action != backingfence.RequestShutdown ||
			target.ContainerID != current.Prepared.ContainerID || target.ImageID != current.Prepared.LocalImageID ||
			target.DataVolumeID != current.Prepared.DataVolumeID || !target.StartedAt.Equal(current.StartedAt) {
			return false, invalidPostgresRollbackFenceGrant()
		}
		return admit(ctx, PostgresRollbackFenceMutation{Attempt: attempt, Effect: *pending,
			GrantRevision: grant.GrantRevision, Action: action, Candidate: current})
	}
	proof, err := composehelper.FenceDirectPostgresRollbackCandidate(ctx, input, grant.ReplayOnly, admission)
	if err != nil {
		return zero, err
	}
	observedAt := time.Now().UTC()
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	if proof.Candidate.FinishedAt.Before(*attempt.StartedAt) || proof.Candidate.FinishedAt.After(observedAt) ||
		!observedAt.Before(attempt.Deadline) {
		return zero, invalidPostgresRollbackFenceGrant()
	}
	return PostgresRollbackFenceObservation{GrantRevision: grant.GrantRevision, ObservedAt: observedAt,
		Original: proof.Original, OriginalData: proof.OriginalData, Candidate: proof.Candidate, CandidateData: proof.CandidateData}, nil
}

func invalidPostgresRollbackFenceGrant() error {
	return errs.New(
		errs.KindStateConflict,
		"Direct PostgreSQL rollback candidate fence differs from its active Agent grant",
	)
}
