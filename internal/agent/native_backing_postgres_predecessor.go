package agent

import (
	"context"

	"github.com/AlanD20/groundplane/internal/agent/backupruntime"
	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelpercontainer"
	"github.com/AlanD20/groundplane/internal/infra/docker/pginstancebackup"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// FenceDirectPostgresOriginal admits only the next exact native effect. Any
// Docker call needs its own fresh durable admission, so a replay can only
// observe progress and never dispatch a second action.
func (exchange *nativeExchange) FenceDirectPostgresOriginal(
	ctx context.Context,
	assignment *agentpb.BackingChangeAssignment,
	started workexecution.Attempt,
	verified verifiedPostgresCandidate,
	volumeRoot string,
	compose *composehelpercontainer.Executor,
) (backingchange.Receipt, error) {
	bound, err := executionplan.OpenBackingChangeAssignment(assignment, exchange.identity)
	if err != nil {
		return backingchange.Receipt{}, err
	}
	candidate, dormant := verified.Receipt, verified.Dormant
	if ctx == nil || started.StartedAt == nil || !workexecution.SameAssignment(bound.Attempt, started) ||
		bound.Plan.Mode != backingchange.Direct || candidate.Effect.Step != backingchange.VerifyCandidate ||
		executionplan.ValidatePostgresBackingRestoreArtifact(bound.Plan, bound.Artifact) != nil {
		return backingchange.Receipt{}, invalidNativePostgresFence()
	}
	cutover, err := incorporatePostgresReceipts(bound.Plan, bound.Cutover, candidate)
	if err != nil {
		return backingchange.Receipt{}, err
	}
	if len(cutover.Receipts) >= 2 {
		return cutover.Receipts[1], nil
	}
	if compose == nil {
		return backingchange.Receipt{}, invalidNativePostgresFence()
	}
	if _, err := validateVerifiedPostgresCandidate(candidate, dormant); err != nil {
		return backingchange.Receipt{}, err
	}
	ctx, cancel := context.WithDeadline(ctx, started.Deadline)
	defer cancel()
	dormantRuntime := func(ctx context.Context, assignment *agentpb.BackingChangeAssignment,
		adopted pginstancebackup.RestoreCandidateTransfer, containerID string,
	) (executionplan.DormantBackingCandidate, error) {
		return compose.ExecutePostgresDormant(ctx, volumeRoot, started.Executor, assignment, adopted, containerID)
	}
	if bound.Plan.PriorRuntime != nil {
		if err := requireDormantPostgresReadback(ctx, assignment, dormant, dormantRuntime); err != nil {
			return backingchange.Receipt{}, err
		}
	}
	if err := verifyDirectPostgresGeneratedFile(ctx, bound, volumeRoot); err != nil {
		return backingchange.Receipt{}, err
	}
	cutover, revision, err := exchange.grantBackingChangeStep(ctx, bound, cutover, started, backingchange.FenceOriginal)
	if err != nil {
		return backingchange.Receipt{}, err
	}
	effect := *cutover.Pending
	dependencies := backupruntime.PostgresInstanceFenceDependencies{
		AbsenceInput: assignment.GetPriorAbsenceInput(),
		Record: func(ctx context.Context, mutation backupruntime.PostgresInstanceFenceMutation) error {
			replayed, err := exchange.AdmitBackingChangePostgresFenceAction(ctx, mutation)
			if err == nil && replayed {
				return errs.New(
					errs.KindStateConflict,
					"PostgreSQL predecessor action already has a durable dispatch admission",
				)
			}
			return err
		}}
	if bound.Plan.PriorRuntime == nil {
		dependencies.DormantCandidate, dependencies.DormantRuntime = &dormant, dormantRuntime
	}
	observation, err := backupruntime.FenceDirectPostgresPredecessor(
		ctx,
		assignment,
		started,
		effect,
		revision,
		candidate,
		volumeRoot,
		dependencies,
	)
	if err != nil {
		return backingchange.Receipt{}, err
	}
	proof, _, err := exchange.ReportBackingChangePostgresFence(ctx, observation)
	if err != nil {
		return backingchange.Receipt{}, err
	}
	return backingchange.Receipt{Effect: effect, Observed: effect.Target, Proof: proof}, nil
}

func incorporatePostgresReceipts(
	plan backingchange.Plan,
	cutover backingchange.Cutover,
	receipts ...backingchange.Receipt,
) (backingchange.Cutover, error) {
	for _, receipt := range receipts {
		sequence := receipt.Effect.Sequence
		if sequence == 0 {
			return backingchange.Cutover{}, invalidNativePostgresFence()
		}
		if sequence <= uint64(len(cutover.Receipts)) {
			if cutover.Receipts[sequence-1] != receipt {
				return backingchange.Cutover{}, invalidNativePostgresFence()
			}
			continue
		}
		if cutover.Pending == nil {
			var err error
			cutover, err = cutover.Begin(plan)
			if err != nil {
				return backingchange.Cutover{}, err
			}
		}
		var err error
		cutover, err = cutover.Acknowledge(plan, receipt)
		if err != nil {
			return backingchange.Cutover{}, err
		}
	}
	return cutover, nil
}

func (exchange *nativeExchange) grantBackingChangeStep(
	ctx context.Context,
	bound executionplan.BoundBackingChange,
	cutover backingchange.Cutover,
	started workexecution.Attempt,
	expected backingchange.Step,
) (backingchange.Cutover, int64, error) {
	if cutover.Pending == nil {
		var err error
		cutover, err = cutover.Begin(bound.Plan)
		if err != nil {
			return backingchange.Cutover{}, 0, err
		}
	}
	effect := *cutover.Pending
	if effect.Step != expected {
		return backingchange.Cutover{}, 0, errs.New(
			errs.KindStateConflict,
			"Backing Service effect differs from the exact granted cutover step",
		)
	}
	revision, replay, err := exchange.BackingChangeGrant(ctx, started, effect)
	if err != nil {
		return backingchange.Cutover{}, 0, err
	}
	if bound.Cutover.Pending != nil && *bound.Cutover.Pending == effect &&
		(!replay || revision != bound.PendingGrantRevision) {
		return backingchange.Cutover{}, 0, errs.New(
			errs.KindStateConflict,
			"Backing Service effect differs from the exact granted cutover step",
		)
	}
	return cutover, revision, nil
}

func requireDormantPostgresReadback(ctx context.Context, assignment *agentpb.BackingChangeAssignment,
	dormant executionplan.DormantBackingCandidate, runtime backupruntime.PostgresDormantRuntime,
) error {
	adopted := pginstancebackup.RestoreCandidateTransfer{
		VolumeID:     dormant.DataVolumeID,
		DockerVolume: dormant.DataDockerName,
		DataDevice:   dormant.DataDevice,
		DataInode:    dormant.DataInode,
	}
	actual, err := runtime(ctx, assignment, adopted, dormant.ContainerID)
	if err != nil {
		return err
	}
	if actual != dormant {
		return invalidNativePostgresFence()
	}
	return nil
}
