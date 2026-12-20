package agent

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func (exchange *nativeExchange) startManagedPostgresCandidate(
	ctx context.Context,
	assignment *agentpb.BackingChangeAssignment,
	started workexecution.Attempt,
	verified verifiedPostgresCandidate,
	fence, finalData backingchange.Receipt,
	volumeRoot string,
	commands runner.Runner,
) (postgresStartedCandidate, error) {
	var zero postgresStartedCandidate
	bound, err := exchange.openManagedPostgresFenceAssignment(ctx, assignment, started, verified)
	if err != nil {
		return zero, err
	}
	cutover, err := incorporatePostgresReceipts(bound.Plan, bound.Cutover, verified.Receipt, fence, finalData)
	if err != nil {
		return zero, err
	}
	if len(cutover.Receipts) >= 4 {
		if bound.StartedPostgresCandidate == nil || bound.StartedPostgresCandidate.Prepared != verified.Dormant ||
			bound.StartedPostgresDispatchRevision <= 0 {
			return zero, invalidNativePostgresFence()
		}
		return postgresStartedCandidate{
			Receipt:          cutover.Receipts[3],
			DispatchRevision: bound.StartedPostgresDispatchRevision,
			Observation:      *bound.StartedPostgresCandidate,
		}, nil
	}
	ctx, cancel := context.WithDeadline(ctx, started.Deadline)
	defer cancel()
	cutover, revision, err := exchange.grantBackingChangeStep(
		ctx,
		bound,
		cutover,
		started,
		backingchange.EnableCandidate,
	)
	if err != nil {
		return zero, err
	}
	effect := *cutover.Pending
	admission, err := exchange.AdmitBackingChangePostgresStart(ctx, started, effect, revision, verified.Dormant)
	if err != nil {
		return zero, err
	}
	observed, err := composehelper.StartManagedPostgresRestoreCandidate(
		ctx,
		commands,
		composehelper.ManagedPostgresRestoreStartInput{
			Bound: bound, Attempt: started, Progress: cutover, RuntimeInput: assignment.GetRuntimeInput(), VolumeRoot: volumeRoot,
			Candidate: verified.Dormant,
		},
		composehelper.ManagedPostgresRestoreStartAdmission{
			Effect: effect, GrantRevision: revision, DispatchRevision: admission.DispatchRevision, AdmittedAt: admission.AdmittedAt, Replay: admission.Replay,
		},
	)
	if err != nil {
		return zero, err
	}
	if observed.Prepared != verified.Dormant || observed.StartedAt.Before(admission.AdmittedAt) ||
		executionplan.ValidateManagedPostgresCandidateNetwork(observed, *bound.ManagedEndpoint) != nil {
		return zero, invalidNativePostgresFence()
	}
	proof, _, err := exchange.ReportBackingChangePostgresRunning(
		ctx,
		started,
		effect,
		revision,
		admission.DispatchRevision,
		observed,
		time.Now().UTC(),
	)
	if err != nil {
		return zero, err
	}
	return postgresStartedCandidate{
		Receipt:          backingchange.Receipt{Effect: effect, Observed: effect.Target, Proof: proof},
		DispatchRevision: admission.DispatchRevision,
		Observation:      observed,
	}, nil
}
