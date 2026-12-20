package backupruntime

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelpercontainer"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// ObserveInterruptedPostgresServing reopens the authenticated original
// assignment and reuses its exact VerifyServing and started generation. The
// replacement must already hold its local execution claim. Only the pinned
// Verify helper is usable and no additional effect grant is requested.
func ObserveInterruptedPostgresServing(
	ctx context.Context,
	volumeRoot string,
	authenticated workexecution.Identity,
	scope executionplan.InterruptedPostgresServingScope,
	assignment *agentpb.BackingChangeAssignment,
	compose *composehelpercontainer.Executor,
) (executionplan.PostgresServingObservation, error) {
	var zero executionplan.PostgresServingObservation
	if ctx == nil || compose == nil {
		return zero, invalidInterruptedPostgresServing()
	}
	bound, err := executionplan.OpenInterruptedPostgresServingAssignment(scope, authenticated, assignment)
	if err != nil {
		return zero, err
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	authority := interruptedPostgresServingAuthority(scope, bound, assignment)
	result, err := compose.VerifyInterruptedPostgresRestoreLifecycle(
		ctx,
		volumeRoot,
		scope.Forward.Executor,
		assignment,
		authority,
	)
	if err != nil {
		return zero, err
	}
	return readInterruptedPostgresServingResult(scope, result, time.Now().UTC())
}

func interruptedPostgresServingAuthority(
	scope executionplan.InterruptedPostgresServingScope,
	bound executionplan.BoundBackingChange,
	assignment *agentpb.BackingChangeAssignment,
) composehelper.PostgresRestoreLifecycleAuthority {
	prior := assignment.GetPriorRuntimeInput()
	if bound.Plan.PriorRuntime == nil {
		prior = assignment.GetPriorAbsenceInput()
	}
	candidate := scope.Candidate
	return composehelper.PostgresRestoreLifecycleAuthority{
		Operation:        composehelper.PostgresRestoreVerify,
		Cutover:          bound.Cutover,
		Prepared:         candidate.Prepared,
		Started:          &candidate,
		DispatchRevision: scope.DispatchRevision,
		PriorInput:       prior,
	}
}

func readInterruptedPostgresServingResult(scope executionplan.InterruptedPostgresServingScope,
	result composehelper.PostgresRestoreLifecycleResult, now time.Time,
) (executionplan.PostgresServingObservation, error) {
	if result.Serving == nil || result.Started != scope.Candidate || result.Serving.Started != scope.Candidate ||
		result.DispatchRevision != scope.DispatchRevision {
		return executionplan.PostgresServingObservation{}, invalidInterruptedPostgresServing()
	}
	proof := executionplan.PostgresServingObservation{
		Candidate:           result.Started,
		ServerVersion:       result.Serving.ServerVersion,
		PostmasterStartedAt: result.Serving.PostmasterStartedAt,
		ObservedAt:          result.Serving.VerifiedAt,
	}
	if proof.Validate() != nil || proof.ObservedAt.After(now) {
		return executionplan.PostgresServingObservation{}, invalidInterruptedPostgresServing()
	}
	return proof, nil
}

func invalidInterruptedPostgresServing() error {
	return errs.New(
		errs.KindStateConflict,
		"interrupted Direct PostgreSQL serving inspection requires the exact original grant and started candidate",
	)
}
