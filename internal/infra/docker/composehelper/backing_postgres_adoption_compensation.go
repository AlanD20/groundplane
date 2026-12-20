package composehelper

import (
	"context"
	"net/netip"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type ManagedPostgresAdoptionCompensationInput struct {
	Runtime          ManagedPostgresAdoptionRuntimeInput
	Attempt          workexecution.Attempt
	DisableGrant     *executionplan.ManagedPostgresAdoptionFenceGrant
	ShutdownGrant    *executionplan.ManagedPostgresAdoptionFenceGrant
	Boundary         []executionplan.ManagedPostgresAdoptionRuntimeBoundary
	BoundaryRevision int64
	BoundaryEvidence workexecution.Input
	History          []executionplan.ManagedPostgresAdoptionCompensationBoundary
	ConfirmClaim     func(context.Context, workexecution.Attempt) error
}

type ManagedPostgresAdoptionCompensationObservation struct {
	Original           backingfence.Observation
	Primary            postgres16protocol.RecoveryCatalogPrimary
	ConsumerDockerID   string
	ConsumerEndpointID string
	ConsumerIP         netip.Addr
	StableAlias        string
	Revision           int64
	Evidence           workexecution.Input
	ObservedAt         time.Time
}

type AdmitManagedPostgresAdoptionCompensation func(context.Context, executionplan.ManagedPostgresAdoptionCompensationAction) (
	executionplan.ManagedPostgresAdoptionCompensationGrant, error,
)

type RecordManagedPostgresAdoptionCompensation func(context.Context, executionplan.ManagedPostgresAdoptionCompensationReport) (
	workexecution.Input, int64, error,
)

type adoptionCompensation struct {
	input               ManagedPostgresAdoptionCompensationInput
	runtime             *adoptionRuntime
	docker              *backingfence.Executor
	commands            runner.Runner
	boundaries          map[adoptionRuntimeStage]executionplan.ManagedPostgresAdoptionRuntimeBoundary
	incumbentBoot       time.Time
	incumbentStartGrant executionplan.ManagedPostgresAdoptionCompensationGrant
}

// CompensateManagedPostgresAdoption removes only the candidate containers
// and their private network and socket. It never removes or replaces PGDATA.
func CompensateManagedPostgresAdoption(
	ctx context.Context,
	commands runner.Runner,
	input ManagedPostgresAdoptionCompensationInput,
	admit AdmitManagedPostgresAdoptionCompensation,
	record RecordManagedPostgresAdoptionCompensation,
) (_ ManagedPostgresAdoptionCompensationObservation, resultErr error) {
	var zero ManagedPostgresAdoptionCompensationObservation
	if ctx == nil || commands == nil || admit == nil || record == nil || !validAdoptionCompensationAttempt(input) {
		return zero, invalidManagedPostgresAdoptionCustody()
	}
	ctx, cancel := context.WithDeadline(ctx, input.Attempt.Deadline)
	defer cancel()
	bound, err := openReviewedAdoptionIncumbent(input.Runtime.Custody, input.Attempt.Executor)
	if err != nil {
		return zero, err
	}
	local := postgresRollbackAgentRunner{Runner: commands}
	runtime, err := openReviewedAdoptionRuntime(ctx, local, input.Runtime, bound)
	if err != nil {
		return zero, err
	}
	defer runtime.clear()
	runtime.agentCommands = commands
	executor, err := backingfence.New(input.Runtime.Custody.VolumeRoot)
	if err != nil {
		return zero, err
	}
	defer func() {
		if err := executor.Close(); err != nil {
			resultErr = errs.WrapJoined(errs.KindRequestFailed, resultErr, err)
		}
	}()
	resume := adoptionCompensation{input: input, runtime: runtime, docker: executor, commands: local}
	if err := resume.openBoundary(); err != nil {
		return zero, err
	}
	evidence, revision := input.BoundaryEvidence, input.BoundaryRevision
	for index, step := range adoptionCompensationSteps() {
		var saved *executionplan.ManagedPostgresAdoptionCompensationGrant
		if index < len(input.History) {
			history := input.History[index]
			if history.Report != nil {
				evidence, revision = history.Evidence, history.Revision
				continue
			}
			saved = &history.Grant
		}
		report, err := resume.runStage(ctx, step, revision, evidence, saved, admit)
		if err != nil {
			return zero, err
		}
		if err := input.ConfirmClaim(ctx, input.Attempt); err != nil {
			return zero, err
		}
		evidence, revision, err = record(ctx, report)
		if err != nil {
			return zero, err
		}
		if evidence.Validate() != nil || evidence.ID != input.Attempt.Input.ID ||
			evidence == report.Action.PreviousEvidence ||
			revision <= report.GrantRevision {
			return zero, invalidManagedPostgresAdoptionCustody()
		}
	}
	observed, err := resume.observeIncumbentServing(ctx)
	if err != nil {
		return zero, err
	}
	observed.Revision, observed.Evidence = revision, evidence
	return observed, nil
}

func validAdoptionCompensationAttempt(input ManagedPostgresAdoptionCompensationInput) bool {
	attempt, forward := input.Attempt, input.Runtime.Custody.Attempt
	now := time.Now().UTC()
	return attempt.Validate() == nil && attempt.Direction == workexecution.Recovery && attempt.StartedAt != nil &&
		attempt.FinishedAt == nil && attempt.Executor.Executor == workexecution.Agent &&
		forward.Validate() == nil && forward.Direction == workexecution.Forward && forward.StartedAt != nil &&
		forward.FinishedAt != nil && forward.Outcome != workexecution.Succeeded &&
		attempt.WorkItemID == forward.WorkItemID && attempt.TaskID == forward.TaskID && attempt.Input == forward.Input &&
		attempt.Number > forward.Number && attempt.Executor.HostID == forward.Executor.HostID &&
		!attempt.StartedAt.Before(
			*forward.FinishedAt,
		) && !now.Before(*attempt.StartedAt) && now.Before(attempt.Deadline) &&
		input.BoundaryRevision > 0 && input.BoundaryEvidence.Validate() == nil &&
		input.BoundaryEvidence.ID == forward.Input.ID && input.ConfirmClaim != nil && input.DisableGrant != nil
}

type adoptionCompensationStage = executionplan.ManagedPostgresAdoptionCompensationActionKind

func adoptionCompensationSteps() []adoptionCompensationStage {
	return []adoptionCompensationStage{
		executionplan.ManagedPostgresAdoptionDisableProxyRestart, executionplan.ManagedPostgresAdoptionStopProxy,
		executionplan.ManagedPostgresAdoptionRemoveProxy, executionplan.ManagedPostgresAdoptionDisablePrimaryRestart,
		executionplan.ManagedPostgresAdoptionStopPrimary, executionplan.ManagedPostgresAdoptionRemovePrimary,
		executionplan.ManagedPostgresAdoptionRemoveUpstream, executionplan.ManagedPostgresAdoptionRemoveSocket,
		executionplan.ManagedPostgresAdoptionStartIncumbent, executionplan.ManagedPostgresAdoptionRestoreIncumbentPolicy,
	}
}
