package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

type InterruptedMySQLServingInspection struct {
	Forward         workexecution.Attempt
	ServingRevision int64
	Assignment      *agentpb.BackingChangeAssignment
	Conditions      []keyvalue.Condition
}

// readInterruptedMySQLServingInspection reconstructs the original six-receipt
// transcript from retained rows at the current revision. The caller must fence
// these conditions with the authenticated replacement when admitting readback.
func (repository *Repository) readInterruptedMySQLServingInspection(ctx context.Context, ref AttemptRef, revision int64,
	replacement workexecution.Identity, at time.Time,
) (_ InterruptedMySQLServingInspection, resultErr error) {
	var zero InterruptedMySQLServingInspection
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	view, plan, progress := loaded.view, loaded.state.Plan, loaded.state.Cutover
	attempt := view.Attempt.Attempt
	if plan.Mode != change.Direct || plan.Operation != change.RestoreInstance ||
		view.CurrentExecutor || !view.ActiveAttempt || view.Work.Item.Item.Phase != workexecution.Running ||
		view.Work.Task.Task.Stop != nil || attempt.StartedAt == nil || attempt.FinishedAt != nil ||
		progress.Pending != nil || len(progress.Receipts) != 6 || view.Checkpoint.Record == nil ||
		at.Before(view.Checkpoint.Record.RecordedAt) || replacement.Validate() != nil ||
		replacement.Executor != workexecution.Agent || replacement.HostID != ref.Executor.HostID ||
		replacement.Generation <= ref.Executor.Generation {
		return zero, invalidInterruptedMySQLServing()
	}
	executor, err := repository.readInterruptedMySQLServingExecutor(ctx, revision, view.ExecutorRevision, replacement)
	if err != nil {
		return zero, err
	}
	locks, _, err := repository.readLocks(ctx, loaded)
	if err != nil {
		return zero, err
	}
	fence, fenceRevision, err := repository.readMySQLCommittedFenceBasis(ctx, ref, revision, loaded, at)
	if err != nil {
		return zero, err
	}
	inputs := fence.Candidate.Inputs
	defer func() {
		if resultErr != nil {
			clearInterruptedPostgresServingInputs(inputs)
		}
	}()
	terminal, err := repository.readMySQLTerminalServing(ctx, ref, revision, loaded.stateRevision, loaded.state, inputs)
	if err != nil {
		return zero, err
	}
	start, _, err := repository.readMySQLHistoricalCandidateEnabled(ctx, ref, revision, loaded)
	if err != nil {
		return zero, err
	}
	endpoint := terminal.Endpoint.Request
	if !matchesMySQLDirectEndpointRequest(endpoint, plan, start) ||
		start.Request.Started.Prepared.Candidate != fence.Candidate.Dormant || terminal.Report.ObservedAt.After(at) {
		return zero, invalidInterruptedMySQLServing()
	}
	var accessGuards []keyvalue.Condition
	if len(inputs.Access) != 0 {
		access, err := repository.readMySQLHistoricalAccess(
			ctx,
			ref,
			revision,
			loaded.state,
			terminal,
			start.Request.Started,
			fenceRevision,
		)
		if err != nil {
			return zero, err
		}
		fence.Candidate.CertificateSHA256 = access.Certificate
		fence.Candidate.bindReviewedConsumers()
		accessGuards = []keyvalue.Condition{access.Candidate}
	}
	final, finalGuards, err := repository.readCommittedMySQLFinalDataTranscript(
		ctx,
		ref,
		revision,
		loaded,
		fence,
		fenceRevision,
		at,
	)
	if err != nil {
		return zero, err
	}
	finalProof, err := executionplan.DecodeMySQLFinalDataReport(final.GetReport())
	if err != nil || finalProof.Observation != start.Request.Started.Prepared ||
		final.GetAck().
			GetReceiptRevision() >=
			start.Request.GrantRevision || finalProof.ObservedAt.After(start.Request.Started.StartedAt) {
		return zero, invalidInterruptedMySQLServing()
	}
	assignment, err := encodeInterruptedMySQLServingAssignment(loaded, final, start, terminal, at)
	if err != nil {
		return zero, err
	}
	assignment.RestoreArtifact, assignment.RuntimeInput = inputs.Artifact, inputs.Runtime
	assignment.PriorRuntimeInput, assignment.PriorAbsenceInput = inputs.PriorRuntime, inputs.PriorAbsence
	if _, err := executionplan.OpenBackingChangeAssignment(assignment, ref.Executor); err != nil {
		return zero, err
	}
	conditions, err := JoinPostgresCredentialReadConditions(
		loaded.guards(ref),
		locks,
		[]keyvalue.Condition{executor},
		fence.Candidate.Conditions,
		terminal.Conditions,
		start.Conditions,
		finalGuards,
		accessGuards,
		loaded.state.OwnerConditions,
	)
	if err != nil {
		return zero, err
	}
	return InterruptedMySQLServingInspection{Forward: attempt, ServingRevision: loaded.stateRevision,
		Assignment: assignment, Conditions: conditions}, nil
}

func (repository *Repository) readInterruptedMySQLServingExecutor(ctx context.Context, revision, executorRevision int64,
	replacement workexecution.Identity,
) (keyvalue.Condition, error) {
	key := workqueue.ExecutorKey(replacement)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return keyvalue.Condition{}, err
	}
	defer keyvalue.ClearValues(rows)
	row := rows[0]
	if row == nil || row.Key != key || row.ModRevision != executorRevision {
		return keyvalue.Condition{}, invalidInterruptedMySQLServing()
	}
	executor, err := workqueue.DecodeExecutor(row.Value)
	if err != nil || executor.Identity != replacement || !executor.BackingMySQLDirect ||
		!executor.Allows(workexecution.BackingChange) {
		return keyvalue.Condition{}, invalidInterruptedMySQLServing()
	}
	return keyvalue.Condition{Key: key, ModRevision: executorRevision}, nil
}

func encodeInterruptedMySQLServingAssignment(loaded snapshot, final *agentpb.BackingChangeMySQLCommittedFinalData,
	start MySQLCandidateEnabledEvidence, terminal mysqlTerminalServingEvidence, at time.Time,
) (*agentpb.BackingChangeAssignment, error) {
	attempt, cutover := loaded.view.Attempt.Attempt, loaded.state.Cutover
	plan, input, err := executionplan.CaptureBackingChangePlan(loaded.state.Plan)
	if err != nil || input != attempt.Input {
		return nil, invalidInterruptedMySQLServing()
	}
	progress, err := executionplan.CaptureBackingChangeProgress(loaded.state.Plan, cutover, 0)
	if err != nil {
		return nil, err
	}
	identity, err := workexecution.EncodeAgentAttempt(attempt)
	if err != nil {
		return nil, err
	}
	startReport, err := encodeRetainedMySQLStartReport(attempt, start, at)
	if err != nil {
		return nil, err
	}
	startAck, err := executionplan.EncodeMySQLCandidateStartedAck(startReport, start.Receipt, start.Revision)
	if err != nil {
		return nil, err
	}
	endpointReport, err := encodeRetainedMySQLEndpointReport(attempt, MySQLDirectEndpointEvidence{
		Request: terminal.Endpoint.Request, Revision: terminal.EndpointRevision, Recovery: terminal.Endpoint.Recovery,
	}, startReport)
	if err != nil {
		return nil, err
	}
	endpointAck, err := executionplan.EncodeMySQLDirectEndpointAck(
		endpointReport,
		cutover.Receipts[4],
		terminal.EndpointRevision,
	)
	if err != nil {
		return nil, err
	}
	var servingReport *agentpb.BackingChangeMySQLServingReport
	if terminal.Witness.Recovery != "" {
		servingReport, _, err = environmentprojection.OpenBackingMySQLRestoreRecovery(terminal.Witness, attempt)
	} else {
		servingReport, err = executionplan.EncodeMySQLServingReport(attempt, executionplan.MySQLServingWireObservation(terminal.Report))
	}
	if err != nil {
		return nil, err
	}
	servingAck, err := executionplan.EncodeMySQLServingAck(servingReport, cutover.Receipts[5], loaded.stateRevision)
	if err != nil {
		return nil, err
	}
	return &agentpb.BackingChangeAssignment{
		Attempt: identity, Plan: plan, CutoverProgress: progress, VerifiedMysqlFinalData: final,
		VerifiedMysqlStarted:  &agentpb.BackingChangeMySQLCommittedStarted{Report: startReport, Ack: startAck},
		VerifiedMysqlEndpoint: &agentpb.BackingChangeMySQLCommittedEndpoint{Report: endpointReport, Ack: endpointAck},
		VerifiedMysqlServing:  &agentpb.BackingChangeMySQLCommittedServing{Report: servingReport, Ack: servingAck},
	}, nil
}

func invalidInterruptedMySQLServing() error {
	return conflict("interrupted MySQL serving readback requires the exact committed cutover and its replacement Agent")
}
