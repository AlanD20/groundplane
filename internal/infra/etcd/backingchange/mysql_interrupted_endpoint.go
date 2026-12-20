package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

type InterruptedMySQLEndpoint struct {
	Forward         workexecution.Attempt
	Replacement     workexecution.Identity
	GrantRevision   int64
	GrantAt         time.Time
	StartedRevision int64
	Assignment      *agentpb.BackingChangeAssignment
	Conditions      []keyvalue.Condition
}

func (inspection *InterruptedMySQLEndpoint) Clear() {
	if assignment := inspection.Assignment; assignment != nil {
		clear(assignment.GetRestoreArtifact())
		clear(assignment.GetRuntimeInput())
		clear(assignment.GetPriorRuntimeInput())
		clear(assignment.GetPriorAbsenceInput())
		inspection.Assignment = nil
	}
}

type interruptedMySQLEndpointBasis struct {
	loaded     snapshot
	inputs     InstanceInputs
	final      *agentpb.BackingChangeMySQLCommittedFinalData
	start      MySQLCandidateEnabledEvidence
	conditions []keyvalue.Condition
}

type interruptedMySQLStartedTranscript struct {
	inputs     InstanceInputs
	final      *agentpb.BackingChangeMySQLCommittedFinalData
	start      MySQLCandidateEnabledEvidence
	access     keyvalue.Condition
	conditions []keyvalue.Condition
}

// PrepareInterruptedMySQLEndpointGrant allows read-only Direct endpoint
// observation after the original candidate Start is committed. A pending
// observation can only reopen its existing grant; neither branch changes
// routing or starts a process.
func (repository *Repository) PrepareInterruptedMySQLEndpointGrant(ctx context.Context, ref AttemptRef, revision int64,
	replacement workexecution.Identity, at time.Time,
) (PreparedInstanceGrant, error) {
	basis, err := repository.readInterruptedMySQLEndpointBasis(ctx, ref, revision, replacement, at)
	if err != nil || basis.start.Revision == 0 {
		return PreparedInstanceGrant{}, err
	}
	defer clearInterruptedPostgresServingInputs(basis.inputs)
	prepared, err := prepareInterruptedMySQLEndpointGrant(ref, basis, at)
	return PreparedInstanceGrant{PreparedGrant: prepared}, err
}

func prepareInterruptedMySQLEndpointGrant(
	ref AttemptRef,
	basis interruptedMySQLEndpointBasis,
	at time.Time,
) (PreparedGrant, error) {
	loaded, started := basis.loaded, basis.start
	plan, cutover := loaded.state.Plan, loaded.state.Cutover
	if cutover.Pending != nil {
		return PreparedGrant{Effect: *cutover.Pending, ReplayRevision: loaded.stateRevision,
			Change: workqueue.Change{Conditions: basis.conditions}}, nil
	}
	next, err := cutover.Begin(plan)
	if err != nil || next.Pending == nil || !validInterruptedMySQLEndpointEffect(*next.Pending, started.Receipt) {
		return PreparedGrant{}, invalidInterruptedMySQLEndpoint()
	}
	effect := *next.Pending
	raw, err := encode(grantKind, storedGrant{Attempt: ref, Effect: effect})
	if err != nil {
		return PreparedGrant{}, err
	}
	defer clear(raw)
	loaded.state.Cutover = next
	prepared, err := loaded.prepareTransition(
		effect,
		GrantKey(ref.WorkID, effect.Sequence),
		raw,
		9,
		at,
		basis.conditions,
	)
	if err != nil {
		return PreparedGrant{}, err
	}
	return PreparedGrant{Effect: effect, Change: prepared}, nil
}

// ReadInterruptedMySQLEndpoint reconstructs the original assignment with
// committed FinalData and Start and the exact pending read-only grant. It
// must be fenced with current replacement authorization before delivery.
func (repository *Repository) ReadInterruptedMySQLEndpoint(ctx context.Context, ref AttemptRef, revision int64,
	replacement workexecution.Identity, at time.Time,
) (InterruptedMySQLEndpoint, error) {
	basis, err := repository.readInterruptedMySQLEndpointBasis(ctx, ref, revision, replacement, at)
	if err != nil || basis.start.Revision == 0 {
		return InterruptedMySQLEndpoint{}, err
	}
	keep := false
	defer func() {
		if !keep {
			clearInterruptedPostgresServingInputs(basis.inputs)
		}
	}()
	loaded := basis.loaded
	if loaded.state.Cutover.Pending == nil {
		return InterruptedMySQLEndpoint{}, nil
	}
	attempt := loaded.view.Attempt.Attempt
	assignment, err := encodeInterruptedMySQLStartedAssignment(loaded, interruptedMySQLStartedTranscript{
		inputs: basis.inputs, final: basis.final, start: basis.start,
	}, at)
	if err != nil {
		return InterruptedMySQLEndpoint{}, err
	}
	if _, err := executionplan.OpenBackingChangeAssignment(assignment, ref.Executor); err != nil {
		return InterruptedMySQLEndpoint{}, err
	}
	keep = true
	return InterruptedMySQLEndpoint{Forward: attempt, Replacement: replacement, GrantRevision: loaded.stateRevision,
		GrantAt: loaded.view.Checkpoint.Record.RecordedAt, StartedRevision: basis.start.Revision, Assignment: assignment, Conditions: basis.conditions}, nil
}

func (repository *Repository) readInterruptedMySQLEndpointBasis(ctx context.Context, ref AttemptRef, revision int64,
	replacement workexecution.Identity, at time.Time,
) (_ interruptedMySQLEndpointBasis, resultErr error) {
	var zero interruptedMySQLEndpointBasis
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	view, plan, cutover := loaded.view, loaded.state.Plan, loaded.state.Cutover
	if plan.Mode != change.Direct || plan.Operation != change.RestoreInstance || len(cutover.Receipts) != 4 ||
		cutover.Pending != nil && (cutover.Pending.Step != change.SwitchEndpoint || cutover.Pending.Sequence != 5) {
		return zero, nil
	}
	identified, _, err := repository.readInstanceInputs(ctx, ref, revision, loaded)
	if err != nil {
		return zero, err
	}
	runtime, prior, err := identified.validate(plan, ref.Executor.HostID)
	clearInterruptedPostgresServingInputs(identified)
	if err != nil {
		return zero, err
	}
	if runtime.GetMysqlRestoreTool() == nil {
		return zero, nil
	}
	attempt, checkpoint := view.Attempt.Attempt, view.Checkpoint
	expectedCheckpoint := uint64(8)
	if cutover.Pending != nil {
		expectedCheckpoint = 9
	}
	if view.CurrentExecutor || !view.ActiveAttempt || view.Work.Item.Item.Phase != workexecution.Running ||
		view.Work.Task.Task.Stop != nil ||
		view.Work.Item.Item.ForwardRevoked ||
		attempt.StartedAt == nil ||
		attempt.FinishedAt != nil ||
		checkpoint.Record == nil ||
		checkpoint.Record.Sequence != expectedCheckpoint ||
		checkpoint.Revision != loaded.stateRevision ||
		checkpoint.Record.RecordedAt.Before(*attempt.StartedAt) ||
		at.Before(checkpoint.Record.RecordedAt) ||
		replacement.Validate() != nil ||
		replacement.Executor != workexecution.Agent ||
		replacement.HostID != ref.Executor.HostID ||
		replacement.Generation <= ref.Executor.Generation {
		return zero, invalidInterruptedMySQLEndpoint()
	}
	executor, err := repository.readInterruptedMySQLServingExecutor(ctx, revision, view.ExecutorRevision, replacement)
	if err != nil {
		return zero, err
	}
	started, process, err := repository.readMySQLHistoricalCandidateEnabled(ctx, ref, revision, loaded)
	if err != nil {
		return zero, err
	}
	if started.Request.ObservedAt.After(checkpoint.Record.RecordedAt) ||
		validateMySQLStartedNetwork(started.Request.Started, prior) != nil {
		return zero, invalidInterruptedMySQLEndpoint()
	}
	grant, err := repository.readInterruptedMySQLEndpointGrantGuards(ctx, ref, loaded, started)
	if err != nil {
		return zero, err
	}
	transcript, err := repository.readInterruptedMySQLStartedTranscript(ctx, ref, loaded, started, process)
	if err != nil {
		return zero, err
	}
	defer func() {
		if resultErr != nil {
			clearInterruptedPostgresServingInputs(transcript.inputs)
		}
	}()
	claims, err := repository.readPostgresCleanupResourceClaims(ctx, view.Work)
	if err != nil {
		return zero, err
	}
	guards, err := JoinPostgresCredentialReadConditions(loaded.guards(ref), []keyvalue.Condition{executor},
		grant, transcript.conditions, claims)
	if err != nil {
		return zero, err
	}
	guards, err = repository.readInstanceOwnerGuards(ctx, loaded, guards)
	if err != nil {
		return zero, err
	}
	return interruptedMySQLEndpointBasis{
		loaded:     loaded,
		inputs:     transcript.inputs,
		final:      transcript.final,
		start:      transcript.start,
		conditions: guards,
	}, nil
}

func (repository *Repository) readInterruptedMySQLStartedTranscript(
	ctx context.Context,
	ref AttemptRef,
	loaded snapshot,
	started MySQLCandidateEnabledEvidence,
	process [16]byte,
) (_ interruptedMySQLStartedTranscript, resultErr error) {
	var zero interruptedMySQLStartedTranscript
	revision := loaded.view.Work.ReadRevision
	fence, fenceRevision, err := repository.readMySQLCommittedFenceBasis(
		ctx,
		ref,
		revision,
		loaded,
		started.Request.Started.StartedAt,
	)
	if err != nil {
		return zero, err
	}
	inputs := fence.Candidate.Inputs
	defer func() {
		if resultErr != nil {
			clearInterruptedPostgresServingInputs(inputs)
		}
	}()
	access, err := repository.readInterruptedMySQLStartAccess(ctx, ref, revision, &fence.Candidate, process)
	if err != nil {
		return zero, err
	}
	actions, err := repository.readInterruptedMySQLStartFenceActions(ctx, ref, loaded, fence, fenceRevision)
	if err != nil {
		return zero, err
	}
	final, finalGuards, err := repository.readCommittedMySQLFinalDataTranscript(
		ctx,
		ref,
		revision,
		loaded,
		fence,
		fenceRevision,
		started.Request.Started.StartedAt,
	)
	if err != nil {
		return zero, err
	}
	finalProof, err := executionplan.DecodeMySQLFinalDataReport(final.GetReport())
	if err != nil || finalProof.Observation != started.Request.Started.Prepared ||
		final.GetAck().GetReceiptRevision() >= started.Request.GrantRevision {
		return zero, invalidInterruptedMySQLEndpoint()
	}
	guards, err := JoinPostgresCredentialReadConditions(
		[]keyvalue.Condition{access},
		started.Conditions,
		fence.Candidate.Conditions,
		actions,
		finalGuards,
	)
	if err != nil {
		return zero, err
	}
	return interruptedMySQLStartedTranscript{
		inputs:     inputs,
		final:      final,
		start:      started,
		access:     access,
		conditions: guards,
	}, nil
}

func (repository *Repository) readInterruptedMySQLEndpointGrantGuards(
	ctx context.Context,
	ref AttemptRef,
	loaded snapshot,
	started MySQLCandidateEnabledEvidence,
) ([]keyvalue.Condition, error) {
	workID, revision := ref.WorkID, loaded.view.Work.ReadRevision
	pending := loaded.state.Cutover.Pending
	grantKey := GrantKey(workID, 5)
	keys := []string{grantKey, ReceiptKey(workID, 5), mysqlDirectEndpointKey(workID),
		GrantKey(workID, 6), ReceiptKey(workID, 6), mysqlVerifyServingKey(workID), mysqlServingAccessKey(workID),
		mysqlServingPublicationKey(workID), PostgresServingPublicationKey(workID)}
	rows, err := repository.readExact(ctx, revision, keys...)
	if err != nil {
		return nil, err
	}
	defer keyvalue.ClearValues(rows)
	var guards []keyvalue.Condition
	if pending == nil {
		if started.Revision != loaded.stateRevision || rows[0] != nil {
			return nil, invalidInterruptedMySQLEndpoint()
		}
	} else {
		grant, err := decode[storedGrant](grantKind, rows[0], grantKey, revision)
		if err != nil || rows[0].Version != 1 || rows[0].ModRevision != loaded.stateRevision ||
			started.Revision >= rows[0].ModRevision || grant != (storedGrant{Attempt: ref, Effect: *pending}) ||
			!validInterruptedMySQLEndpointEffect(*pending, started.Receipt) {
			return nil, invalidInterruptedMySQLEndpoint()
		}
		guards = append(guards, keyvalue.Condition{Key: grantKey, ModRevision: rows[0].ModRevision})
	}
	for index, row := range rows[1:] {
		if row != nil {
			return nil, invalidInterruptedMySQLEndpoint()
		}
		guards = append(guards, keyvalue.Condition{Key: keys[index+1]})
	}
	return guards, nil
}

func validInterruptedMySQLEndpointEffect(effect change.Effect, started change.Receipt) bool {
	return effect.Step == change.SwitchEndpoint && effect.Sequence == 5 && effect.After == started.Proof &&
		effect.Plan == started.Effect.Plan && effect.Target == started.Observed && effect.EndpointEpoch == 0 &&
		effect.CandidateInput == (workexecution.Input{}) && effect.FinalCommit == (workexecution.Input{})
}

func encodeInterruptedMySQLStartedAssignment(
	loaded snapshot,
	transcript interruptedMySQLStartedTranscript,
	at time.Time,
) (*agentpb.BackingChangeAssignment, error) {
	inputs := transcript.inputs
	attempt, cutover := loaded.view.Attempt.Attempt, loaded.state.Cutover
	plan, input, err := executionplan.CaptureBackingChangePlan(loaded.state.Plan)
	if err != nil || input != attempt.Input {
		return nil, invalidInterruptedMySQLEndpoint()
	}
	progress, err := executionplan.CaptureBackingChangeProgress(loaded.state.Plan, cutover, loaded.stateRevision)
	if err != nil {
		return nil, err
	}
	identity, err := workexecution.EncodeAgentAttempt(attempt)
	if err != nil {
		return nil, err
	}
	startReport, err := encodeRetainedMySQLStartReport(attempt, transcript.start, at)
	if err != nil {
		return nil, err
	}
	startAck, err := executionplan.EncodeMySQLCandidateStartedAck(
		startReport,
		transcript.start.Receipt,
		transcript.start.Revision,
	)
	if err != nil {
		return nil, err
	}
	return &agentpb.BackingChangeAssignment{
		Attempt:                identity,
		Plan:                   plan,
		CutoverProgress:        progress,
		PendingGrantRevision:   loaded.stateRevision,
		RestoreArtifact:        inputs.Artifact,
		RuntimeInput:           inputs.Runtime,
		PriorRuntimeInput:      inputs.PriorRuntime,
		PriorAbsenceInput:      inputs.PriorAbsence,
		VerifiedMysqlFinalData: transcript.final,
		VerifiedMysqlStarted:   &agentpb.BackingChangeMySQLCommittedStarted{Report: startReport, Ack: startAck},
	}, nil
}

func invalidInterruptedMySQLEndpoint() error {
	return conflict(
		"interrupted MySQL endpoint readback requires the exact recorded Start, Direct endpoint grant and current replacement Agent",
	)
}
