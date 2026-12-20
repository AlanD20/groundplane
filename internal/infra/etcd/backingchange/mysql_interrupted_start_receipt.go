package backingchange

import (
	"bytes"
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

// PrepareInterruptedMySQLStartedReceipt records an effect that occurred during
// the original one-time dispatch. It carries no authority to start anything.
func (repository *Repository) PrepareInterruptedMySQLStartedReceipt(ctx context.Context, ref AttemptRef, revision int64,
	wire *agentpb.BackingChangeMySQLStartReadbackReport, replacement workexecution.Identity, at time.Time,
) (PreparedMySQLCandidateEnabled, error) {
	var zero PreparedMySQLCandidateEnabled
	scope, observation, err := executionplan.OpenMySQLStartReadbackReport(wire, replacement)
	if err != nil || observation.ObservedAt.After(at) {
		return zero, invalidInterruptedMySQLStart()
	}
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	attempt := loaded.view.Attempt.Attempt
	if !workexecution.SameAssignment(scope.Forward, attempt) || attempt.StartedAt == nil ||
		!scope.Forward.StartedAt.Equal(*attempt.StartedAt) || loaded.view.CurrentExecutor {
		return zero, invalidInterruptedMySQLStart()
	}
	raw, err := (proto.MarshalOptions{Deterministic: true}).Marshal(wire)
	if err != nil {
		return zero, err
	}
	defer clear(raw)
	if len(loaded.state.Cutover.Receipts) >= 4 {
		return repository.replayInterruptedMySQLStartedReceipt(ctx, ref, revision, loaded, replacement, raw)
	}
	lease, err := repository.ReadInterruptedMySQLStartReadback(ctx, ref, revision, replacement, scope.LeaseRevision, at)
	if err != nil {
		return zero, err
	}
	defer lease.Inspection.Clear()
	inspection := lease.Inspection
	if !lease.AdmittedAt.Equal(scope.AdmittedAt) || !lease.ExpiresAt.Equal(scope.ExpiresAt) ||
		inspection.DispatchRevision != scope.DispatchRevision || !inspection.AdmittedAt.Equal(scope.DispatchAdmittedAt) ||
		executionplan.MySQLCandidateStartWireIntent(inspection.Start.Request) != scope.Intent {
		return zero, invalidInterruptedMySQLStart()
	}
	request := mysqlStartReadbackRequest(observation)
	if err := validateMySQLCandidateEnabledRequest(request); err != nil {
		return zero, err
	}
	_, prior, err := inspection.Inputs.validate(inspection.Plan, ref.Executor.HostID)
	if err != nil {
		return zero, err
	}
	if err := validateMySQLStartedNetwork(request.Started, prior); err != nil {
		return zero, err
	}
	witness := storedMySQLCandidateEnabled{Attempt: ref, Request: request, FinalDataProof: scope.Intent.FinalDataProof,
		GrantAt: inspection.GrantAt, Process: inspection.Start.Process, Recovery: raw}
	return prepareInterruptedMySQLStartTransition(loaded, ref, witness, lease.Change.Conditions, at)
}

func prepareInterruptedMySQLStartTransition(loaded snapshot, ref AttemptRef, witness storedMySQLCandidateEnabled,
	guards []keyvalue.Condition, at time.Time,
) (PreparedMySQLCandidateEnabled, error) {
	receipt, transition, err := prepareMySQLReadbackTransition(
		loaded,
		ref,
		witness.Request.Grant,
		witness.Request.GrantRevision,
		mysqlCandidateEnabledKey(ref.WorkID),
		mysqlCandidateEnabledKind,
		witness,
		guards,
		at,
	)
	if err != nil {
		return PreparedMySQLCandidateEnabled{}, err
	}
	return PreparedMySQLCandidateEnabled{PreparedReceipt: PreparedReceipt{Change: transition}, Receipt: receipt}, nil
}

func prepareMySQLReadbackTransition(loaded snapshot, ref AttemptRef, effect change.Effect, grantRevision int64,
	witnessKey, witnessKind string, witness any, guards []keyvalue.Condition, at time.Time,
) (change.Receipt, workqueue.Change, error) {
	raw, err := encode(witnessKind, witness)
	if err != nil {
		return change.Receipt{}, workqueue.Change{}, err
	}
	receipt := change.Receipt{Effect: effect, Observed: effect.Target, Proof: evidence(raw, effect.Plan)}
	loaded.state.Cutover, err = loaded.state.Cutover.Acknowledge(loaded.state.Plan, receipt)
	if err != nil {
		clear(raw)
		return change.Receipt{}, workqueue.Change{}, err
	}
	event, err := encode(
		receiptKind,
		storedReceipt{Attempt: ref, Report: Report{Receipt: receipt, GrantRevision: grantRevision}},
	)
	if err != nil {
		clear(raw)
		return change.Receipt{}, workqueue.Change{}, err
	}
	defer clear(event)
	transition, err := loaded.prepareTransition(
		effect,
		ReceiptKey(ref.WorkID, effect.Sequence),
		event,
		2*effect.Sequence,
		at,
		guards,
	)
	if err != nil {
		clear(raw)
		return change.Receipt{}, workqueue.Change{}, err
	}
	joined, err := workqueue.JoinChanges(
		transition,
		workqueue.Change{Conditions: []keyvalue.Condition{{Key: witnessKey}},
			Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: witnessKey, Value: raw}}},
	)
	if err != nil {
		clear(raw)
		keyvalue.ClearMutationValues(transition.Mutations)
		return change.Receipt{}, workqueue.Change{}, err
	}
	return receipt, joined, nil
}

func (repository *Repository) replayInterruptedMySQLStartedReceipt(ctx context.Context, ref AttemptRef, revision int64,
	loaded snapshot, replacement workexecution.Identity, raw []byte,
) (PreparedMySQLCandidateEnabled, error) {
	var zero PreparedMySQLCandidateEnabled
	executor, err := repository.readInterruptedMySQLServingExecutor(
		ctx,
		revision,
		loaded.view.ExecutorRevision,
		replacement,
	)
	if err != nil {
		return zero, err
	}
	saved, _, err := repository.readMySQLHistoricalCandidateEnabled(ctx, ref, revision, loaded)
	if err != nil || !bytes.Equal(saved.Recovery, raw) {
		return zero, invalidInterruptedMySQLStart()
	}
	guards, err := keyvalue.MergeExactGuards(loaded.guards(ref), append(saved.Conditions, executor))
	if err != nil {
		return zero, err
	}
	return PreparedMySQLCandidateEnabled{PreparedReceipt: PreparedReceipt{ReplayRevision: saved.Revision,
		Change: workqueue.Change{Conditions: guards}}, Receipt: saved.Receipt}, nil
}

func mysqlStartReadbackRequest(
	observation executionplan.MySQLCandidateStartedWireObservation,
) MySQLCandidateEnabledRequest {
	return MySQLCandidateEnabledRequest{
		Grant:            observation.Intent.Grant,
		GrantRevision:    observation.Intent.GrantRevision,
		DispatchRevision: observation.DispatchRevision,
		ObservedAt:       observation.ObservedAt,
		Started: MySQLStartedCandidateObservation{
			Prepared:   observation.Intent.Candidate,
			StartedAt:  observation.StartedAt,
			Network:    observation.Network,
			EndpointID: observation.EndpointID,
			Address:    observation.Address,
		},
	}
}

func openRetainedMySQLStartReadback(
	attempt workexecution.Attempt,
	request MySQLCandidateEnabledRequest,
	raw []byte,
	revision int64,
) (*agentpb.BackingChangeMySQLStartReadbackReport, error) {
	var wire agentpb.BackingChangeMySQLStartReadbackReport
	if proto.Unmarshal(raw, &wire) != nil {
		return nil, invalidInterruptedMySQLStart()
	}
	scope := wire.GetScope()
	replacement := workexecution.Identity{Executor: workexecution.Agent, HostID: scope.GetReplacementHostId(),
		AgentID: scope.GetReplacementAgentId(), Generation: scope.GetReplacementGeneration()}
	opened, observation, err := executionplan.OpenMySQLStartReadbackReport(&wire, replacement)
	canonical, marshalErr := (proto.MarshalOptions{Deterministic: true}).Marshal(&wire)
	if err != nil || marshalErr != nil || !bytes.Equal(raw, canonical) ||
		!workexecution.SameAssignment(opened.Forward, attempt) ||
		attempt.StartedAt == nil ||
		!opened.Forward.StartedAt.Equal(*attempt.StartedAt) ||
		opened.LeaseRevision >= revision ||
		mysqlStartReadbackRequest(observation) != request {
		return nil, invalidInterruptedMySQLStart()
	}
	return &wire, nil
}
