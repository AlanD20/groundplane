package backingchange

import (
	"bytes"
	"context"
	"encoding/base64"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func (repository *Repository) PrepareInterruptedMySQLFenceReceipt(ctx context.Context, ref AttemptRef, revision int64,
	wire *agentpb.BackingChangeMySQLFenceReadbackReport, replacement workexecution.Identity, at time.Time,
) (PreparedMySQLFenceReceipt, error) {
	var zero PreparedMySQLFenceReceipt
	scope, observation, err := executionplan.OpenMySQLFenceReadbackReport(wire, replacement)
	if err != nil || observation.ObservedAt.After(at) {
		return zero, invalidInterruptedMySQLFence()
	}
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	attempt := loaded.view.Attempt.Attempt
	if !workexecution.SameAssignment(scope.Forward, attempt) || attempt.StartedAt == nil ||
		!scope.Forward.StartedAt.Equal(*attempt.StartedAt) || loaded.view.CurrentExecutor {
		return zero, invalidInterruptedMySQLFence()
	}
	raw, err := (proto.MarshalOptions{Deterministic: true}).Marshal(wire.GetObserved())
	if err != nil {
		return zero, err
	}
	request := MySQLFenceReceiptRequest{GrantRevision: scope.GrantRevision, ObservedAt: observation.ObservedAt,
		Present: observation.Present, Absence: observation.Absence}
	witness := storedMySQLFenceReceipt{Attempt: ref, Request: request, GrantedAt: scope.GrantedAt,
		DisabledRevision: scope.Disabled.Revision, ShutdownRevision: scope.Shutdown.Revision,
		Recovery: base64.RawStdEncoding.EncodeToString(raw)}
	if len(loaded.state.Cutover.Receipts) >= 2 {
		return repository.replayInterruptedMySQLFenceReceipt(ctx, ref, revision, loaded, replacement, witness)
	}
	lease, err := repository.ReadInterruptedMySQLFenceReadback(ctx, ref, revision, replacement, scope.LeaseRevision, at)
	if err != nil {
		return zero, err
	}
	defer lease.Inspection.Clear()
	if !lease.AdmittedAt.Equal(scope.AdmittedAt) || !lease.ExpiresAt.Equal(scope.ExpiresAt) ||
		!lease.Inspection.GrantedAt.Equal(scope.GrantedAt) || lease.Inspection.GrantRevision != scope.GrantRevision ||
		!sameMySQLFenceReadbackAction(scope.Disabled, lease.Inspection.Disabled) ||
		!sameMySQLFenceReadbackAction(scope.Shutdown, lease.Inspection.Shutdown) {
		return zero, invalidInterruptedMySQLFence()
	}
	_, bound, candidate, err := executionplan.OpenMySQLFenceReadbackDelivery(
		&agentpb.BackingChangeMySQLFenceReadbackDelivery{
			Scope: wire.GetObserved().
				GetRecovered(),
			Assignment: lease.Inspection.Assignment, Candidate: lease.Inspection.Candidate,
		},
		replacement,
	)
	if err != nil {
		return zero, err
	}
	inputs, inputGuard, err := repository.readInstanceInputs(ctx, ref, revision, loaded)
	if err != nil {
		return zero, err
	}
	defer clearInterruptedPostgresServingInputs(inputs)
	prior := executionplan.BackingInstancePriorProof{Runtime: bound.Prior, Absence: bound.PriorAbsence}
	actions := mysqlFenceActionSet{disabledRevision: scope.Disabled.Revision, shutdownRevision: scope.Shutdown.Revision}
	if scope.Shutdown.Recorded != nil {
		actions.shutdown = *scope.Shutdown.Recorded
	}
	if err := validateMySQLFenceObservation(request, prior, candidate.Dormant, actions,
		scope.GrantedAt, reviewedMySQLFenceAttachIDs(inputs.Access)); err != nil {
		return zero, err
	}
	guards, err := keyvalue.MergeExactGuards(lease.Change.Conditions, []keyvalue.Condition{inputGuard})
	if err != nil {
		return zero, err
	}
	receipt, prepared, err := prepareMySQLReadbackTransition(loaded, ref, *bound.Cutover.Pending, scope.GrantRevision,
		mysqlFenceReceiptKey(ref.WorkID), mysqlFenceReceiptKind, witness, guards, at)
	if err != nil {
		return zero, err
	}
	return PreparedMySQLFenceReceipt{PreparedReceipt: PreparedReceipt{Change: prepared}, Receipt: receipt}, nil
}

func sameMySQLFenceReadbackAction(
	wire executionplan.MySQLFenceActionAcknowledgement,
	saved *RecordedMySQLFenceAction,
) bool {
	if saved == nil {
		return wire.Recorded == nil && wire.Revision == 0
	}
	return wire.Recorded != nil && *wire.Recorded == saved.Request && wire.Revision == saved.Revision
}

func (repository *Repository) replayInterruptedMySQLFenceReceipt(ctx context.Context, ref AttemptRef, revision int64,
	loaded snapshot, replacement workexecution.Identity, expected storedMySQLFenceReceipt,
) (PreparedMySQLFenceReceipt, error) {
	var zero PreparedMySQLFenceReceipt
	executor, err := repository.readInterruptedMySQLServingExecutor(
		ctx,
		revision,
		loaded.view.ExecutorRevision,
		replacement,
	)
	if err != nil {
		return zero, err
	}
	receipt := loaded.state.Cutover.Receipts[1]
	saved, recorded, guards, err := readMySQLCommittedReceipt[storedMySQLFenceReceipt](ctx, repository, ref, revision,
		receipt, mysqlFenceReceiptKey(ref.WorkID), mysqlFenceReceiptKind)
	if err != nil || saved.Attempt != expected.Attempt || saved.Recovery != expected.Recovery ||
		saved.Request.GrantRevision != guards[2].ModRevision {
		return zero, invalidInterruptedMySQLFence()
	}
	if _, err := openRetainedMySQLFenceReadback(loaded.view.Attempt.Attempt, saved, recorded); err != nil {
		return zero, err
	}
	guards, err = keyvalue.MergeExactGuards(loaded.guards(ref), append(guards, executor))
	if err != nil {
		return zero, err
	}
	return PreparedMySQLFenceReceipt{Receipt: receipt, PreparedReceipt: PreparedReceipt{ReplayRevision: recorded,
		Change: workqueue.Change{Conditions: guards}}}, nil
}

func openRetainedMySQLFenceReadback(attempt workexecution.Attempt, witness storedMySQLFenceReceipt, revision int64,
) (*agentpb.BackingChangeMySQLFenceReport, error) {
	raw, err := base64.RawStdEncoding.DecodeString(witness.Recovery)
	var wire agentpb.BackingChangeMySQLFenceReport
	if err != nil || base64.RawStdEncoding.EncodeToString(raw) != witness.Recovery ||
		proto.Unmarshal(raw, &wire) != nil {
		return nil, invalidInterruptedMySQLFence()
	}
	canonical, err := (proto.MarshalOptions{Deterministic: true}).Marshal(&wire)
	if err != nil || !bytes.Equal(raw, canonical) {
		return nil, invalidInterruptedMySQLFence()
	}
	authority := wire.GetRecovered()
	actor := workexecution.Identity{Executor: workexecution.Agent, HostID: authority.GetReplacementHostId(),
		AgentID: authority.GetReplacementAgentId(), Generation: authority.GetReplacementGeneration()}
	scope, _, err := executionplan.OpenMySQLFenceReadbackReport(
		&agentpb.BackingChangeMySQLFenceReadbackReport{Observed: &wire},
		actor,
	)
	if err != nil || !workexecution.SameAssignment(attempt, scope.Forward) || attempt.StartedAt == nil ||
		!scope.Forward.StartedAt.Equal(*attempt.StartedAt) || scope.LeaseRevision >= revision ||
		scope.GrantRevision != witness.Request.GrantRevision || !scope.GrantedAt.Equal(witness.GrantedAt) ||
		scope.Disabled.Revision != witness.DisabledRevision || scope.Shutdown.Revision != witness.ShutdownRevision {
		return nil, invalidInterruptedMySQLFence()
	}
	expected, err := executionplan.EncodeMySQLFenceReport(wire.GetScope(), executionplan.MySQLFenceObservation{
		ObservedAt: witness.Request.ObservedAt, Present: witness.Request.Present, Absence: witness.Request.Absence,
	})
	if err != nil {
		return nil, err
	}
	expected.Recovered = authority
	if !proto.Equal(expected, &wire) {
		return nil, invalidInterruptedMySQLFence()
	}
	return &wire, nil
}
