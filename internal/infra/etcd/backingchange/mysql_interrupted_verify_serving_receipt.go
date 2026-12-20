package backingchange

import (
	"context"
	"encoding/base64"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func (repository *Repository) PrepareInterruptedMySQLVerifyServingReceipt(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	wire *agentpb.BackingChangeMySQLVerifyServingReadbackReport,
	replacement workexecution.Identity,
	at time.Time,
) (PreparedMySQLVerifyServing, error) {
	var zero PreparedMySQLVerifyServing
	scope, observation, err := executionplan.OpenMySQLVerifyServingReadbackReport(wire, replacement)
	if err != nil || observation.ObservedAt.After(at) {
		return zero, invalidMySQLVerifyServing()
	}
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	attempt := loaded.view.Attempt.Attempt
	if !workexecution.SameAssignment(scope.Forward, attempt) || attempt.StartedAt == nil ||
		!scope.Forward.StartedAt.Equal(*attempt.StartedAt) || loaded.view.CurrentExecutor {
		return zero, invalidMySQLVerifyServing()
	}
	raw, err := (proto.MarshalOptions{Deterministic: true}).Marshal(wire.GetObserved())
	if err != nil {
		return zero, err
	}
	witness := storedMySQLVerifyServing{Attempt: environmentprojection.BackingMySQLRestoreAttempt(ref),
		Request: MySQLVerifyServingRequest(observation), Recovery: base64.RawStdEncoding.EncodeToString(raw)}
	if len(loaded.state.Cutover.Receipts) == 6 {
		return repository.replayInterruptedMySQLVerifyServingReceipt(ctx, ref, revision, loaded, replacement, witness)
	}
	probeScope := proto.CloneOf(wire.GetObserved())
	probeScope.AccessProofRevision = 0
	access, err := repository.PrepareInterruptedMySQLServingAccess(
		ctx,
		ref,
		revision,
		scope.EndpointRevision,
		probeScope,
		replacement,
		at,
	)
	if err != nil {
		return zero, err
	}
	defer access.Clear()
	if observation.AccessProofRevision != access.ProofRevision ||
		(len(access.Consumers) == 0) != (access.ProofRevision == 0) ||
		observation.ObservedAt.Before(access.VerifiedAt) {
		return zero, invalidMySQLVerifyServing()
	}
	receipt, prepared, err := prepareMySQLReadbackTransition(loaded, ref, observation.Grant, observation.GrantRevision,
		mysqlVerifyServingKey(ref.WorkID), mysqlVerifyServingKind, witness, access.Conditions, at)
	if err != nil {
		return zero, err
	}
	return PreparedMySQLVerifyServing{PreparedReceipt: PreparedReceipt{Change: prepared}, Receipt: receipt}, nil
}

func (repository *Repository) replayInterruptedMySQLVerifyServingReceipt(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	loaded snapshot,
	replacement workexecution.Identity,
	expected storedMySQLVerifyServing,
) (PreparedMySQLVerifyServing, error) {
	var zero PreparedMySQLVerifyServing
	executor, err := repository.readInterruptedMySQLServingExecutor(
		ctx,
		revision,
		loaded.view.ExecutorRevision,
		replacement,
	)
	if err != nil {
		return zero, err
	}
	receipt := loaded.state.Cutover.Receipts[5]
	saved, recorded, guards, err := readMySQLCommittedReceipt[storedMySQLVerifyServing](ctx, repository, ref, revision,
		receipt, mysqlVerifyServingKey(ref.WorkID), mysqlVerifyServingKind)
	if err != nil || saved != expected || saved.Request.GrantRevision != guards[2].ModRevision {
		return zero, invalidMySQLVerifyServing()
	}
	guards, err = keyvalue.MergeExactGuards(loaded.guards(ref), append(guards, executor))
	if err != nil {
		return zero, err
	}
	return PreparedMySQLVerifyServing{Receipt: receipt, PreparedReceipt: PreparedReceipt{ReplayRevision: recorded,
		Change: workqueue.Change{Conditions: guards}}}, nil
}
