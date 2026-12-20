package backingchange

import (
	"bytes"
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func (repository *Repository) PrepareInterruptedMySQLEndpointReceipt(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	wire *agentpb.BackingChangeMySQLEndpointReadbackReport,
	replacement workexecution.Identity,
	at time.Time,
) (PreparedMySQLDirectEndpoint, error) {
	var zero PreparedMySQLDirectEndpoint
	scope, observation, err := executionplan.OpenMySQLEndpointReadbackReport(wire, replacement)
	if err != nil || observation.ObservedAt.After(at) {
		return zero, invalidMySQLDirectEndpoint()
	}
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	attempt := loaded.view.Attempt.Attempt
	if !workexecution.SameAssignment(scope.Forward, attempt) || attempt.StartedAt == nil ||
		!scope.Forward.StartedAt.Equal(*attempt.StartedAt) || loaded.view.CurrentExecutor {
		return zero, invalidMySQLDirectEndpoint()
	}
	raw, err := (proto.MarshalOptions{Deterministic: true}).Marshal(wire)
	if err != nil {
		return zero, err
	}
	if len(loaded.state.Cutover.Receipts) >= 5 {
		return repository.replayInterruptedMySQLEndpointReceipt(ctx, ref, revision, loaded, replacement, raw)
	}
	lease, err := repository.ReadInterruptedMySQLEndpointReadback(
		ctx,
		ref,
		revision,
		replacement,
		scope.LeaseRevision,
		at,
	)
	if err != nil {
		return zero, err
	}
	defer lease.Inspection.Clear()
	if !lease.AdmittedAt.Equal(scope.AdmittedAt) || !lease.ExpiresAt.Equal(scope.ExpiresAt) ||
		scope.StartedRevision != lease.Inspection.StartedRevision || scope.GrantRevision != lease.Inspection.GrantRevision ||
		observation.ObservedAt.Before(lease.Inspection.GrantAt) {
		return zero, invalidMySQLDirectEndpoint()
	}
	if err := executionplan.ValidateMySQLEndpointReadbackObservation(wire, replacement, lease.Inspection.Assignment); err != nil {
		return zero, err
	}
	request := mysqlEndpointReadbackRequest(observation)
	witness := storedMySQLDirectEndpoint{Attempt: ref, Request: request, StartedProof: scope.Grant.After, Recovery: raw}
	receipt, prepared, err := prepareMySQLReadbackTransition(loaded, ref, request.Grant, request.GrantRevision,
		mysqlDirectEndpointKey(ref.WorkID), mysqlDirectEndpointKind, witness, lease.Change.Conditions, at)
	if err != nil {
		return zero, err
	}
	return PreparedMySQLDirectEndpoint{PreparedReceipt: PreparedReceipt{Change: prepared}, Receipt: receipt}, nil
}

func (repository *Repository) replayInterruptedMySQLEndpointReceipt(ctx context.Context, ref AttemptRef, revision int64,
	loaded snapshot, replacement workexecution.Identity, raw []byte,
) (PreparedMySQLDirectEndpoint, error) {
	var zero PreparedMySQLDirectEndpoint
	executor, err := repository.readInterruptedMySQLServingExecutor(
		ctx,
		revision,
		loaded.view.ExecutorRevision,
		replacement,
	)
	if err != nil {
		return zero, err
	}
	saved, err := repository.readMySQLHistoricalDirectEndpoint(ctx, ref, revision, loaded)
	if err != nil || !bytes.Equal(saved.Recovery, raw) {
		return zero, invalidMySQLDirectEndpoint()
	}
	guards, err := keyvalue.MergeExactGuards(loaded.guards(ref), append(saved.Conditions, executor))
	if err != nil {
		return zero, err
	}
	return PreparedMySQLDirectEndpoint{PreparedReceipt: PreparedReceipt{ReplayRevision: saved.Revision,
		Change: workqueue.Change{Conditions: guards}}, Receipt: saved.Receipt}, nil
}

func mysqlEndpointReadbackRequest(
	observation executionplan.MySQLDirectEndpointWireObservation,
) MySQLDirectEndpointRequest {
	return MySQLDirectEndpointRequest{Grant: observation.Grant, GrantRevision: observation.GrantRevision,
		ObservedAt: observation.ObservedAt, StableAlias: observation.StableAlias, Started: mysqlStartReadbackRequest(observation.Started)}
}

func openRetainedMySQLEndpointReadback(attempt workexecution.Attempt, request MySQLDirectEndpointRequest,
	raw []byte, revision int64, started *agentpb.BackingChangeMySQLCandidateStartedReport,
) (*agentpb.BackingChangeMySQLEndpointReadbackReport, error) {
	var wire agentpb.BackingChangeMySQLEndpointReadbackReport
	if proto.Unmarshal(raw, &wire) != nil {
		return nil, invalidMySQLDirectEndpoint()
	}
	scope := wire.GetScope()
	replacement := workexecution.Identity{Executor: workexecution.Agent, HostID: scope.GetReplacementHostId(),
		AgentID: scope.GetReplacementAgentId(), Generation: scope.GetReplacementGeneration()}
	opened, observation, err := executionplan.OpenMySQLEndpointReadbackReport(&wire, replacement)
	canonical, marshalErr := (proto.MarshalOptions{Deterministic: true}).Marshal(&wire)
	if err != nil || marshalErr != nil || !bytes.Equal(raw, canonical) ||
		!workexecution.SameAssignment(opened.Forward, attempt) ||
		attempt.StartedAt == nil ||
		!opened.Forward.StartedAt.Equal(*attempt.StartedAt) ||
		opened.LeaseRevision >= revision ||
		mysqlEndpointReadbackRequest(observation) != request ||
		!proto.Equal(scope.GetStarted().GetReport(), started) {
		return nil, invalidMySQLDirectEndpoint()
	}
	return &wire, nil
}
