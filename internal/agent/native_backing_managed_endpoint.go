package agent

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/agent/backupruntime"
	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

const (
	managedEndpointDispatchKind = "backing_change_managed_endpoint_dispatch"
	managedEndpointReportKind   = "backing_change_managed_endpoint_report"
)

// SwitchManagedBackingEndpoint executes a pending native Managed switch after
// the worker has authenticated its started candidate and taken the local claim.
func (exchange *nativeExchange) SwitchManagedBackingEndpoint(
	ctx context.Context,
	taskRunner runner.Runner,
	bound executionplan.BoundBackingChange,
	running workexecution.Attempt,
	candidate executionplan.StartedBackingPostgresCandidate,
	verifyActivation func(context.Context) error,
) (backingchange.Cutover, int64, error) {
	var zero backingchange.Cutover
	if ctx == nil || taskRunner == nil || running.Executor != exchange.identity || running.StartedAt == nil ||
		!workexecution.SameAssignment(
			bound.Attempt,
			running,
		) || bound.ManagedEndpoint == nil || bound.Cutover.Pending == nil {
		return zero, 0, invalidNativeManagedEndpoint()
	}
	input := backupruntime.ManagedEndpointSwitchInput{
		Attempt: running, Plan: bound.Plan, Progress: bound.Cutover, GrantRevision: bound.PendingGrantRevision,
		Reviewed: *bound.ManagedEndpoint, AuthorityInput: bound.ManagedEndpointInput, Candidate: candidate,
	}
	admit := func(ctx context.Context, attempt workexecution.Attempt, grantRevision int64) (backingchange.ManagedEndpointAdmission, error) {
		return exchange.requestManagedEndpointAdmission(
			ctx,
			attempt,
			input.Reviewed,
			input.AuthorityInput,
			*bound.Cutover.Pending,
			grantRevision,
		)
	}
	observation, err := backupruntime.SwitchManagedBackingEndpoint(ctx, taskRunner, input, admit, verifyActivation)
	if err != nil {
		return zero, 0, err
	}
	receipt, revision, err := exchange.reportManagedEndpointSwitch(ctx, running, observation)
	if err != nil {
		return zero, 0, err
	}
	progress, err := bound.Cutover.Acknowledge(bound.Plan, receipt)
	if err != nil {
		return zero, 0, err
	}
	return progress, revision, nil
}

func (exchange *nativeExchange) requestManagedEndpointAdmission(
	ctx context.Context,
	attempt workexecution.Attempt,
	authority backingchange.ManagedEndpointAuthority,
	reference workexecution.Input,
	effect backingchange.Effect,
	grantRevision int64,
) (backingchange.ManagedEndpointAdmission, error) {
	var zero backingchange.ManagedEndpointAdmission
	request, err := executionplan.EncodeManagedEndpointRequest(attempt, grantRevision, reference)
	if err != nil {
		return zero, err
	}
	_, key, err := backingChangeProofResponseKey(false, grantRevision, request, "", managedEndpointDispatchKind)
	if err != nil {
		return zero, err
	}
	reply, err := exchange.request(
		ctx,
		&agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangeManagedEndpointRequest{
			BackingChangeManagedEndpointRequest: request,
		}},
		request.GetAttempt(),
		managedEndpointDispatchKind,
		key,
	)
	if err != nil {
		return zero, err
	}
	admitted, err := executionplan.OpenManagedEndpointAdmission(
		reply.GetBackingChangeManagedEndpointAdmission(),
		request,
	)
	if err != nil || admitted.Effect != effect || admitted.AuthorityInput != reference ||
		admitted.GrantRevision != grantRevision ||
		admitted.AdmittedAt.Before(*attempt.StartedAt) {
		return zero, invalidNativeManagedEndpoint()
	}
	admitted.Authority = authority
	return admitted, nil
}

func (exchange *nativeExchange) reportManagedEndpointSwitch(ctx context.Context, attempt workexecution.Attempt,
	observation backingchange.ManagedEndpointSwitchReport,
) (backingchange.Receipt, int64, error) {
	if observation.ObservedAt.After(time.Now()) {
		return backingchange.Receipt{}, 0, invalidNativeManagedEndpoint()
	}
	request, err := executionplan.EncodeManagedEndpointReport(attempt, observation)
	if err != nil {
		return backingchange.Receipt{}, 0, err
	}
	_, key, err := backingChangeProofResponseKey(
		false,
		observation.DispatchRevision,
		request,
		"",
		managedEndpointReportKind,
	)
	if err != nil {
		return backingchange.Receipt{}, 0, err
	}
	reply, err := exchange.request(
		ctx,
		&agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangeManagedEndpointReport{
			BackingChangeManagedEndpointReport: request,
		}},
		request.GetAttempt(),
		managedEndpointReportKind,
		key,
	)
	if err != nil {
		return backingchange.Receipt{}, 0, err
	}
	return executionplan.OpenManagedEndpointAck(reply.GetBackingChangeManagedEndpointAck(), request)
}

func backingExtendedCheckpointRoute(
	message *agentpb.ControllerMessage,
) (*agentpb.WorkAttemptIdentity, string, string, bool, error) {
	if identity, kind, key, matched, err := managedPostgresAdoptionResponseRoute(message); matched {
		return identity, kind, key, true, err
	}
	if identity, kind, key, matched, err := postgresReplicationResponseRoute(message); matched {
		return identity, kind, key, true, err
	}
	if ack := message.GetBackingChangeMysqlServingAccessAck(); ack != nil {
		return mySQLServingAccessResponseRoute(ack)
	}
	if ack := message.GetBackingChangeManagedPostgresStorageRetirementAck(); ack != nil {
		return managedPostgresStorageRetirementResponseRoute(ack)
	}
	if identity, kind, key, matched, err := interruptedManagedPostgresFenceShutdownResponseRoute(message); matched {
		return identity, kind, key, true, err
	}
	if identity, kind, key, matched, err := managedPostgresRestartResponseRoute(message); matched {
		return identity, kind, key, true, err
	}
	switch payload := message.GetPayload().(type) {
	case *agentpb.ControllerMessage_BackingChangeManagedPostgresDormantGrant:
		reply := payload.BackingChangeManagedPostgresDormantGrant
		request := reply.GetAccepted()
		if _, err := executionplan.OpenManagedPostgresDormantGrant(reply, request); err != nil {
			return nil, "", "", true, err
		}
		_, key, err := backingChangeProofResponseKey(false, request.GetGrantRevision(), request, "", managedPostgresDormancyKind)
		return request.GetAttempt(), managedPostgresDormancyKind, key, true, err
	case *agentpb.ControllerMessage_BackingChangeManagedEndpointAdmission:
		reply := payload.BackingChangeManagedEndpointAdmission
		request := reply.GetAccepted()
		if _, err := executionplan.OpenManagedEndpointAdmission(reply, request); err != nil {
			return nil, "", "", true, err
		}
		_, key, err := backingChangeProofResponseKey(false, request.GetGrantRevision(), request, "", managedEndpointDispatchKind)
		return request.GetAttempt(), managedEndpointDispatchKind, key, true, err
	case *agentpb.ControllerMessage_BackingChangeManagedEndpointAck:
		reply := payload.BackingChangeManagedEndpointAck
		request := reply.GetAccepted()
		if _, _, err := executionplan.OpenManagedEndpointAck(reply, request); err != nil {
			return nil, "", "", true, err
		}
		wire := request.GetAttempt()
		identity := workexecution.Identity{Executor: workexecution.Agent, HostID: wire.GetHostId(),
			AgentID: wire.GetAgentId(), Generation: wire.GetExecutorGeneration()}
		_, report, err := executionplan.DecodeManagedEndpointReport(request, identity)
		if err != nil {
			return nil, "", "", true, err
		}
		_, key, err := backingChangeProofResponseKey(false, report.DispatchRevision, request, "", managedEndpointReportKind)
		return request.GetAttempt(), managedEndpointReportKind, key, true, err
	}
	return postgresRollbackAckRoute(message)
}

func invalidNativeManagedEndpoint() error {
	return errs.New(
		errs.KindStateConflict,
		"Managed Backing Service endpoint checkpoint differs from its exact assigned effect",
	)
}
