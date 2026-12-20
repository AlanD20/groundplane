package agent

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

const (
	managedPostgresRestartKind       = "backing_change_managed_postgres_restart"
	managedPostgresRestartActionKind = "backing_change_managed_postgres_restart_action"
	managedPostgresRestartReportKind = "backing_change_managed_postgres_restart_report"
)

func (exchange *nativeExchange) requestManagedPostgresRestartDelivery(
	ctx context.Context,
	attempt workexecution.Attempt,
) (
	*agentpb.BackingChangeManagedPostgresRestartDelivery, error,
) {
	if attempt.Executor != exchange.identity {
		return nil, invalidNativeManagedEndpoint()
	}
	request, err := executionplan.EncodeManagedPostgresRestartRequest(attempt, exchange.identity)
	if err != nil {
		return nil, err
	}
	reply, err := exchange.requestManagedPostgresRestart(
		ctx,
		&agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangeManagedPostgresRestartRequest{
			BackingChangeManagedPostgresRestartRequest: request,
		}},
		request.GetForward(),
		managedPostgresRestartKind,
		0,
		request,
	)
	if err != nil {
		return nil, err
	}
	delivery := reply.GetBackingChangeManagedPostgresRestartDelivery()
	if !proto.Equal(delivery.GetScope().GetRequest(), request) {
		executionplan.ClearManagedPostgresRestartDelivery(delivery)
		return nil, invalidNativeManagedEndpoint()
	}
	return delivery, nil
}

func (exchange *nativeExchange) requestManagedPostgresRestartAction(
	ctx context.Context,
	scope *agentpb.BackingChangeManagedPostgresRestartScope,
	before *executionplan.ManagedPostgresRestartObservation,
) (executionplan.ManagedPostgresRestartGrant, error) {
	request, err := executionplan.EncodeManagedPostgresRestartActionRequest(scope, before)
	if err != nil {
		return executionplan.ManagedPostgresRestartGrant{}, err
	}
	reply, err := exchange.requestManagedPostgresRestart(ctx,
		&agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangeManagedPostgresRestartActionRequest{
			BackingChangeManagedPostgresRestartActionRequest: request,
		}}, scope.GetRequest().GetForward(), managedPostgresRestartActionKind, scope.GetBasis().GetServingRevision(), request)
	if err != nil {
		return executionplan.ManagedPostgresRestartGrant{}, err
	}
	return executionplan.OpenManagedPostgresRestartGrant(reply.GetBackingChangeManagedPostgresRestartGrant(), request)
}

func (exchange *nativeExchange) reportManagedPostgresRestart(
	ctx context.Context,
	scope *agentpb.BackingChangeManagedPostgresRestartScope,
	report executionplan.ManagedPostgresRestartReport,
) error {
	wire, err := executionplan.EncodeManagedPostgresRestartReport(scope, report)
	if err != nil {
		return err
	}
	reply, err := exchange.requestManagedPostgresRestart(
		ctx,
		&agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangeManagedPostgresRestartReport{
			BackingChangeManagedPostgresRestartReport: wire,
		}},
		scope.GetRequest().GetForward(),
		managedPostgresRestartReportKind,
		report.ActionRevision,
		wire,
	)
	if err != nil {
		return err
	}
	_, err = executionplan.OpenManagedPostgresRestartAck(reply.GetBackingChangeManagedPostgresRestartAck(), wire)
	return err
}

func (exchange *nativeExchange) requestManagedPostgresRestart(ctx context.Context, message *agentpb.AgentMessage,
	attempt *agentpb.WorkAttemptIdentity, kind string, revision int64, request proto.Message,
) (*agentpb.ControllerMessage, error) {
	_, key, err := backingChangeProofResponseKey(false, revision, request, "", kind)
	if err != nil {
		return nil, err
	}
	return exchange.request(ctx, message, attempt, kind, key)
}

func managedPostgresRestartResponseRoute(
	message *agentpb.ControllerMessage,
) (*agentpb.WorkAttemptIdentity, string, string, bool, error) {
	var request proto.Message
	var attempt *agentpb.WorkAttemptIdentity
	var kind string
	var revision int64
	switch payload := message.GetPayload().(type) {
	case *agentpb.ControllerMessage_BackingChangeManagedPostgresRestartDelivery:
		wire := payload.BackingChangeManagedPostgresRestartDelivery.GetScope().GetRequest()
		attempt = wire.GetForward()
		if wire.GetActorGeneration() != attempt.GetExecutorGeneration() || wire.GetActorAgentId() != attempt.GetAgentId() ||
			wire.GetActorHostId() != attempt.GetHostId() {
			// Replacement deliveries are unsolicited assignments and have a
			// separate local work slot instead of a native request waiter.
			return nil, "", "", false, nil
		}
		request, kind = wire, managedPostgresRestartKind
	case *agentpb.ControllerMessage_BackingChangeManagedPostgresRestartGrant:
		reply := payload.BackingChangeManagedPostgresRestartGrant
		wire := reply.GetRequest()
		if _, err := executionplan.OpenManagedPostgresRestartGrant(reply, wire); err != nil {
			return nil, "", "", true, err
		}
		scope := wire.GetScope()
		attempt, kind, revision, request = scope.GetRequest().GetForward(), managedPostgresRestartActionKind, scope.GetBasis().GetServingRevision(), wire
	case *agentpb.ControllerMessage_BackingChangeManagedPostgresRestartAck:
		reply := payload.BackingChangeManagedPostgresRestartAck
		wire := reply.GetAccepted()
		if _, err := executionplan.OpenManagedPostgresRestartAck(reply, wire); err != nil {
			return nil, "", "", true, err
		}
		attempt = wire.GetScope().GetRequest().GetForward()
		kind, revision, request = managedPostgresRestartReportKind, wire.GetActionRevision(), wire
	default:
		return nil, "", "", false, nil
	}
	_, key, err := backingChangeProofResponseKey(false, revision, request, "", kind)
	return attempt, kind, key, true, err
}

func authorizeManagedPostgresRestartNativeRequest(message *agentpb.AgentMessage, attempt *agentpb.WorkAttemptIdentity,
	authenticated workexecution.Identity,
) (bool, error) {
	var wire *agentpb.BackingChangeManagedPostgresRestartRequest
	var err error
	switch payload := message.GetPayload().(type) {
	case *agentpb.AgentMessage_BackingChangeManagedPostgresRestartRequest:
		wire = payload.BackingChangeManagedPostgresRestartRequest
		_, err = executionplan.OpenManagedPostgresRestartRequest(wire, authenticated)
	case *agentpb.AgentMessage_BackingChangeManagedPostgresRestartActionRequest:
		request := payload.BackingChangeManagedPostgresRestartActionRequest
		wire = request.GetScope().GetRequest()
		_, _, err = executionplan.OpenManagedPostgresRestartActionRequest(request, authenticated)
	case *agentpb.AgentMessage_BackingChangeManagedPostgresRestartReport:
		report := payload.BackingChangeManagedPostgresRestartReport
		wire = report.GetScope().GetRequest()
		_, _, err = executionplan.OpenManagedPostgresRestartReport(report, authenticated)
	default:
		return false, nil
	}
	if err != nil || !proto.Equal(wire.GetForward(), attempt) {
		return true, invalidNativeManagedEndpoint()
	}
	return true, nil
}

func managedPostgresRestartPolicyObservation(
	seen composehelper.ManagedPostgresRestartPolicyObservation,
) executionplan.ManagedPostgresRestartObservation {
	return executionplan.ManagedPostgresRestartObservation{
		Serving:       seen.Serving,
		EndpointEpoch: seen.Endpoint.ActiveGeneration,
		ConfigSHA256:  seen.ConfigSHA256,
		Policy:        seen.Policy,
	}
}

func managedRestartDockerGrant(
	scope executionplan.ManagedPostgresRestartScope,
	grant executionplan.ManagedPostgresRestartGrant,
	policy backingchange.RestartPolicy,
) (composehelper.ManagedPostgresRestartPolicyGrant, error) {
	if grant.Absent || grant.Revision <= scope.Basis.ServingRevision || policy != scope.Basis.Policy {
		return composehelper.ManagedPostgresRestartPolicyGrant{}, invalidNativeManagedEndpoint()
	}
	return composehelper.ManagedPostgresRestartPolicyGrant{
		SwitchRevision: scope.SwitchRevision,
		Revision:       grant.Revision,
		ApprovedPolicy: policy,
		AdmittedAt:     grant.AdmittedAt,
		ExpiresAt:      grant.ExpiresAt,
		Replay:         grant.Replay,
	}, nil
}
