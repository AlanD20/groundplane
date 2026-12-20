package agentchannel

import (
	"context"

	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type postgresRollbackCheckpointOwner interface {
	ReportManagedPostgresRollbackPreflight(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangeManagedPostgresRollbackPreflightReport,
	) (*agentpb.BackingChangeManagedPostgresRollbackPreflightAck, error)
	ManagedPostgresRollbackFenceGrant(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangeManagedPostgresRollbackFenceGrantRequest,
	) (*agentpb.BackingChangeManagedPostgresRollbackFenceGrant, error)
	ManagedPostgresRollbackFenceAction(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangeManagedPostgresRollbackFenceActionRequest,
	) (*agentpb.BackingChangeManagedPostgresRollbackFenceActionAck, error)
	ReportManagedPostgresRollbackFenced(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangeManagedPostgresRollbackFencedReport,
	) (*agentpb.BackingChangeManagedPostgresRollbackFencedAck, error)
	ManagedPostgresRollbackOriginalArtifact(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangeManagedPostgresRollbackOriginalArtifactRequest,
	) (*agentpb.BackingChangeManagedPostgresRollbackOriginalArtifactDelivery, error)
	ReportManagedPostgresRollbackOriginal(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangeManagedPostgresRollbackOriginalReport,
	) (*agentpb.BackingChangeManagedPostgresRollbackOriginalAck, error)
	ManagedPostgresRollbackEnableOriginal(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangeManagedPostgresRollbackEnableRequest,
	) (*agentpb.BackingChangeManagedPostgresRollbackEnableGrant, error)
	ReportManagedPostgresRollbackStarted(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangeManagedPostgresRollbackStartedReport,
	) (*agentpb.BackingChangeManagedPostgresRollbackStartedAck, error)
	ManagedPostgresRollbackSwitch(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangeManagedPostgresRollbackSwitchRequest,
	) (*agentpb.BackingChangeManagedPostgresRollbackSwitchGrant, error)
	ManagedPostgresRollbackSwitchDispatch(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangeManagedPostgresRollbackSwitchDispatchRequest,
	) (*agentpb.BackingChangeManagedPostgresRollbackSwitchDispatchAck, error)
	ReportManagedPostgresRollbackSwitch(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangeManagedPostgresRollbackSwitchReport,
	) (*agentpb.BackingChangeManagedPostgresRollbackSwitchAck, error)
	ManagedPostgresRollbackServing(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangeManagedPostgresRollbackServingRequest,
	) (*agentpb.BackingChangeManagedPostgresRollbackServingGrant, error)
	ManagedPostgresRollbackServingDispatch(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangeManagedPostgresRollbackServingDispatchRequest,
	) (*agentpb.BackingChangeManagedPostgresRollbackServingDispatchAck, error)
	ReportManagedPostgresRollbackServing(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangeManagedPostgresRollbackServingReport,
	) (*agentpb.BackingChangeManagedPostgresRollbackServingAck, error)
	ReportManagedPostgresRollbackServingRecovery(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangeManagedPostgresRollbackServingRecoveryReport,
	) (*agentpb.BackingChangeManagedPostgresRollbackServingRecoveryAck, error)
	ManagedPostgresRollbackPolicyTakeoverDispatch(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangeManagedPostgresRollbackPolicyTakeoverRequest,
	) (*agentpb.BackingChangeManagedPostgresRollbackPolicyTakeoverAck, error)
	ReportManagedPostgresRollbackSwitchRecovery(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangeManagedPostgresRollbackSwitchRecoveryReport,
	) (*agentpb.BackingChangeManagedPostgresRollbackSwitchRecoveryAck, error)
	ManagedPostgresRollbackSwitchTakeoverDispatch(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangeManagedPostgresRollbackSwitchTakeoverRequest,
	) (*agentpb.BackingChangeManagedPostgresRollbackSwitchTakeoverAck, error)
	ReportManagedPostgresRollbackStartedRecovery(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangeManagedPostgresRollbackStartedRecoveryReport,
	) (*agentpb.BackingChangeManagedPostgresRollbackStartedRecoveryAck, error)
	ManagedPostgresRollbackStartTakeoverDispatch(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangeManagedPostgresRollbackStartTakeoverRequest,
	) (*agentpb.BackingChangeManagedPostgresRollbackStartTakeoverAck, error)
	ReportManagedPostgresRollbackOriginalRecovery(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangeManagedPostgresRollbackOriginalRecoveryReport,
	) (*agentpb.BackingChangeManagedPostgresRollbackOriginalRecoveryAck, error)
	ReportManagedPostgresRollbackFencedRecovery(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangeManagedPostgresRollbackFencedRecoveryReport,
	) (*agentpb.BackingChangeManagedPostgresRollbackFencedRecoveryAck, error)
	ManagedPostgresRollbackShutdownTakeoverDispatch(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangeManagedPostgresRollbackShutdownTakeoverRequest,
	) (*agentpb.BackingChangeManagedPostgresRollbackShutdownTakeoverAck, error)
	PostgresRollbackInspection(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangePostgresRollbackInspectionRequest,
	) (*agentpb.BackingChangePostgresRollbackInspectionDelivery, error)
	PostgresRollbackFencePreflight(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangePostgresRollbackFencePreflight,
	) (*agentpb.BackingChangePostgresRollbackFenceGrant, error)
	PostgresRollbackFenceAction(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangePostgresRollbackFenceActionRequest,
	) (*agentpb.BackingChangePostgresRollbackFenceActionAck, error)
	PostgresRollbackFenceReport(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangePostgresRollbackFenceReport,
	) (*agentpb.BackingChangePostgresRollbackFenceReceiptAck, error)
	PostgresRollbackOriginalReport(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangePostgresRollbackOriginalReport,
	) (*agentpb.BackingChangePostgresRollbackOriginalAck, error)
	PostgresRollbackEnable(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangePostgresRollbackEnableRequest,
	) (*agentpb.BackingChangePostgresRollbackEnableGrant, error)
	PostgresRollbackStarted(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangePostgresRollbackStartedReport,
	) (*agentpb.BackingChangePostgresRollbackStartedAck, error)
	PostgresRollbackServing(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangePostgresRollbackServingReport,
	) (*agentpb.BackingChangePostgresRollbackServingAck, error)
	PostgresRollbackRestart(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangePostgresRollbackRestartRequest,
	) (*agentpb.BackingChangePostgresRollbackRestartGrant, error)
	PostgresRollbackRestartReport(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangePostgresRollbackRestartReport,
	) (*agentpb.BackingChangePostgresRollbackRestartAck, error)
}

func (server *Server) postgresRollbackCheckpoint(session *Session, generation uint64, message *agentpb.AgentMessage) (
	bool, *agentpb.ControllerMessage, error,
) {
	switch message.GetPayload().(type) {
	case *agentpb.AgentMessage_BackingChangePostgresRollbackFencePreflight, *agentpb.AgentMessage_BackingChangePostgresRollbackFenceActionRequest,
		*agentpb.AgentMessage_BackingChangePostgresRollbackFenceReport, *agentpb.AgentMessage_BackingChangePostgresRollbackOriginalReport,
		*agentpb.AgentMessage_BackingChangePostgresRollbackInspectionRequest, *agentpb.AgentMessage_BackingChangePostgresRollbackEnableRequest,
		*agentpb.AgentMessage_BackingChangePostgresRollbackStartedReport, *agentpb.AgentMessage_BackingChangePostgresRollbackServingReport,
		*agentpb.AgentMessage_BackingChangePostgresRollbackRestartRequest, *agentpb.AgentMessage_BackingChangePostgresRollbackRestartReport,
		*agentpb.AgentMessage_BackingChangeManagedPostgresRollbackPreflightReport,
		*agentpb.AgentMessage_BackingChangeManagedPostgresRollbackFenceGrantRequest,
		*agentpb.AgentMessage_BackingChangeManagedPostgresRollbackFenceActionRequest,
		*agentpb.AgentMessage_BackingChangeManagedPostgresRollbackFencedReport,
		*agentpb.AgentMessage_BackingChangeManagedPostgresRollbackOriginalArtifactRequest,
		*agentpb.AgentMessage_BackingChangeManagedPostgresRollbackOriginalReport,
		*agentpb.AgentMessage_BackingChangeManagedPostgresRollbackEnableRequest,
		*agentpb.AgentMessage_BackingChangeManagedPostgresRollbackStartedReport,
		*agentpb.AgentMessage_BackingChangeManagedPostgresRollbackSwitchRequest,
		*agentpb.AgentMessage_BackingChangeManagedPostgresRollbackSwitchDispatchRequest,
		*agentpb.AgentMessage_BackingChangeManagedPostgresRollbackSwitchReport,
		*agentpb.AgentMessage_BackingChangeManagedPostgresRollbackServingRequest,
		*agentpb.AgentMessage_BackingChangeManagedPostgresRollbackServingDispatchRequest,
		*agentpb.AgentMessage_BackingChangeManagedPostgresRollbackServingReport,
		*agentpb.AgentMessage_BackingChangeManagedPostgresRollbackServingRecoveryReport,
		*agentpb.AgentMessage_BackingChangeManagedPostgresRollbackPolicyTakeoverRequest,
		*agentpb.AgentMessage_BackingChangeManagedPostgresRollbackSwitchRecoveryReport,
		*agentpb.AgentMessage_BackingChangeManagedPostgresRollbackSwitchTakeoverRequest,
		*agentpb.AgentMessage_BackingChangeManagedPostgresRollbackStartedRecoveryReport,
		*agentpb.AgentMessage_BackingChangeManagedPostgresRollbackStartTakeoverRequest,
		*agentpb.AgentMessage_BackingChangeManagedPostgresRollbackOriginalRecoveryReport,
		*agentpb.AgentMessage_BackingChangeManagedPostgresRollbackFencedRecoveryReport,
		*agentpb.AgentMessage_BackingChangeManagedPostgresRollbackShutdownTakeoverRequest:
	default:
		return false, nil, nil
	}
	if server.backingChangeGrants == nil || server.maintenance {
		return true, nil, status.Error(
			codes.FailedPrecondition,
			"Backing Service rollback checkpoints are unavailable on this channel",
		)
	}
	authorization, err := server.authenticatedWorkIdentity(session.ctx, session, generation)
	if err != nil {
		return true, nil, taskStoreStatus(err)
	}
	owner := server.backingChangeGrants
	reply := &agentpb.ControllerMessage{}
	switch payload := message.GetPayload().(type) {
	case *agentpb.AgentMessage_BackingChangeManagedPostgresRollbackPreflightReport:
		ack, checkpointErr := owner.ReportManagedPostgresRollbackPreflight(session.ctx, authorization, payload.BackingChangeManagedPostgresRollbackPreflightReport)
		reply.Payload, err = &agentpb.ControllerMessage_BackingChangeManagedPostgresRollbackPreflightAck{
			BackingChangeManagedPostgresRollbackPreflightAck: ack}, checkpointErr
	case *agentpb.AgentMessage_BackingChangeManagedPostgresRollbackFenceGrantRequest:
		ack, checkpointErr := owner.ManagedPostgresRollbackFenceGrant(session.ctx, authorization, payload.BackingChangeManagedPostgresRollbackFenceGrantRequest)
		reply.Payload, err = &agentpb.ControllerMessage_BackingChangeManagedPostgresRollbackFenceGrant{
			BackingChangeManagedPostgresRollbackFenceGrant: ack}, checkpointErr
	case *agentpb.AgentMessage_BackingChangeManagedPostgresRollbackFenceActionRequest:
		ack, checkpointErr := owner.ManagedPostgresRollbackFenceAction(session.ctx, authorization, payload.BackingChangeManagedPostgresRollbackFenceActionRequest)
		reply.Payload, err = &agentpb.ControllerMessage_BackingChangeManagedPostgresRollbackFenceActionAck{
			BackingChangeManagedPostgresRollbackFenceActionAck: ack}, checkpointErr
	case *agentpb.AgentMessage_BackingChangeManagedPostgresRollbackFencedReport:
		ack, checkpointErr := owner.ReportManagedPostgresRollbackFenced(session.ctx, authorization, payload.BackingChangeManagedPostgresRollbackFencedReport)
		reply.Payload, err = &agentpb.ControllerMessage_BackingChangeManagedPostgresRollbackFencedAck{
			BackingChangeManagedPostgresRollbackFencedAck: ack}, checkpointErr
	case *agentpb.AgentMessage_BackingChangeManagedPostgresRollbackOriginalArtifactRequest:
		artifact, checkpointErr := owner.ManagedPostgresRollbackOriginalArtifact(session.ctx, authorization, payload.BackingChangeManagedPostgresRollbackOriginalArtifactRequest)
		reply.Payload, err = &agentpb.ControllerMessage_BackingChangeManagedPostgresRollbackOriginalArtifactDelivery{
			BackingChangeManagedPostgresRollbackOriginalArtifactDelivery: artifact}, checkpointErr
	case *agentpb.AgentMessage_BackingChangeManagedPostgresRollbackOriginalReport:
		ack, checkpointErr := owner.ReportManagedPostgresRollbackOriginal(session.ctx, authorization, payload.BackingChangeManagedPostgresRollbackOriginalReport)
		reply.Payload, err = &agentpb.ControllerMessage_BackingChangeManagedPostgresRollbackOriginalAck{
			BackingChangeManagedPostgresRollbackOriginalAck: ack}, checkpointErr
	case *agentpb.AgentMessage_BackingChangeManagedPostgresRollbackEnableRequest:
		grant, checkpointErr := owner.ManagedPostgresRollbackEnableOriginal(session.ctx, authorization, payload.BackingChangeManagedPostgresRollbackEnableRequest)
		reply.Payload, err = &agentpb.ControllerMessage_BackingChangeManagedPostgresRollbackEnableGrant{
			BackingChangeManagedPostgresRollbackEnableGrant: grant}, checkpointErr
	case *agentpb.AgentMessage_BackingChangeManagedPostgresRollbackStartedReport:
		ack, checkpointErr := owner.ReportManagedPostgresRollbackStarted(session.ctx, authorization, payload.BackingChangeManagedPostgresRollbackStartedReport)
		reply.Payload, err = &agentpb.ControllerMessage_BackingChangeManagedPostgresRollbackStartedAck{
			BackingChangeManagedPostgresRollbackStartedAck: ack}, checkpointErr
	case *agentpb.AgentMessage_BackingChangeManagedPostgresRollbackSwitchRequest:
		grant, checkpointErr := owner.ManagedPostgresRollbackSwitch(session.ctx, authorization, payload.BackingChangeManagedPostgresRollbackSwitchRequest)
		reply.Payload, err = &agentpb.ControllerMessage_BackingChangeManagedPostgresRollbackSwitchGrant{
			BackingChangeManagedPostgresRollbackSwitchGrant: grant}, checkpointErr
	case *agentpb.AgentMessage_BackingChangeManagedPostgresRollbackSwitchDispatchRequest:
		ack, checkpointErr := owner.ManagedPostgresRollbackSwitchDispatch(session.ctx, authorization, payload.BackingChangeManagedPostgresRollbackSwitchDispatchRequest)
		reply.Payload, err = &agentpb.ControllerMessage_BackingChangeManagedPostgresRollbackSwitchDispatchAck{
			BackingChangeManagedPostgresRollbackSwitchDispatchAck: ack}, checkpointErr
	case *agentpb.AgentMessage_BackingChangeManagedPostgresRollbackSwitchReport:
		ack, checkpointErr := owner.ReportManagedPostgresRollbackSwitch(session.ctx, authorization, payload.BackingChangeManagedPostgresRollbackSwitchReport)
		reply.Payload, err = &agentpb.ControllerMessage_BackingChangeManagedPostgresRollbackSwitchAck{
			BackingChangeManagedPostgresRollbackSwitchAck: ack}, checkpointErr
	case *agentpb.AgentMessage_BackingChangeManagedPostgresRollbackServingRequest:
		grant, checkpointErr := owner.ManagedPostgresRollbackServing(session.ctx, authorization, payload.BackingChangeManagedPostgresRollbackServingRequest)
		reply.Payload, err = &agentpb.ControllerMessage_BackingChangeManagedPostgresRollbackServingGrant{
			BackingChangeManagedPostgresRollbackServingGrant: grant}, checkpointErr
	case *agentpb.AgentMessage_BackingChangeManagedPostgresRollbackServingDispatchRequest:
		ack, checkpointErr := owner.ManagedPostgresRollbackServingDispatch(session.ctx, authorization, payload.BackingChangeManagedPostgresRollbackServingDispatchRequest)
		reply.Payload, err = &agentpb.ControllerMessage_BackingChangeManagedPostgresRollbackServingDispatchAck{
			BackingChangeManagedPostgresRollbackServingDispatchAck: ack}, checkpointErr
	case *agentpb.AgentMessage_BackingChangeManagedPostgresRollbackServingReport:
		ack, checkpointErr := owner.ReportManagedPostgresRollbackServing(session.ctx, authorization, payload.BackingChangeManagedPostgresRollbackServingReport)
		reply.Payload, err = &agentpb.ControllerMessage_BackingChangeManagedPostgresRollbackServingAck{
			BackingChangeManagedPostgresRollbackServingAck: ack}, checkpointErr
	case *agentpb.AgentMessage_BackingChangeManagedPostgresRollbackServingRecoveryReport:
		ack, checkpointErr := owner.ReportManagedPostgresRollbackServingRecovery(session.ctx, authorization, payload.BackingChangeManagedPostgresRollbackServingRecoveryReport)
		reply.Payload, err = &agentpb.ControllerMessage_BackingChangeManagedPostgresRollbackServingRecoveryAck{
			BackingChangeManagedPostgresRollbackServingRecoveryAck: ack}, checkpointErr
	case *agentpb.AgentMessage_BackingChangeManagedPostgresRollbackPolicyTakeoverRequest:
		ack, checkpointErr := owner.ManagedPostgresRollbackPolicyTakeoverDispatch(session.ctx, authorization, payload.BackingChangeManagedPostgresRollbackPolicyTakeoverRequest)
		reply.Payload, err = &agentpb.ControllerMessage_BackingChangeManagedPostgresRollbackPolicyTakeoverAck{
			BackingChangeManagedPostgresRollbackPolicyTakeoverAck: ack}, checkpointErr
	case *agentpb.AgentMessage_BackingChangeManagedPostgresRollbackSwitchRecoveryReport:
		ack, checkpointErr := owner.ReportManagedPostgresRollbackSwitchRecovery(session.ctx, authorization, payload.BackingChangeManagedPostgresRollbackSwitchRecoveryReport)
		reply.Payload, err = &agentpb.ControllerMessage_BackingChangeManagedPostgresRollbackSwitchRecoveryAck{
			BackingChangeManagedPostgresRollbackSwitchRecoveryAck: ack}, checkpointErr
	case *agentpb.AgentMessage_BackingChangeManagedPostgresRollbackSwitchTakeoverRequest:
		ack, checkpointErr := owner.ManagedPostgresRollbackSwitchTakeoverDispatch(session.ctx, authorization, payload.BackingChangeManagedPostgresRollbackSwitchTakeoverRequest)
		reply.Payload, err = &agentpb.ControllerMessage_BackingChangeManagedPostgresRollbackSwitchTakeoverAck{
			BackingChangeManagedPostgresRollbackSwitchTakeoverAck: ack}, checkpointErr
	case *agentpb.AgentMessage_BackingChangeManagedPostgresRollbackStartedRecoveryReport:
		ack, checkpointErr := owner.ReportManagedPostgresRollbackStartedRecovery(session.ctx, authorization, payload.BackingChangeManagedPostgresRollbackStartedRecoveryReport)
		reply.Payload, err = &agentpb.ControllerMessage_BackingChangeManagedPostgresRollbackStartedRecoveryAck{
			BackingChangeManagedPostgresRollbackStartedRecoveryAck: ack}, checkpointErr
	case *agentpb.AgentMessage_BackingChangeManagedPostgresRollbackStartTakeoverRequest:
		ack, checkpointErr := owner.ManagedPostgresRollbackStartTakeoverDispatch(session.ctx, authorization, payload.BackingChangeManagedPostgresRollbackStartTakeoverRequest)
		reply.Payload, err = &agentpb.ControllerMessage_BackingChangeManagedPostgresRollbackStartTakeoverAck{
			BackingChangeManagedPostgresRollbackStartTakeoverAck: ack}, checkpointErr
	case *agentpb.AgentMessage_BackingChangeManagedPostgresRollbackOriginalRecoveryReport:
		ack, checkpointErr := owner.ReportManagedPostgresRollbackOriginalRecovery(session.ctx, authorization, payload.BackingChangeManagedPostgresRollbackOriginalRecoveryReport)
		reply.Payload, err = &agentpb.ControllerMessage_BackingChangeManagedPostgresRollbackOriginalRecoveryAck{
			BackingChangeManagedPostgresRollbackOriginalRecoveryAck: ack}, checkpointErr
	case *agentpb.AgentMessage_BackingChangeManagedPostgresRollbackFencedRecoveryReport:
		ack, checkpointErr := owner.ReportManagedPostgresRollbackFencedRecovery(session.ctx, authorization, payload.BackingChangeManagedPostgresRollbackFencedRecoveryReport)
		reply.Payload, err = &agentpb.ControllerMessage_BackingChangeManagedPostgresRollbackFencedRecoveryAck{
			BackingChangeManagedPostgresRollbackFencedRecoveryAck: ack}, checkpointErr
	case *agentpb.AgentMessage_BackingChangeManagedPostgresRollbackShutdownTakeoverRequest:
		ack, checkpointErr := owner.ManagedPostgresRollbackShutdownTakeoverDispatch(session.ctx, authorization, payload.BackingChangeManagedPostgresRollbackShutdownTakeoverRequest)
		reply.Payload, err = &agentpb.ControllerMessage_BackingChangeManagedPostgresRollbackShutdownTakeoverAck{
			BackingChangeManagedPostgresRollbackShutdownTakeoverAck: ack}, checkpointErr
	case *agentpb.AgentMessage_BackingChangePostgresRollbackFencePreflight:
		ack, checkpointErr := owner.PostgresRollbackFencePreflight(session.ctx, authorization, payload.BackingChangePostgresRollbackFencePreflight)
		reply.Payload, err = &agentpb.ControllerMessage_BackingChangePostgresRollbackFenceGrant{BackingChangePostgresRollbackFenceGrant: ack}, checkpointErr
	case *agentpb.AgentMessage_BackingChangePostgresRollbackFenceActionRequest:
		ack, checkpointErr := owner.PostgresRollbackFenceAction(session.ctx, authorization, payload.BackingChangePostgresRollbackFenceActionRequest)
		reply.Payload, err = &agentpb.ControllerMessage_BackingChangePostgresRollbackFenceActionAck{BackingChangePostgresRollbackFenceActionAck: ack}, checkpointErr
	case *agentpb.AgentMessage_BackingChangePostgresRollbackFenceReport:
		ack, checkpointErr := owner.PostgresRollbackFenceReport(session.ctx, authorization, payload.BackingChangePostgresRollbackFenceReport)
		reply.Payload, err = &agentpb.ControllerMessage_BackingChangePostgresRollbackFenceReceiptAck{BackingChangePostgresRollbackFenceReceiptAck: ack}, checkpointErr
	case *agentpb.AgentMessage_BackingChangePostgresRollbackOriginalReport:
		ack, checkpointErr := owner.PostgresRollbackOriginalReport(session.ctx, authorization, payload.BackingChangePostgresRollbackOriginalReport)
		reply.Payload, err = &agentpb.ControllerMessage_BackingChangePostgresRollbackOriginalAck{BackingChangePostgresRollbackOriginalAck: ack}, checkpointErr
	case *agentpb.AgentMessage_BackingChangePostgresRollbackInspectionRequest:
		delivery, inspectionErr := owner.PostgresRollbackInspection(session.ctx, authorization, payload.BackingChangePostgresRollbackInspectionRequest)
		reply.Payload, err = &agentpb.ControllerMessage_BackingChangePostgresRollbackInspectionDelivery{BackingChangePostgresRollbackInspectionDelivery: delivery}, inspectionErr
	case *agentpb.AgentMessage_BackingChangePostgresRollbackEnableRequest:
		grant, startErr := owner.PostgresRollbackEnable(session.ctx, authorization, payload.BackingChangePostgresRollbackEnableRequest)
		reply.Payload, err = &agentpb.ControllerMessage_BackingChangePostgresRollbackEnableGrant{BackingChangePostgresRollbackEnableGrant: grant}, startErr
	case *agentpb.AgentMessage_BackingChangePostgresRollbackStartedReport:
		ack, startErr := owner.PostgresRollbackStarted(session.ctx, authorization, payload.BackingChangePostgresRollbackStartedReport)
		reply.Payload, err = &agentpb.ControllerMessage_BackingChangePostgresRollbackStartedAck{BackingChangePostgresRollbackStartedAck: ack}, startErr
	case *agentpb.AgentMessage_BackingChangePostgresRollbackServingReport:
		ack, servingErr := owner.PostgresRollbackServing(session.ctx, authorization, payload.BackingChangePostgresRollbackServingReport)
		reply.Payload, err = &agentpb.ControllerMessage_BackingChangePostgresRollbackServingAck{BackingChangePostgresRollbackServingAck: ack}, servingErr
	case *agentpb.AgentMessage_BackingChangePostgresRollbackRestartRequest:
		grant, restartErr := owner.PostgresRollbackRestart(session.ctx, authorization, payload.BackingChangePostgresRollbackRestartRequest)
		reply.Payload, err = &agentpb.ControllerMessage_BackingChangePostgresRollbackRestartGrant{BackingChangePostgresRollbackRestartGrant: grant}, restartErr
	case *agentpb.AgentMessage_BackingChangePostgresRollbackRestartReport:
		ack, restartErr := owner.PostgresRollbackRestartReport(session.ctx, authorization, payload.BackingChangePostgresRollbackRestartReport)
		reply.Payload, err = &agentpb.ControllerMessage_BackingChangePostgresRollbackRestartAck{BackingChangePostgresRollbackRestartAck: ack}, restartErr
	}
	if err != nil {
		return true, nil, taskStoreStatus(err)
	}
	return true, reply, nil
}
