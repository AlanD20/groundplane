package agent

import (
	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func postgresRollbackAckRoute(
	message *agentpb.ControllerMessage,
) (*agentpb.WorkAttemptIdentity, string, string, bool, error) {
	var request proto.Message
	var identity *agentpb.WorkAttemptIdentity
	var kind string
	var revision int64
	var err error
	switch envelope := message.GetPayload().(type) {
	case *agentpb.ControllerMessage_BackingChangeManagedPostgresRollbackShutdownTakeoverAck:
		ack := envelope.BackingChangeManagedPostgresRollbackShutdownTakeoverAck
		accepted := ack.GetAccepted()
		if _, _, err := executionplan.OpenManagedPostgresRollbackShutdownTakeoverAck(ack, accepted); err != nil {
			executionplan.ClearManagedPostgresRollbackShutdownTakeoverAck(ack)
			return nil, "", "", true, err
		}
		return accepted.GetScope().GetOriginal().GetAttempt(), executionplan.ManagedPostgresRollbackShutdownTakeoverExchangeKind, "", true, nil
	case *agentpb.ControllerMessage_BackingChangeManagedPostgresRollbackFencedRecoveryAck:
		ack := envelope.BackingChangeManagedPostgresRollbackFencedRecoveryAck
		accepted := ack.GetAccepted()
		if _, err := executionplan.OpenManagedPostgresRollbackFencedRecoveryAck(ack, accepted); err != nil {
			executionplan.ClearManagedPostgresRollbackFencedRecoveryAck(ack)
			return nil, "", "", true, err
		}
		return accepted.GetScope().GetOriginal().GetAttempt(), executionplan.ManagedPostgresRollbackFencedRecoveryExchangeKind, "", true, nil
	case *agentpb.ControllerMessage_BackingChangeManagedPostgresRollbackOriginalRecoveryAck:
		ack := envelope.BackingChangeManagedPostgresRollbackOriginalRecoveryAck
		accepted := ack.GetAccepted()
		if _, err := executionplan.OpenManagedPostgresRollbackOriginalRecoveryAck(ack, accepted); err != nil {
			executionplan.ClearManagedPostgresRollbackOriginalRecoveryAck(ack)
			return nil, "", "", true, err
		}
		return accepted.GetScope().GetOriginal().GetAttempt(), executionplan.ManagedPostgresRollbackOriginalRecoveryExchangeKind, "", true, nil
	case *agentpb.ControllerMessage_BackingChangeManagedPostgresRollbackStartTakeoverAck:
		ack := envelope.BackingChangeManagedPostgresRollbackStartTakeoverAck
		accepted := ack.GetAccepted()
		if _, _, err := executionplan.OpenManagedPostgresRollbackStartTakeoverAck(ack, accepted); err != nil {
			executionplan.ClearManagedPostgresRollbackStartTakeoverAck(ack)
			return nil, "", "", true, err
		}
		return accepted.GetScope().GetOriginal().GetAttempt(), executionplan.ManagedPostgresRollbackStartTakeoverExchangeKind, "", true, nil
	case *agentpb.ControllerMessage_BackingChangeManagedPostgresRollbackStartedRecoveryAck:
		ack := envelope.BackingChangeManagedPostgresRollbackStartedRecoveryAck
		accepted := ack.GetAccepted()
		if _, err := executionplan.OpenManagedPostgresRollbackStartedRecoveryAck(ack, accepted); err != nil {
			executionplan.ClearManagedPostgresRollbackStartedRecoveryAck(ack)
			return nil, "", "", true, err
		}
		return accepted.GetScope().GetOriginal().GetAttempt(), executionplan.ManagedPostgresRollbackStartedRecoveryExchangeKind, "", true, nil
	case *agentpb.ControllerMessage_BackingChangeManagedPostgresRollbackSwitchTakeoverAck:
		ack := envelope.BackingChangeManagedPostgresRollbackSwitchTakeoverAck
		accepted := ack.GetAccepted()
		if _, _, err := executionplan.OpenManagedPostgresRollbackSwitchTakeoverAck(ack, accepted); err != nil {
			executionplan.ClearManagedPostgresRollbackSwitchTakeoverAck(ack)
			return nil, "", "", true, err
		}
		return accepted.GetScope().GetOriginal().GetAttempt(), executionplan.ManagedPostgresRollbackSwitchTakeoverExchangeKind, "", true, nil
	case *agentpb.ControllerMessage_BackingChangeManagedPostgresRollbackSwitchRecoveryAck:
		ack := envelope.BackingChangeManagedPostgresRollbackSwitchRecoveryAck
		accepted := ack.GetAccepted()
		if _, err := executionplan.OpenManagedPostgresRollbackSwitchRecoveryAck(ack, accepted); err != nil {
			executionplan.ClearManagedPostgresRollbackSwitchRecoveryAck(ack)
			return nil, "", "", true, err
		}
		return accepted.GetScope().GetOriginal().GetAttempt(), executionplan.ManagedPostgresRollbackSwitchRecoveryExchangeKind, "", true, nil
	case *agentpb.ControllerMessage_BackingChangeManagedPostgresRollbackPolicyTakeoverAck:
		ack := envelope.BackingChangeManagedPostgresRollbackPolicyTakeoverAck
		accepted := ack.GetAccepted()
		if _, _, err := executionplan.OpenManagedPostgresRollbackPolicyTakeoverAck(ack, accepted); err != nil {
			executionplan.ClearManagedPostgresRollbackPolicyTakeoverAck(ack)
			return nil, "", "", true, err
		}
		return accepted.GetScope().GetOriginal().GetAttempt(), executionplan.ManagedPostgresRollbackPolicyTakeoverExchangeKind, "", true, nil
	case *agentpb.ControllerMessage_BackingChangeManagedPostgresRollbackPreflightAck:
		ack := envelope.BackingChangeManagedPostgresRollbackPreflightAck
		accepted := ack.GetAccepted()
		if _, err := executionplan.OpenManagedPostgresRollbackPreflightAck(ack, accepted); err != nil {
			return nil, "", "", true, invalidNativeManagedPostgresRollback()
		}
		request, identity, kind = accepted, accepted.GetAttempt(), managedPostgresRollbackPreflightKind
	case *agentpb.ControllerMessage_BackingChangeManagedPostgresRollbackFenceGrant:
		grant := envelope.BackingChangeManagedPostgresRollbackFenceGrant
		accepted := grant.GetAccepted()
		request, identity, kind, revision = accepted, accepted.GetAttempt(), managedPostgresRollbackFenceGrantKind, accepted.GetPreflightRevision()
		_, _, err = executionplan.OpenManagedPostgresRollbackFenceGrantRequest(accepted, nativePostgresRollbackEchoIdentity(identity))
		if executionplan.RejectUnknown(grant) != nil || grant.GetGrantRevision() <= revision {
			return nil, "", "", true, invalidNativeManagedPostgresRollback()
		}
	case *agentpb.ControllerMessage_BackingChangeManagedPostgresRollbackFenceActionAck:
		ack := envelope.BackingChangeManagedPostgresRollbackFenceActionAck
		accepted := ack.GetAdmitted()
		_, _, err = executionplan.OpenManagedPostgresRollbackFenceActionAck(ack, accepted)
		request, identity, kind, revision = accepted, accepted.GetAttempt(), managedPostgresRollbackFenceActionKind, accepted.GetGrantRevision()
	case *agentpb.ControllerMessage_BackingChangeManagedPostgresRollbackFencedAck:
		ack := envelope.BackingChangeManagedPostgresRollbackFencedAck
		accepted := ack.GetAccepted()
		_, err = executionplan.OpenManagedPostgresRollbackFencedAck(ack, accepted)
		request, identity, kind, revision = accepted, accepted.GetAttempt(), managedPostgresRollbackFencedKind, accepted.GetGrantRevision()
	case *agentpb.ControllerMessage_BackingChangeManagedPostgresRollbackOriginalArtifactDelivery:
		delivery := envelope.BackingChangeManagedPostgresRollbackOriginalArtifactDelivery
		accepted := delivery.GetAccepted()
		request, identity, kind, revision = accepted, accepted.GetAttempt(), managedPostgresRollbackOriginalArtifactKind, accepted.GetFenceRevision()
		if executionplan.RejectUnknown(delivery) != nil || len(delivery.GetArtifact()) == 0 || len(delivery.GetArtifact()) > executionplan.MaximumPlanBytes {
			executionplan.ClearManagedPostgresRollbackOriginalArtifactDelivery(delivery)
			return nil, "", "", true, invalidNativeManagedPostgresRollback()
		}
		if _, _, _, err := executionplan.OpenManagedPostgresRollbackOriginalArtifactRequest(accepted, nativePostgresRollbackEchoIdentity(identity)); err != nil {
			executionplan.ClearManagedPostgresRollbackOriginalArtifactDelivery(delivery)
			return nil, "", "", true, err
		}
	case *agentpb.ControllerMessage_BackingChangeManagedPostgresRollbackOriginalAck:
		ack := envelope.BackingChangeManagedPostgresRollbackOriginalAck
		accepted := ack.GetAccepted()
		_, err = executionplan.OpenManagedPostgresRollbackOriginalAck(ack, accepted)
		request, identity, kind, revision = accepted, accepted.GetAttempt(), managedPostgresRollbackOriginalKind, accepted.GetFenceRevision()
	case *agentpb.ControllerMessage_BackingChangeManagedPostgresRollbackEnableGrant:
		grant := envelope.BackingChangeManagedPostgresRollbackEnableGrant
		accepted := grant.GetAccepted()
		request, identity, kind, revision = accepted, accepted.GetAttempt(), managedPostgresRollbackEnableKind, accepted.GetVerificationRevision()
		if executionplan.RejectUnknown(grant) != nil || len(grant.GetOriginalArtifact()) == 0 ||
			len(grant.GetOriginalArtifact()) > executionplan.MaximumPlanBytes || grant.GetGrantRevision() <= revision {
			executionplan.ClearManagedPostgresRollbackEnableGrant(grant)
			return nil, "", "", true, invalidNativeManagedPostgresRollback()
		}
		if _, _, _, err := executionplan.OpenManagedPostgresRollbackEnableRequest(accepted, nativePostgresRollbackEchoIdentity(identity)); err != nil {
			executionplan.ClearManagedPostgresRollbackEnableGrant(grant)
			return nil, "", "", true, err
		}
	case *agentpb.ControllerMessage_BackingChangeManagedPostgresRollbackStartedAck:
		ack := envelope.BackingChangeManagedPostgresRollbackStartedAck
		accepted := ack.GetAccepted()
		_, err = executionplan.OpenManagedPostgresRollbackStartedAck(ack, accepted)
		request, identity, kind, revision = accepted, accepted.GetAttempt(), managedPostgresRollbackStartedKind, accepted.GetGrantRevision()
	case *agentpb.ControllerMessage_BackingChangeManagedPostgresRollbackSwitchGrant:
		grant := envelope.BackingChangeManagedPostgresRollbackSwitchGrant
		accepted := grant.GetAccepted()
		request, identity, kind, revision = accepted, accepted.GetAttempt(), managedPostgresRollbackSwitchKind, accepted.GetStartedRevision()
		if executionplan.RejectUnknown(grant) != nil || len(grant.GetOriginalArtifact()) == 0 ||
			len(grant.GetOriginalArtifact()) > executionplan.MaximumPlanBytes || grant.GetGrantRevision() <= revision ||
			grant.GetDispatchRevision() != 0 && (!grant.GetReplay() || grant.GetDispatchRevision() <= grant.GetGrantRevision()) {
			executionplan.ClearManagedPostgresRollbackSwitchGrant(grant)
			return nil, "", "", true, invalidNativeManagedPostgresRollback()
		}
		if _, _, _, err := executionplan.OpenManagedPostgresRollbackSwitchRequest(accepted, nativePostgresRollbackEchoIdentity(identity)); err != nil {
			executionplan.ClearManagedPostgresRollbackSwitchGrant(grant)
			return nil, "", "", true, err
		}
	case *agentpb.ControllerMessage_BackingChangeManagedPostgresRollbackSwitchDispatchAck:
		ack := envelope.BackingChangeManagedPostgresRollbackSwitchDispatchAck
		accepted := ack.GetAccepted()
		_, _, err = executionplan.OpenManagedPostgresRollbackSwitchDispatchAck(ack, accepted)
		request, identity, kind, revision = accepted, accepted.GetSwitchRequest().GetAttempt(), managedPostgresRollbackSwitchDispatchKind, accepted.GetGrantRevision()
	case *agentpb.ControllerMessage_BackingChangeManagedPostgresRollbackSwitchAck:
		ack := envelope.BackingChangeManagedPostgresRollbackSwitchAck
		accepted := ack.GetAccepted()
		_, err = executionplan.OpenManagedPostgresRollbackSwitchAck(ack, accepted)
		request, identity, kind, revision = accepted, accepted.GetAttempt(), managedPostgresRollbackSwitchedKind, accepted.GetDispatchRevision()
	case *agentpb.ControllerMessage_BackingChangeManagedPostgresRollbackServingGrant:
		grant := envelope.BackingChangeManagedPostgresRollbackServingGrant
		accepted := grant.GetAccepted()
		request, identity, kind, revision = accepted, accepted.GetAttempt(), managedPostgresRollbackServingKind, accepted.GetSwitchRevision()
		if executionplan.RejectUnknown(grant) != nil || len(grant.GetOriginalArtifact()) == 0 ||
			len(grant.GetOriginalArtifact()) > executionplan.MaximumPlanBytes || grant.GetGrantRevision() <= revision ||
			(grant.GetBefore() == nil) != (grant.GetDispatchRevision() == 0) ||
			grant.GetDispatchRevision() != 0 && (!grant.GetReplay() || grant.GetDispatchRevision() <= grant.GetGrantRevision()) {
			executionplan.ClearManagedPostgresRollbackServingGrant(grant)
			return nil, "", "", true, invalidNativeManagedPostgresRollback()
		}
		if _, _, _, err := executionplan.OpenManagedPostgresRollbackServingRequest(accepted, nativePostgresRollbackEchoIdentity(identity)); err != nil {
			executionplan.ClearManagedPostgresRollbackServingGrant(grant)
			return nil, "", "", true, err
		}
	case *agentpb.ControllerMessage_BackingChangeManagedPostgresRollbackServingDispatchAck:
		ack := envelope.BackingChangeManagedPostgresRollbackServingDispatchAck
		accepted := ack.GetAccepted()
		_, _, err = executionplan.OpenManagedPostgresRollbackServingDispatchAck(ack, accepted)
		request, identity, kind, revision = accepted, accepted.GetServingRequest().GetAttempt(), managedPostgresRollbackServingDispatchKind, accepted.GetGrantRevision()
	case *agentpb.ControllerMessage_BackingChangeManagedPostgresRollbackServingAck:
		ack := envelope.BackingChangeManagedPostgresRollbackServingAck
		accepted := ack.GetAccepted()
		_, err = executionplan.OpenManagedPostgresRollbackServingAck(ack, accepted)
		request, identity, kind, revision = accepted, accepted.GetServingRequest().GetAttempt(), managedPostgresRollbackServedKind, accepted.GetDispatchRevision()
	case *agentpb.ControllerMessage_BackingChangePostgresRollbackFenceGrant:
		grant := envelope.BackingChangePostgresRollbackFenceGrant
		accepted := grant.GetAccepted()
		if err = validateNativePostgresRollbackFenceGrant(grant, accepted); err != nil {
			return nil, "", "", true, err
		}
		request, identity, kind = accepted, accepted.GetAttempt(), postgresRollbackPreflightKind
	case *agentpb.ControllerMessage_BackingChangePostgresRollbackFenceActionAck:
		ack := envelope.BackingChangePostgresRollbackFenceActionAck
		admitted := ack.GetAdmitted()
		_, _, err = executionplan.OpenPostgresRollbackFenceActionAck(ack, admitted)
		request, identity, kind, revision = admitted, admitted.GetAttempt(), postgresRollbackActionKind, admitted.GetGrantRevision()
	case *agentpb.ControllerMessage_BackingChangePostgresRollbackFenceReceiptAck:
		ack := envelope.BackingChangePostgresRollbackFenceReceiptAck
		accepted := ack.GetAccepted()
		_, _, _, err = executionplan.OpenPostgresRollbackFenceReceiptAck(ack, accepted)
		request, identity, kind, revision = accepted, accepted.GetAttempt(), postgresRollbackFenceKind, accepted.GetGrantRevision()
	case *agentpb.ControllerMessage_BackingChangePostgresRollbackOriginalAck:
		ack := envelope.BackingChangePostgresRollbackOriginalAck
		accepted := ack.GetAccepted()
		_, _, err = executionplan.OpenPostgresRollbackOriginalAck(ack, accepted)
		request, identity, kind, revision = accepted, accepted.GetAttempt(), postgresRollbackOriginalKind, accepted.GetFenceRevision()
	case *agentpb.ControllerMessage_BackingChangePostgresRollbackInspectionDelivery:
		delivery := envelope.BackingChangePostgresRollbackInspectionDelivery
		accepted := delivery.GetAccepted()
		if accepted.GetAttempt() == nil || executionplan.ValidatePostgresRollbackInspectionDelivery(delivery, accepted) != nil {
			executionplan.ClearPostgresRollbackInspectionDelivery(delivery)
			return nil, "", "", true, invalidNativePostgresRollback()
		}
		request, identity, kind, revision = accepted, accepted.GetAttempt(), postgresRollbackInspectionKind, accepted.GetFenceRevision()
	case *agentpb.ControllerMessage_BackingChangePostgresRollbackEnableGrant:
		grant := envelope.BackingChangePostgresRollbackEnableGrant
		accepted := grant.GetAccepted()
		err = executionplan.ValidatePostgresRollbackEnableGrantEcho(grant)
		request, identity, kind, revision = accepted, accepted.GetObserved().GetAttempt(), postgresRollbackEnableKind, accepted.GetVerifyRevision()
	case *agentpb.ControllerMessage_BackingChangePostgresRollbackStartedAck:
		ack := envelope.BackingChangePostgresRollbackStartedAck
		accepted := ack.GetAccepted()
		_, _, err = executionplan.OpenPostgresRollbackStartedAck(ack, accepted)
		request, identity, kind, revision = accepted, accepted.GetAttempt(), postgresRollbackStartedKind, accepted.GetGrantRevision()
	case *agentpb.ControllerMessage_BackingChangePostgresRollbackServingAck:
		ack := envelope.BackingChangePostgresRollbackServingAck
		accepted := ack.GetAccepted()
		_, err = executionplan.OpenPostgresRollbackServingAck(ack, accepted)
		request, identity, kind, revision = accepted, accepted.GetAttempt(), postgresRollbackServingKind, accepted.GetStartedRevision()
	case *agentpb.ControllerMessage_BackingChangePostgresRollbackRestartGrant:
		grant := envelope.BackingChangePostgresRollbackRestartGrant
		admitted := grant.GetAdmitted()
		_, err = executionplan.OpenPostgresRollbackRestartGrant(grant, admitted)
		request, identity, kind, revision = admitted, admitted.GetAttempt(), postgresRollbackRestartKind, admitted.GetServingRevision()
	case *agentpb.ControllerMessage_BackingChangePostgresRollbackRestartAck:
		ack := envelope.BackingChangePostgresRollbackRestartAck
		accepted := ack.GetAccepted()
		_, err = executionplan.OpenPostgresRollbackRestartAck(ack, accepted)
		request, identity, kind, revision = accepted, accepted.GetObserved().GetAttempt(), postgresRollbackRestartReportKind, accepted.GetActionRevision()
	default:
		return nil, "", "", false, nil
	}
	if err != nil || identity == nil {
		return nil, "", "", true, invalidNativePostgresRollback()
	}
	_, key, err := backingChangeProofResponseKey(false, revision, request, "", kind)
	return identity, kind, key, true, err
}

func nativePostgresRollbackEchoIdentity(wire *agentpb.WorkAttemptIdentity) workexecution.Identity {
	return workexecution.Identity{
		Executor:   workexecution.Agent,
		HostID:     wire.GetHostId(),
		AgentID:    wire.GetAgentId(),
		Generation: wire.GetExecutorGeneration(),
	}
}

func validateNativePostgresRollbackFenceGrant(grant *agentpb.BackingChangePostgresRollbackFenceGrant,
	request *agentpb.BackingChangePostgresRollbackFencePreflight,
) error {
	wire := request.GetAttempt()
	identity := workexecution.Identity{
		Executor:   workexecution.Agent,
		HostID:     wire.GetHostId(),
		AgentID:    wire.GetAgentId(),
		Generation: wire.GetExecutorGeneration(),
	}
	attempt, preflight, err := executionplan.DecodePostgresRollbackPreflight(request, identity)
	if err != nil {
		return err
	}
	generation, err := preflight.Serving.Prepared.Generation()
	if err != nil {
		return err
	}
	effect := backingchange.RollbackEffect{
		Step:     backingchange.FenceCurrent,
		Sequence: 1,
		Plan:     attempt.Input,
		Target:   generation,
	}
	_, _, err = executionplan.OpenPostgresRollbackFenceGrant(grant, request, effect)
	return err
}
