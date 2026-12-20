package executionplan

import (
	"encoding/json"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type PostgresReplicationStandbyStop struct {
	Retry       *PostgresReplicationStandbyStopRetry                        `json:"retry,omitempty"`
	Observation backingchange.PostgresReplicationStandbyRecoveryObservation `json:"observation"`
	Revision    int64                                                       `json:"revision"`
	Evidence    workexecution.Input                                         `json:"evidence"`
}

func IsPostgresReplicationStandbyStopRequest(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
) bool {
	switch wire.GetAction().(type) {
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_StandbyStop,
		*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_StandbyStopped:
		return true
	}
	return false
}

func EncodePostgresReplicationStandbyStopRequest(scope *agentpb.BackingChangePostgresReplicationBridgeRetirementScope,
	stopped *backingchange.PostgresReplicationStandbyStopped,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest, error) {
	wire := &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest{Scope: proto.CloneOf(scope)}
	if stopped == nil {
		wire.Action = &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_StandbyStop{StandbyStop: true}
	} else {
		raw, err := json.Marshal(stopped)
		if err != nil {
			return nil, err
		}
		wire.Action = &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_StandbyStopped{StandbyStopped: raw}
	}
	if _, _, err := DecodePostgresReplicationStandbyStopRequest(wire, postgresReplicationBridgeRetirementActor(scope)); err != nil {
		return nil, err
	}
	return wire, nil
}

func DecodePostgresReplicationStandbyStopRequest(wire *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	actor workexecution.Identity,
) (PostgresReplicationBridgeRetirementScope, *backingchange.PostgresReplicationStandbyStopped, error) {
	var zero PostgresReplicationBridgeRetirementScope
	if RejectUnknown(wire) != nil {
		return zero, nil, invalidBackingChangeDelivery()
	}
	scope, err := openPostgresReplicationBridgeRetirementScope(wire.GetScope(), actor)
	protected := scope.ProtectedSourceRecovery
	if err != nil || protected == nil || protected.Standby == nil || protected.Standby.Stop == nil ||
		protected.Standby.Removal != nil {
		return zero, nil, invalidBackingChangeDelivery()
	}
	standby := protected.Standby
	switch action := wire.GetAction().(type) {
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_StandbyStop:
		if action != nil && action.StandbyStop && standby.Stop.Retry == nil {
			return scope, nil, nil
		}
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_StandbyStopped:
		var stopped backingchange.PostgresReplicationStandbyStopped
		before := standby.Stop.Observation
		if action != nil && decodePostgresBridgeCanonical(action.StandbyStopped, &stopped) == nil &&
			stopped.Actor == actor && stopped.GrantRevision > standby.Stop.Revision &&
			(standby.Stop.Retry == nil || stopped.GrantRevision >= standby.Stop.Retry.PriorGrant.Revision) &&
			stopped.Observation.State == backingchange.PostgresReplicationStandbyExited &&
			stopped.Observation.ContainerID == before.ContainerID &&
			stopped.Observation.CreatedAt.Equal(before.CreatedAt) && stopped.Observation.StartedAt.Equal(before.StartedAt) &&
			!stopped.Observation.ObservedAt.Before(before.ObservedAt) && validPostgresReplicationStandbyRecoveryReport(scope, stopped.Observation) {
			return scope, &stopped, nil
		}
	}
	return zero, nil, invalidBackingChangeDelivery()
}

func encodePostgresReplicationStandbyStopReply(request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	result PostgresReplicationBridgeRetirementResult,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementReply, error) {
	wire := &agentpb.BackingChangePostgresReplicationBridgeRetirementReply{Accepted: proto.CloneOf(request),
		Revision: result.Revision, Evidence: managedEndpointWireReference(result.Evidence)}
	if result.StandbyStopGrant != nil {
		raw, err := json.Marshal(result.StandbyStopGrant)
		if err != nil {
			return nil, err
		}
		wire.StandbyStopGrant = raw
	}
	opened, err := openPostgresReplicationStandbyStopReply(
		wire,
		postgresReplicationBridgeRetirementActor(request.GetScope()),
	)
	if err != nil {
		return nil, err
	}
	if result.StandbyStopped != nil &&
		(opened.StandbyStopped == nil || result.StandbyStopped.Actor != opened.StandbyStopped.Actor ||
			result.StandbyStopped.GrantRevision != opened.StandbyStopped.GrantRevision ||
			!result.StandbyStopped.Observation.Equal(opened.StandbyStopped.Observation)) {
		return nil, invalidBackingChangeDelivery()
	}
	if opened.StandbyStopped != nil {
		if result.StandbyStopped == nil {
			return nil, invalidBackingChangeDelivery()
		}
		opened.StandbyStopped = result.StandbyStopped
	}
	if opened.StandbyStopGrant != nil {
		opened.StandbyStopGrant = result.StandbyStopGrant
	}
	if opened != result {
		return nil, invalidBackingChangeDelivery()
	}
	return wire, nil
}

func openPostgresReplicationStandbyStopReply(wire *agentpb.BackingChangePostgresReplicationBridgeRetirementReply,
	actor workexecution.Identity,
) (PostgresReplicationBridgeRetirementResult, error) {
	var zero PostgresReplicationBridgeRetirementResult
	scope, stopped, err := DecodePostgresReplicationStandbyStopRequest(wire.GetAccepted(), actor)
	if err != nil {
		return zero, err
	}
	protected, evidence := scope.ProtectedSourceRecovery, managedEndpointInput(wire.GetEvidence())
	standby, raw := protected.Standby, wire.GetStandbyStopGrant()
	if !validSeedRecoveryEvidence(evidence, scope.Forward.Input) || evidence == standby.Stop.Evidence ||
		evidence == standby.CreateEvidence || evidence == standby.CreatedEvidence || evidence == standby.LaunchEvidence ||
		evidence == standby.StartupEvidence || evidence == protected.SourceReceiptEvidence ||
		!proto.Equal(wire, &agentpb.BackingChangePostgresReplicationBridgeRetirementReply{
			Accepted: wire.GetAccepted(), Revision: wire.GetRevision(), Evidence: managedEndpointWireReference(evidence),
			StandbyStopGrant: raw,
		}) {
		return zero, invalidBackingChangeDelivery()
	}
	result := PostgresReplicationBridgeRetirementResult{Revision: wire.GetRevision(), Evidence: evidence}
	if stopped != nil {
		if len(raw) != 0 || result.Revision <= stopped.GrantRevision {
			return zero, invalidBackingChangeDelivery()
		}
		result.StandbyStopped = stopped
		return result, nil
	}
	var grant backingchange.PostgresReplicationStandbyStopGrant
	if decodePostgresBridgeCanonical(raw, &grant) != nil || grant.Revision != result.Revision ||
		grant.ObservationRevision != standby.Stop.Revision || !grant.Observation.Equal(standby.Stop.Observation) ||
		grant.Validate(
			scope.Forward,
			standby.Create,
			standby.Created,
			standby.CreatedRevision,
			standby.Launch,
			standby.LaunchRevision,
			actor,
		) != nil {
		return zero, invalidBackingChangeDelivery()
	}
	result.StandbyStopGrant = &grant
	return result, nil
}
