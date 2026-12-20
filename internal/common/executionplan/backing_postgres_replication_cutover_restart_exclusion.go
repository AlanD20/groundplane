package executionplan

import (
	"encoding/json"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

type postgresRestartExclusionRequest struct {
	Action      PostgresReplicationCutoverAction                         `json:"restart_exclusion_action"`
	Observation *backingchange.PostgresReplicationWriterRestartExclusion `json:"observation,omitempty"`
}

type postgresRestartExclusionResult struct {
	Grant       backingchange.PostgresReplicationWriterFenceGrant       `json:"restart_exclusion_grant"`
	Observation backingchange.PostgresReplicationWriterRestartExclusion `json:"observation"`
}

func decodePostgresCutoverDisconnectObservation(raw []byte, request *PostgresReplicationCutoverRequest) error {
	var restart postgresRestartExclusionRequest
	if decodePostgresBridgeCanonical(raw, &restart) == nil {
		switch restart.Action {
		case RecordPostgresRestartExclusion, LookupPostgresRestartExclusion:
			request.Action, request.RestartExclusion = restart.Action, restart.Observation
			return nil
		default:
			return invalidBackingChangeDelivery()
		}
	}
	request.Action, request.Observation = RecordPostgresIsolation, new(
		backingchange.PostgresReplicationWriterFenceObservation,
	)
	return decodePostgresBridgeCanonical(raw, request.Observation)
}

func validWirePostgresRestartExclusion(observation backingchange.PostgresReplicationWriterRestartExclusion,
	attempt workexecution.Attempt, parentRevision int64,
) bool {
	return validPostgresCutoverIntent(observation.Intent, attempt, parentRevision) &&
		observation.GrantRevision > parentRevision &&
		observation.UpdateCompleted == (observation.Intent.Original.Target.RestartPolicy != (backingchange.RestartPolicy{Name: "no"})) &&
		validPostgresBridgeWireInstant(observation.ObservedAt, *attempt.StartedAt, attempt.Deadline)
}

func encodePostgresRestartExclusionResult(wire *agentpb.BackingChangePostgresReplicationCutoverReply,
	reply PostgresReplicationCutoverReply,
) error {
	selected := PostgresReplicationCutoverReply{Revision: reply.Revision, Evidence: reply.Evidence,
		Grant: reply.Grant, RestartExclusion: reply.RestartExclusion}
	if reply != selected || reply.Grant == nil {
		return invalidBackingChangeDelivery()
	}
	raw, err := json.Marshal(postgresRestartExclusionResult{Grant: *reply.Grant, Observation: *reply.RestartExclusion})
	if err != nil {
		return err
	}
	wire.Result = &agentpb.BackingChangePostgresReplicationCutoverReply_DisconnectObservation{
		DisconnectObservation: raw,
	}
	return nil
}

func decodePostgresRestartExclusionResult(wire *agentpb.BackingChangePostgresReplicationCutoverReply,
	attempt workexecution.Attempt, request PostgresReplicationCutoverRequest, reply *PostgresReplicationCutoverReply,
) error {
	var result postgresRestartExclusionResult
	if decodePostgresBridgeCanonical(wire.GetDisconnectObservation(), &result) != nil ||
		result.Grant.Recovery != (backingchange.PostgresReplicationWriterFenceGrantRecovery{}) ||
		!validPostgresCutoverGrant(result.Grant, attempt, request) ||
		!validWirePostgresRestartExclusion(result.Observation, attempt, request.FenceRevision) ||
		reply.Revision <= result.Grant.Revision ||
		request.RestartExclusion != nil && *request.RestartExclusion != result.Observation {
		return invalidBackingChangeDelivery()
	}
	proof, err := result.Observation.Reference(result.Grant)
	if err != nil || proof != reply.Evidence {
		return invalidBackingChangeDelivery()
	}
	reply.Grant, reply.RestartExclusion = &result.Grant, &result.Observation
	return nil
}
