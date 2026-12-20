package executionplan

import (
	"encoding/json"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

type postgresOriginalRetiredResult struct {
	Grant       PostgresReplicationOriginalRetirementGrant `json:"grant"`
	Observation PostgresReplicationOriginalRetired         `json:"observation"`
}

func hasPostgresRetirementOrRestartWireAction(wire *agentpb.BackingChangePostgresReplicationCutoverRequest) bool {
	switch wire.GetAction().(type) {
	case *agentpb.BackingChangePostgresReplicationCutoverRequest_AdmitOriginalRetirement,
		*agentpb.BackingChangePostgresReplicationCutoverRequest_LookupOriginalRetirementGrant,
		*agentpb.BackingChangePostgresReplicationCutoverRequest_OriginalRetired,
		*agentpb.BackingChangePostgresReplicationCutoverRequest_LookupOriginalRetired,
		*agentpb.BackingChangePostgresReplicationCutoverRequest_AdmitReplacementRestart,
		*agentpb.BackingChangePostgresReplicationCutoverRequest_LookupReplacementRestartGrant,
		*agentpb.BackingChangePostgresReplicationCutoverRequest_ReplacementRestarted,
		*agentpb.BackingChangePostgresReplicationCutoverRequest_LookupReplacementRestarted:
		return true
	default:
		return false
	}
}

func validPostgresReplicatedCutoverRequestRevisions(request PostgresReplicationCutoverRequest, direct bool) bool {
	switch request.Action {
	case AdmitPostgresReplacementRestart,
		LookupPostgresReplacementRestartGrant,
		RecordPostgresReplacementRestarted,
		LookupPostgresReplacementRestarted:
		if request.FenceRevision != 0 || request.SwitchRevision != 0 || request.ServingRevision <= 0 ||
			request.RetirementRevision <= request.ServingRevision || request.OriginalRetiredRevision <= request.RetirementRevision {
			return false
		}
		if request.Action == RecordPostgresReplacementRestarted ||
			request.Action == LookupPostgresReplacementRestarted {
			return request.ReplacementRestartRevision > request.OriginalRetiredRevision
		}
		return request.ReplacementRestartRevision == 0
	}
	if request.OriginalRetiredRevision != 0 || request.ReplacementRestartRevision != 0 {
		return false
	}
	switch request.Action {
	case AdmitPostgresOriginalRetirement, LookupPostgresOriginalRetirementGrant:
		return request.FenceRevision == 0 && request.SwitchRevision == 0 && request.ServingRevision > 0 &&
			request.RetirementRevision == 0
	case RecordPostgresOriginalRetired, LookupPostgresOriginalRetired:
		return request.FenceRevision == 0 && request.SwitchRevision == 0 && request.ServingRevision > 0 &&
			request.RetirementRevision > request.ServingRevision
	default:
		return request.ServingRevision == 0 && request.RetirementRevision == 0 &&
			validPostgresReplicationCutoverRouteRevision(direct, request.FenceRevision, request.SwitchRevision)
	}
}

func validWirePostgresOriginalRetired(
	observed PostgresReplicationOriginalRetired,
	attempt workexecution.Attempt,
	grantRevision int64,
) bool {
	return observed.GrantRevision == grantRevision && backupCheckpointHexID(observed.ContainerID) &&
		observed.Storage.Valid() &&
		canonicalPostgresRetirementTime(observed.StartedAt) &&
		observed.FinishedAt.After(observed.StartedAt) &&
		validPostgresBridgeWireInstant(observed.FinishedAt, *attempt.StartedAt, attempt.Deadline) &&
		validPostgresBridgeWireInstant(observed.ObservedAt, observed.FinishedAt, attempt.Deadline) &&
		observed.ExitedCleanly &&
		observed.RestartPolicy == (backingchange.RestartPolicy{Name: "no"})
}

func encodePostgresOriginalRetirementResult(
	wire *agentpb.BackingChangePostgresReplicationCutoverReply,
	reply PostgresReplicationCutoverReply,
) error {
	selected := PostgresReplicationCutoverReply{Revision: reply.Revision, Evidence: reply.Evidence,
		OriginalRetirementAbsent: reply.OriginalRetirementAbsent,
		OriginalRetirementGrant:  reply.OriginalRetirementGrant, OriginalRetired: reply.OriginalRetired}
	if reply != selected {
		return invalidBackingChangeDelivery()
	}
	switch {
	case reply.OriginalRetirementAbsent && reply.OriginalRetirementGrant == nil && reply.OriginalRetired == nil:
		wire.Result = &agentpb.BackingChangePostgresReplicationCutoverReply_OriginalRetirementAbsent{
			OriginalRetirementAbsent: true,
		}
	case !reply.OriginalRetirementAbsent && reply.OriginalRetirementGrant != nil && reply.OriginalRetired == nil:
		raw, err := json.Marshal(reply.OriginalRetirementGrant)
		if err != nil {
			return err
		}
		wire.Result = &agentpb.BackingChangePostgresReplicationCutoverReply_OriginalRetirementGrant{
			OriginalRetirementGrant: raw,
		}
	case !reply.OriginalRetirementAbsent && reply.OriginalRetirementGrant != nil && reply.OriginalRetired != nil:
		raw, err := json.Marshal(
			postgresOriginalRetiredResult{Grant: *reply.OriginalRetirementGrant, Observation: *reply.OriginalRetired},
		)
		if err != nil {
			return err
		}
		wire.Result = &agentpb.BackingChangePostgresReplicationCutoverReply_OriginalRetiredReceipt{
			OriginalRetiredReceipt: raw,
		}
	default:
		return invalidBackingChangeDelivery()
	}
	return nil
}

func decodePostgresOriginalRetirementResult(
	wire *agentpb.BackingChangePostgresReplicationCutoverReply,
	attempt workexecution.Attempt,
	request PostgresReplicationCutoverRequest,
	reply *PostgresReplicationCutoverReply,
) error {
	switch request.Action {
	case AdmitPostgresOriginalRetirement, LookupPostgresOriginalRetirementGrant:
		if wire.GetEvidence() != nil {
			return invalidBackingChangeDelivery()
		}
		if wire.GetOriginalRetirementAbsent() {
			if request.Action != LookupPostgresOriginalRetirementGrant || reply.Revision != 0 {
				return invalidBackingChangeDelivery()
			}
			reply.OriginalRetirementAbsent = true
			return nil
		}
		grant := new(PostgresReplicationOriginalRetirementGrant)
		if decodePostgresBridgeCanonical(wire.GetOriginalRetirementGrant(), grant) != nil ||
			!validWirePostgresOriginalRetirementGrant(*grant, attempt, request.ServingRevision) ||
			reply.Revision != grant.Revision || request.Action == LookupPostgresOriginalRetirementGrant && !grant.Replay {
			return invalidBackingChangeDelivery()
		}
		reply.OriginalRetirementGrant = grant
	case RecordPostgresOriginalRetired, LookupPostgresOriginalRetired:
		var result postgresOriginalRetiredResult
		if decodePostgresBridgeCanonical(wire.GetOriginalRetiredReceipt(), &result) != nil ||
			!validWirePostgresOriginalRetirementGrant(result.Grant, attempt, request.ServingRevision) ||
			!result.Grant.Replay || result.Grant.Revision != request.RetirementRevision || reply.Revision <= request.RetirementRevision ||
			!validWirePostgresOriginalRetired(result.Observation, attempt, request.RetirementRevision) ||
			request.OriginalRetired != nil && *request.OriginalRetired != result.Observation {
			return invalidBackingChangeDelivery()
		}
		proof, err := result.Observation.Reference(result.Grant)
		if err != nil || proof != reply.Evidence {
			return invalidBackingChangeDelivery()
		}
		reply.OriginalRetirementGrant, reply.OriginalRetired = &result.Grant, &result.Observation
	default:
		return invalidBackingChangeDelivery()
	}
	return nil
}

func validWirePostgresOriginalRetirementGrant(
	grant PostgresReplicationOriginalRetirementGrant,
	attempt workexecution.Attempt,
	servingRevision int64,
) bool {
	basis := grant.Basis
	return grant.Validate() == nil && basis.ServingRevision == servingRevision &&
		basis.Fence.Intent.Effect.Plan == attempt.Input &&
		validPostgresBridgeWireInstant(basis.Fence.ObservedAt, *attempt.StartedAt, attempt.Deadline) &&
		validPostgresBridgeWireInstant(basis.Serving.ObservedAt, basis.Fence.ObservedAt, attempt.Deadline) &&
		!grant.ExpiresAt.After(attempt.Deadline)
}
