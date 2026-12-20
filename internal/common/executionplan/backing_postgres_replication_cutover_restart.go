package executionplan

import (
	"encoding/json"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

type postgresReplacementRestartedResult struct {
	Grant       PostgresReplicationReplacementRestartGrant `json:"grant"`
	Observation PostgresReplicationReplacementRestarted    `json:"observation"`
}

func validWirePostgresReplacementRestarted(
	observed PostgresReplicationReplacementRestarted,
	attempt workexecution.Attempt,
	grantRevision int64,
) bool {
	return observed.GrantRevision == grantRevision &&
		observed.Policy == (backingchange.RestartPolicy{Name: "unless-stopped"}) &&
		observed.Serving.Validate() == nil &&
		validPostgresBridgeWireInstant(observed.Serving.Candidate.StartedAt, *attempt.StartedAt, attempt.Deadline) &&
		validPostgresBridgeWireInstant(
			observed.Serving.ObservedAt,
			observed.Serving.Candidate.StartedAt,
			attempt.Deadline,
		)
}

func validWirePostgresReplacementRestartGrant(
	grant PostgresReplicationReplacementRestartGrant,
	attempt workexecution.Attempt,
	request PostgresReplicationCutoverRequest,
) bool {
	return grant.Validate() == nil && grant.OriginalGrant.Replay &&
		grant.OriginalGrant.Revision == request.RetirementRevision &&
		grant.OriginalRetiredRevision == request.OriginalRetiredRevision &&
		validWirePostgresOriginalRetirementGrant(grant.OriginalGrant, attempt, request.ServingRevision) &&
		validWirePostgresOriginalRetired(grant.OriginalRetired, attempt, request.RetirementRevision) &&
		!grant.ExpiresAt.After(attempt.Deadline)
}

func encodePostgresReplacementRestartResult(
	wire *agentpb.BackingChangePostgresReplicationCutoverReply,
	reply PostgresReplicationCutoverReply,
) error {
	selected := PostgresReplicationCutoverReply{Revision: reply.Revision, Evidence: reply.Evidence,
		ReplacementRestartAbsent: reply.ReplacementRestartAbsent,
		ReplacementRestartGrant:  reply.ReplacementRestartGrant, ReplacementRestarted: reply.ReplacementRestarted}
	if reply != selected {
		return invalidBackingChangeDelivery()
	}
	switch {
	case reply.ReplacementRestartAbsent && reply.ReplacementRestartGrant == nil && reply.ReplacementRestarted == nil:
		wire.Result = &agentpb.BackingChangePostgresReplicationCutoverReply_ReplacementRestartAbsent{
			ReplacementRestartAbsent: true,
		}
	case !reply.ReplacementRestartAbsent && reply.ReplacementRestartGrant != nil && reply.ReplacementRestarted == nil:
		raw, err := json.Marshal(reply.ReplacementRestartGrant)
		if err != nil {
			return err
		}
		wire.Result = &agentpb.BackingChangePostgresReplicationCutoverReply_ReplacementRestartGrant{
			ReplacementRestartGrant: raw,
		}
	case !reply.ReplacementRestartAbsent && reply.ReplacementRestartGrant != nil && reply.ReplacementRestarted != nil:
		raw, err := json.Marshal(
			postgresReplacementRestartedResult{
				Grant:       *reply.ReplacementRestartGrant,
				Observation: *reply.ReplacementRestarted,
			},
		)
		if err != nil {
			return err
		}
		wire.Result = &agentpb.BackingChangePostgresReplicationCutoverReply_ReplacementRestartedReceipt{
			ReplacementRestartedReceipt: raw,
		}
	default:
		return invalidBackingChangeDelivery()
	}
	return nil
}

func decodePostgresReplacementRestartResult(
	wire *agentpb.BackingChangePostgresReplicationCutoverReply,
	attempt workexecution.Attempt,
	request PostgresReplicationCutoverRequest,
	reply *PostgresReplicationCutoverReply,
) error {
	switch request.Action {
	case AdmitPostgresReplacementRestart, LookupPostgresReplacementRestartGrant:
		if wire.GetEvidence() != nil {
			return invalidBackingChangeDelivery()
		}
		if wire.GetReplacementRestartAbsent() {
			if request.Action != LookupPostgresReplacementRestartGrant || reply.Revision != 0 {
				return invalidBackingChangeDelivery()
			}
			reply.ReplacementRestartAbsent = true
			return nil
		}
		grant := new(PostgresReplicationReplacementRestartGrant)
		if decodePostgresBridgeCanonical(wire.GetReplacementRestartGrant(), grant) != nil ||
			!validWirePostgresReplacementRestartGrant(*grant, attempt, request) ||
			reply.Revision != grant.Revision || request.Action == LookupPostgresReplacementRestartGrant && !grant.Replay {
			return invalidBackingChangeDelivery()
		}
		reply.ReplacementRestartGrant = grant
	case RecordPostgresReplacementRestarted, LookupPostgresReplacementRestarted:
		var result postgresReplacementRestartedResult
		if decodePostgresBridgeCanonical(wire.GetReplacementRestartedReceipt(), &result) != nil ||
			!validWirePostgresReplacementRestartGrant(result.Grant, attempt, request) || !result.Grant.Replay ||
			result.Grant.Revision != request.ReplacementRestartRevision || reply.Revision <= request.ReplacementRestartRevision ||
			!validWirePostgresReplacementRestarted(result.Observation, attempt, request.ReplacementRestartRevision) ||
			request.ReplacementRestarted != nil && *request.ReplacementRestarted != result.Observation {
			return invalidBackingChangeDelivery()
		}
		proof, err := result.Observation.Reference(result.Grant)
		if err != nil || proof != reply.Evidence {
			return invalidBackingChangeDelivery()
		}
		reply.ReplacementRestartGrant, reply.ReplacementRestarted = &result.Grant, &result.Observation
	default:
		return invalidBackingChangeDelivery()
	}
	return nil
}
