package executionplan

import "github.com/AlanD20/groundplane/internal/common/workexecution"

type PostgresReplicationInterruptedReplacementRestartScope struct {
	OriginalRetired         PostgresReplicationOriginalRetired          `json:"original_retired"`
	OriginalRetiredRevision int64                                       `json:"original_retired_revision"`
	OriginalRetiredProof    workexecution.Input                         `json:"original_retired_proof"`
	Grant                   *PostgresReplicationReplacementRestartGrant `json:"grant,omitempty"`
}

func validInterruptedReplacementRestartScope(retirement *PostgresReplicationInterruptedOriginalRetirementScope) bool {
	restart, original := retirement.Restart, retirement.Grant
	if restart == nil {
		return true
	}
	if original == nil || !original.Replay || restart.OriginalRetiredRevision <= original.Revision ||
		restart.OriginalRetiredProof == retirement.Serving.Proof || restart.OriginalRetiredProof == retirement.Switch.Proof {
		return false
	}
	proof, err := restart.OriginalRetired.Reference(*original)
	return err == nil && proof == restart.OriginalRetiredProof &&
		(restart.Grant == nil || restart.Grant.Replay && validInterruptedReplacementRestartGrant(retirement, *restart.Grant))
}

func validInterruptedReplacementRestartGrant(retirement *PostgresReplicationInterruptedOriginalRetirementScope,
	grant PostgresReplicationReplacementRestartGrant,
) bool {
	restart := retirement.Restart
	return retirement.Grant != nil && grant.OriginalGrant == *retirement.Grant &&
		grant.OriginalRetired == restart.OriginalRetired && grant.OriginalRetiredRevision == restart.OriginalRetiredRevision &&
		grant.OriginalRetiredProof == restart.OriginalRetiredProof && grant.Validate() == nil
}

func validInterruptedReplacementRestartReport(scope PostgresReplicationBridgeRetirementScope,
	retirement *PostgresReplicationInterruptedOriginalRetirementScope, report PostgresReplicationInterruptedStartReport,
) bool {
	restart := retirement.Restart
	grant, observed := report.RestartGrant, report.ReplacementRestarted
	if report.AdmitRestart {
		return restart.Grant == nil && grant == nil && observed == nil
	}
	return grant != nil && observed != nil && validInterruptedReplacementRestartGrant(retirement, *grant) &&
		!observed.Serving.ObservedAt.Before(scope.Forward.Deadline) &&
		(grant.Replay && restart.Grant != nil && *grant == *restart.Grant && !observed.Serving.ObservedAt.Before(grant.ExpiresAt) ||
			!grant.Replay && restart.Grant == nil && !grant.AdmittedAt.Before(scope.Forward.Deadline)) &&
		observed.Validate(*grant) == nil
}

func openInterruptedReplacementRestartReply(scope PostgresReplicationBridgeRetirementScope,
	retirement *PostgresReplicationInterruptedOriginalRetirementScope, report PostgresReplicationInterruptedStartReport,
	rawGrant []byte, revision int64, evidence workexecution.Input,
) (PostgresReplicationBridgeRetirementResult, error) {
	var zero PostgresReplicationBridgeRetirementResult
	result := PostgresReplicationBridgeRetirementResult{Revision: revision, Evidence: evidence}
	if report.AdmitRestart {
		var grant PostgresReplicationReplacementRestartGrant
		if evidence != (workexecution.Input{}) ||
			decodeBoundedPostgresCanonical(
				rawGrant,
				&grant,
				maximumPostgresReplicationWriterFenceObservationPayload,
			) != nil ||
			revision != grant.Revision || !validInterruptedReplacementRestartGrant(retirement, grant) ||
			!grant.Replay && grant.AdmittedAt.Before(scope.Forward.Deadline) {
			return zero, invalidBackingChangeDelivery()
		}
		result.ServingRecoveryReplacementRestartGrant = &grant
		return result, nil
	}
	observed := report.ReplacementRestarted
	proof, err := observed.Reference(*report.RestartGrant)
	if err != nil || len(rawGrant) != 0 || revision <= observed.GrantRevision || evidence != proof {
		return zero, invalidBackingChangeDelivery()
	}
	result.ServingRecoveryReplacementRestarted = observed
	return result, nil
}
