package executionplan

import (
	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

type PostgresReplicationInterruptedOriginalRetirementScope struct {
	Switch          backingchange.Receipt                                  `json:"switch"`
	SwitchRevision  int64                                                  `json:"switch_revision"`
	Serving         backingchange.Receipt                                  `json:"serving"`
	ServingRevision int64                                                  `json:"serving_revision"`
	ServingFloor    PostgresReplicationServingStarted                      `json:"serving_floor"`
	Basis           PostgresReplicationOriginalRetirementBasis             `json:"basis"`
	Grant           *PostgresReplicationOriginalRetirementGrant            `json:"grant,omitempty"`
	Restart         *PostgresReplicationInterruptedReplacementRestartScope `json:"restart,omitempty"`
}

func validInterruptedOriginalRetirementScope(scope PostgresReplicationBridgeRetirementScope,
	shutdown *PostgresReplicationInterruptedShutdownScope,
) bool {
	start := shutdown.Storage.Create.Start
	retirement := start.OriginalRetirement
	basis := retirement.Basis
	floor := retirement.ServingFloor
	candidate := StartedBackingPostgresCandidate{Prepared: start.Created.Candidate, StartedAt: floor.StartedAt,
		Network: floor.Network, NetworkID: floor.NetworkID, EndpointID: floor.EndpointID, Address: floor.Address.String()}
	if retirement.SwitchRevision <= start.StartedRevision || retirement.ServingRevision <= retirement.SwitchRevision ||
		basis.ServingRevision != retirement.ServingRevision || basis.ServingProof != retirement.Serving.Proof ||
		basis.Fence != scope.WriterFenceRecovery.Isolation || basis.Serving.Candidate != candidate ||
		basis.Serving.ObservedAt.Before(floor.ObservedAt) || basis.Validate() != nil ||
		!continuesInterruptedServingStarted(scope, shutdown, floor) ||
		retirement.Serving.Proof == retirement.Switch.Proof || retirement.Serving.Proof == start.StartedEvidence {
		return false
	}
	progress, err := InterruptedPostgresReplicationEndpointProgress(scope)
	if err != nil {
		return false
	}
	progress, err = progress.Acknowledge(scope.Plan, retirement.Switch)
	if err != nil {
		return false
	}
	progress, err = progress.Begin(scope.Plan)
	if err != nil || progress.Pending == nil || progress.Pending.Step != backingchange.VerifyServing {
		return false
	}
	if _, err := progress.Acknowledge(scope.Plan, retirement.Serving); err != nil {
		return false
	}
	return (retirement.Grant == nil || retirement.Grant.Replay && validInterruptedOriginalRetirementGrant(retirement, *retirement.Grant)) &&
		validInterruptedReplacementRestartScope(retirement)
}

func validInterruptedOriginalRetirementGrant(retirement *PostgresReplicationInterruptedOriginalRetirementScope,
	grant PostgresReplicationOriginalRetirementGrant,
) bool {
	return grant.Basis == retirement.Basis && grant.Validate() == nil
}

func validInterruptedOriginalRetirementReport(scope PostgresReplicationBridgeRetirementScope,
	retirement *PostgresReplicationInterruptedOriginalRetirementScope, report PostgresReplicationInterruptedStartReport,
) bool {
	grant, observed := report.RetirementGrant, report.OriginalRetired
	if report.AdmitRetirement {
		return retirement.Grant == nil && grant == nil && observed == nil
	}
	return grant != nil && observed != nil && validInterruptedOriginalRetirementGrant(retirement, *grant) &&
		!observed.ObservedAt.Before(scope.Forward.Deadline) &&
		(grant.Replay && retirement.Grant != nil && *grant == *retirement.Grant && !observed.ObservedAt.Before(grant.ExpiresAt) ||
			!grant.Replay && retirement.Grant == nil && !grant.AdmittedAt.Before(scope.Forward.Deadline)) &&
		observed.Validate(*grant) == nil
}

func openInterruptedOriginalRetirementReply(scope PostgresReplicationBridgeRetirementScope,
	retirement *PostgresReplicationInterruptedOriginalRetirementScope, report PostgresReplicationInterruptedStartReport,
	rawGrant []byte, revision int64, evidence workexecution.Input,
) (PostgresReplicationBridgeRetirementResult, error) {
	var zero PostgresReplicationBridgeRetirementResult
	result := PostgresReplicationBridgeRetirementResult{Revision: revision, Evidence: evidence}
	if report.AdmitRetirement {
		var grant PostgresReplicationOriginalRetirementGrant
		if evidence != (workexecution.Input{}) ||
			decodeBoundedPostgresCanonical(
				rawGrant,
				&grant,
				maximumPostgresReplicationWriterFenceObservationPayload,
			) != nil ||
			revision != grant.Revision || !validInterruptedOriginalRetirementGrant(retirement, grant) ||
			!grant.Replay && grant.AdmittedAt.Before(scope.Forward.Deadline) {
			return zero, invalidBackingChangeDelivery()
		}
		result.ServingRecoveryOriginalRetirementGrant = &grant
		return result, nil
	}
	observed := report.OriginalRetired
	proof, err := observed.Reference(*report.RetirementGrant)
	if err != nil || len(rawGrant) != 0 || revision <= observed.GrantRevision || evidence != proof {
		return zero, invalidBackingChangeDelivery()
	}
	result.ServingRecoveryOriginalRetired = observed
	return result, nil
}
