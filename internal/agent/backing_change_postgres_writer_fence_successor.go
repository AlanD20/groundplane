package agent

import (
	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func advanceActiveWriterAttachment(
	before, after *executionplan.PostgresReplicationWriterFenceRecovery,
	scope executionplan.PostgresReplicationBridgeRetirementScope,
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementScope,
) bool {
	if before.Attached == nil {
		if after.Attached == nil || before.Grant.Revision != 0 || before.IsolationRevision != 0 ||
			before.DrainRecovery != nil || before.Cutoff != nil || before.VerifyFinalData != nil {
			return false
		}
		before.Attached = after.Attached
		return true
	}
	grant := after.Grant
	recovery, baseline := grant.Recovery, before.Attached
	if after.Attached != nil || !grant.Replay || !grant.ValidRecovery(scope.Forward) ||
		grant.Preflight.Intent != before.Intent || recovery.Actor != scope.Replacement ||
		recovery.ObservationRevision != baseline.Revision || recovery.ObservationEvidence != baseline.Evidence ||
		!grant.Preflight.ObservedAt.Equal(baseline.Observation.ObservedAt) {
		return false
	}
	request, err := executionplan.EncodePostgresReplicationWriterFenceAttachedAdmissionRequest(wire)
	if err != nil {
		return false
	}
	_, scopeHash, err := executionplan.DecodePostgresReplicationWriterFenceAttachedAdmissionRequest(
		request,
		scope.Replacement,
	)
	if err != nil || recovery.ScopeSHA256 != scopeHash {
		return false
	}
	before.Intent = backingchange.PostgresReplicationWriterFenceIntent{}
	before.Attached, before.Grant, before.GrantEvidence = nil, grant, after.GrantEvidence
	return after.IsolationRevision == 0 || advanceActiveWriterIsolation(before, after, scope.Forward, scope.Replacement)
}

func advanceActiveWriterIsolation(
	before, after *executionplan.PostgresReplicationWriterFenceRecovery,
	forward workexecution.Attempt,
	replacement workexecution.Identity,
) bool {
	if before.IsolationRevision != 0 ||
		before.Isolation != (backingchange.PostgresReplicationWriterFenceObservation{}) ||
		before.IsolationEvidence != (workexecution.Input{}) ||
		before.DrainGrant != nil ||
		before.DrainRecovery != nil ||
		before.Cutoff != nil ||
		before.VerifyFinalData != nil {
		return false
	}
	isolation := after.Isolation
	recovery := isolation.Recovery
	proof, err := isolation.Reference()
	if err != nil || proof != after.IsolationEvidence ||
		!isolation.ValidRecoveredIsolation(forward, before.Grant, after.IsolationRevision) ||
		recovery.Actor.HostID != replacement.HostID || recovery.Actor.Generation > replacement.Generation ||
		recovery.Actor.Generation == replacement.Generation && recovery.Actor != replacement {
		return false
	}
	before.Isolation, before.IsolationRevision, before.IsolationEvidence = isolation, after.IsolationRevision, proof
	return true
}

func advanceActiveWriterDisconnectRetry(
	before, after *executionplan.PostgresReplicationWriterFenceRecovery,
	scope executionplan.PostgresReplicationBridgeRetirementScope,
) bool {
	if before.DisconnectRetry == nil {
		if after.DisconnectRetry == nil || !before.Grant.Replay || before.IsolationRevision != 0 ||
			before.DrainRecovery != nil || before.Cutoff != nil || before.VerifyFinalData != nil {
			return false
		}
		before.DisconnectRetry = after.DisconnectRetry
		return true
	}
	recovery := after.Isolation.Recovery
	if after.DisconnectRetry != nil || recovery.Actor != scope.Replacement ||
		recovery.DisconnectRetryRevision <= before.DisconnectRetry.Revision ||
		!advanceActiveWriterIsolation(before, after, scope.Forward, scope.Replacement) {
		return false
	}
	before.DisconnectRetry = nil
	return true
}

func advanceActiveWriterRecoveryToVerify(before *executionplan.PostgresReplicationBridgeRetirementScope,
	after executionplan.PostgresReplicationBridgeRetirementScope,
) bool {
	history, next := before.WriterFenceRecovery, after.WriterFenceRecovery
	verify := next.VerifyFinalData
	if prior := history.VerifyFinalData; prior != nil {
		if prior.BeforeEnable != nil {
			return advanceActivePrivatePromotion(prior.BeforeEnable, verify.BeforeEnable)
		}
		if verify.BeforeEnable == nil || verify.BeforeEnable.Promotion != nil ||
			verify.BeforeEnable.ReplayRecordedAt.Before(prior.GrantRecordedAt) {
			return false
		}
		prior.BeforeEnable, prior.GrantRecordedAt = verify.BeforeEnable, verify.GrantRecordedAt
		return true
	}
	if history.VerifyFinalData != nil || history.Cutoff == nil || verify.CutoffRevision <= history.Cutoff.Revision ||
		len(before.Cutover.Receipts) != 1 || len(after.Cutover.Receipts) != 2 ||
		before.Cutover.Receipts[0] != after.Cutover.Receipts[0] ||
		after.Cutover.Receipts[1].Effect != *before.Cutover.Pending ||
		after.Cutover.Receipts[1].Proof != history.IsolationEvidence ||
		after.Cutover.Receipts[1].FinalCommit != verify.CutoffEvidence {
		return false
	}
	if drain := history.DrainRecovery; drain != nil {
		if drain.Grant == nil || verify.RecoveryDrain == nil || verify.RecoveryDrain.Revision != drain.Grant.Revision {
			return false
		}
	} else if verify.RecoveryDrain != nil {
		return false
	}
	before.Cutover = after.Cutover
	history.Cutoff, history.DrainRecovery, history.VerifyFinalData = nil, nil, verify
	return true
}

func advanceActiveWriterRecovery(before, after *executionplan.PostgresReplicationWriterFenceRecovery) bool {
	if before.Cutoff != nil || after.Cutoff == nil && after.DrainRecovery == nil {
		return false
	}
	if prior := before.DrainRecovery; prior != nil {
		next := after.DrainRecovery
		if next == nil || next.Grant == nil || next.Baseline.Revision != prior.Baseline.Revision ||
			next.Baseline.Evidence != prior.Baseline.Evidence || !next.Baseline.Observation.Equal(prior.Baseline.Observation) {
			return false
		}
		if prior.Grant == nil {
			if next.Grant.PriorRevision != 0 {
				return false
			}
		} else if next.Grant.Revision != prior.Grant.Revision && next.Grant.PriorRevision != prior.Grant.Revision ||
			next.Grant.Revision == prior.Grant.Revision && (after.Cutoff == nil || next.GrantEvidence != prior.GrantEvidence) {
			return false
		}
	}
	before.DrainRecovery, before.Cutoff = after.DrainRecovery, after.Cutoff
	return true
}
