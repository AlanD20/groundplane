package executionplan

import (
	"encoding/json"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type PostgresReplicationWriterRecoveryDrainScope struct {
	Baseline      PostgresReplicationWriterFenceCutoffScope                    `json:"baseline"`
	Grant         *backingchange.PostgresReplicationWriterRecoveryDrainGrant   `json:"grant,omitempty"`
	GrantEvidence workexecution.Input                                          `json:"grant_evidence,omitzero"`
	Receipt       *backingchange.PostgresReplicationWriterRecoveryDrainReceipt `json:"receipt,omitempty"`
}

func validWriterRecoveryDrainScope(scope PostgresReplicationBridgeRetirementScope) bool {
	history := scope.WriterFenceRecovery
	drain := history.DrainRecovery
	if drain == nil {
		return true
	}
	baseline, grant := drain.Baseline, drain.Grant
	if baseline.Observation.State != backingchange.PostgresReplicationWriterIsolated ||
		history.IsolationRevision <= history.Grant.Revision || history.Grant.Revision <= history.FenceIntent().FenceRevision ||
		baseline.Revision <= max(
			history.IsolationRevision,
			baseline.Observation.DrainGrantRevision,
			history.DrainRevision,
		) ||
		!validSeedRecoveryEvidence(baseline.Evidence, scope.Forward.Input) ||
		!validWriterFenceObservationInScope(scope, baseline.Observation) {
		return false
	}
	if grant == nil {
		return drain.GrantEvidence == (workexecution.Input{}) && drain.Receipt == nil && history.Cutoff == nil
	}
	if !grant.Replay || grant.ObservationEvidence.ID != scope.Forward.Input.ID ||
		!validSeedRecoveryEvidence(drain.GrantEvidence, scope.Forward.Input) ||
		drain.GrantEvidence == baseline.Evidence || !validWriterFenceObservationInScope(scope, grant.Preflight) {
		return false
	}
	if grant.Actor == scope.Replacement &&
		(grant.ObservationRevision != baseline.Revision || grant.ObservationEvidence != baseline.Evidence) {
		return false
	}
	// A replacement can inherit a grant based on an older observation. Keep
	// its exact historical sample distinct from this generation's baseline.
	anchor := baseline.Observation
	if grant.Actor != scope.Replacement {
		if !baseline.Observation.MatchesIsolatedWriter(grant.Preflight) || grant.Revision >= baseline.Revision {
			return false
		}
		anchor = grant.Preflight
	}
	if grant.Validate(scope.Forward.Executor, scope.Replacement, anchor) != nil {
		return false
	}
	if history.Cutoff == nil {
		return drain.Receipt == nil
	}
	receipt := drain.Receipt
	return receipt != nil && receipt.Actor.Generation <= scope.Replacement.Generation &&
		(receipt.Actor.Generation < scope.Replacement.Generation || receipt.Actor == scope.Replacement) &&
		receipt.Validate(*grant, receipt.Actor) == nil &&
		history.Cutoff.Revision > grant.Revision && history.Cutoff.Evidence != drain.GrantEvidence &&
		history.Cutoff.Evidence != baseline.Evidence &&
		history.Cutoff.Observation.Equal(receipt.Observed)
}

func validWriterFenceObservationInScope(scope PostgresReplicationBridgeRetirementScope,
	observed backingchange.PostgresReplicationWriterFenceRecoveryObservation,
) bool {
	history := scope.WriterFenceRecovery
	return observed.Validate(scope.Forward, history.Verified, history.FenceIntent(), history.Grant,
		history.Isolation, history.IsolationRevision, history.DrainGrant, history.Drain, history.DrainRevision) == nil
}

func IsPostgresReplicationWriterRecoveryDrainRequest(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
) bool {
	switch wire.GetAction().(type) {
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_WriterRecoveryDrainPreflight,
		*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_WriterRecoveryDrained:
		return true
	}
	return false
}

func EncodePostgresReplicationWriterRecoveryDrainRequest(
	scope *agentpb.BackingChangePostgresReplicationBridgeRetirementScope,
	preflight *backingchange.PostgresReplicationWriterFenceRecoveryObservation,
	receipt *backingchange.PostgresReplicationWriterRecoveryDrainReceipt,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest, error) {
	wire := &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest{Scope: proto.CloneOf(scope)}
	if (preflight == nil) == (receipt == nil) {
		return nil, invalidBackingChangeDelivery()
	}
	if preflight != nil {
		raw, err := json.Marshal(preflight)
		if err != nil {
			return nil, err
		}
		wire.Action = &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_WriterRecoveryDrainPreflight{
			WriterRecoveryDrainPreflight: raw,
		}
	} else {
		raw, err := json.Marshal(receipt)
		if err != nil {
			return nil, err
		}
		wire.Action = &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_WriterRecoveryDrained{WriterRecoveryDrained: raw}
	}
	if _, _, _, err := DecodePostgresReplicationWriterRecoveryDrainRequest(wire, postgresReplicationBridgeRetirementActor(scope)); err != nil {
		return nil, err
	}
	return wire, nil
}

func DecodePostgresReplicationWriterRecoveryDrainRequest(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	actor workexecution.Identity,
) (PostgresReplicationBridgeRetirementScope, *backingchange.PostgresReplicationWriterFenceRecoveryObservation,
	*backingchange.PostgresReplicationWriterRecoveryDrainReceipt, error) {
	var zero PostgresReplicationBridgeRetirementScope
	if RejectUnknown(wire) != nil {
		return zero, nil, nil, invalidBackingChangeDelivery()
	}
	scope, err := openPostgresReplicationBridgeRetirementScope(wire.GetScope(), actor)
	history := scope.WriterFenceRecovery
	if err != nil || history == nil || history.DrainRecovery == nil || history.Cutoff != nil {
		return zero, nil, nil, invalidBackingChangeDelivery()
	}
	drain := history.DrainRecovery
	switch action := wire.GetAction().(type) {
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_WriterRecoveryDrainPreflight:
		var observed backingchange.PostgresReplicationWriterFenceRecoveryObservation
		if action != nil && decodeBoundedPostgresCanonical(action.WriterRecoveryDrainPreflight, &observed, maximumPostgresReplicationWriterFenceObservationPayload) == nil &&
			observed.ContinuesIsolatedWriter(drain.Baseline.Observation) &&
			(drain.Grant == nil || !observed.ObservedAt.Before(drain.Grant.ExpiresAt)) &&
			validWriterFenceObservationInScope(scope, observed) {
			return scope, &observed, nil, nil
		}
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_WriterRecoveryDrained:
		var receipt backingchange.PostgresReplicationWriterRecoveryDrainReceipt
		if action != nil && decodeBoundedPostgresCanonical(action.WriterRecoveryDrained, &receipt, maximumPostgresReplicationWriterFenceObservationPayload) == nil &&
			validWriterRecoveryDrainReceipt(scope, receipt) {
			return scope, nil, &receipt, nil
		}
	}
	return zero, nil, nil, invalidBackingChangeDelivery()
}

func validWriterRecoveryDrainReceipt(scope PostgresReplicationBridgeRetirementScope,
	receipt backingchange.PostgresReplicationWriterRecoveryDrainReceipt,
) bool {
	drain := scope.WriterFenceRecovery.DrainRecovery
	if receipt.Actor != scope.Replacement || !receipt.Observed.Drained() ||
		!receipt.Observed.ContinuesIsolatedWriter(drain.Baseline.Observation) ||
		!validWriterFenceObservationInScope(scope, receipt.Observed) {
		return false
	}
	if grant := drain.Grant; grant != nil {
		if receipt.GrantRevision == grant.Revision {
			return receipt.Validate(*grant, scope.Replacement) == nil
		}
		return receipt.GrantRevision > max(grant.Revision, drain.Baseline.Revision)
	}
	return receipt.GrantRevision > drain.Baseline.Revision
}
