package executionplan

import (
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
)

type PostgresReplicationInterruptedVerifyServingScope struct {
	Switch                backingchange.Receipt             `json:"switch"`
	SwitchRevision        int64                             `json:"switch_revision"`
	ServingFloor          PostgresReplicationServingStarted `json:"serving_floor"`
	GrantRevision         int64                             `json:"grant_revision"`
	GrantRecordedAt       time.Time                         `json:"grant_recorded_at"`
	AuthorizationRevision int64                             `json:"authorization_revision"`
	ExpiresAt             time.Time                         `json:"expires_at"`
	AccessProbeRequired   bool                              `json:"access_probe_required"`
}

func validInterruptedReplicationVerifyServing(scope PostgresReplicationBridgeRetirementScope,
	shutdown *PostgresReplicationInterruptedShutdownScope,
) bool {
	start := shutdown.Storage.Create.Start
	serving := start.VerifyServing
	if serving.SwitchRevision <= start.StartedRevision || serving.GrantRevision <= serving.SwitchRevision ||
		serving.AuthorizationRevision <= serving.GrantRevision || !validBridgeRetirementInstant(serving.GrantRecordedAt) ||
		!validBridgeRetirementInstant(serving.ExpiresAt) || !serving.ExpiresAt.After(serving.GrantRecordedAt) ||
		!continuesInterruptedServingStarted(scope, shutdown, serving.ServingFloor) {
		return false
	}
	_, err := InterruptedPostgresReplicationVerifyServingEffect(scope, serving.Switch)
	return err == nil
}

func InterruptedPostgresReplicationVerifyServingEffect(scope PostgresReplicationBridgeRetirementScope,
	endpoint backingchange.Receipt,
) (backingchange.Effect, error) {
	var zero backingchange.Effect
	progress, err := InterruptedPostgresReplicationEndpointProgress(scope)
	if err != nil {
		return zero, err
	}
	progress, err = progress.Acknowledge(scope.Plan, endpoint)
	if err != nil {
		return zero, err
	}
	progress, err = progress.Begin(scope.Plan)
	if err != nil || progress.Pending == nil || progress.Pending.Step != backingchange.VerifyServing {
		return zero, invalidBackingChangeDelivery()
	}
	return *progress.Pending, nil
}

func validInterruptedReplicationServingReport(scope PostgresReplicationBridgeRetirementScope,
	start *PostgresReplicationInterruptedStartScope, report *PostgresServingObservation,
) bool {
	if report == nil || report.Validate() != nil {
		return false
	}
	serving := start.VerifyServing
	floor := serving.ServingFloor
	candidate := StartedBackingPostgresCandidate{Prepared: start.Created.Candidate, StartedAt: floor.StartedAt,
		Network: floor.Network, NetworkID: floor.NetworkID, EndpointID: floor.EndpointID, Address: floor.Address.String()}
	return report.Candidate == candidate && !report.ObservedAt.Before(serving.GrantRecordedAt) &&
		!report.ObservedAt.Before(scope.Forward.Deadline) && report.ObservedAt.Before(serving.ExpiresAt)
}
