package executionplan

import (
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
)

// PostgresReplicationInterruptedManagedEndpointScope binds the replacement
// Agent to the original reviewed switch and one bounded continuation.
type PostgresReplicationInterruptedManagedEndpointScope struct {
	ActivationRevision   int64                             `json:"activation_revision"`
	ServingFloor         PostgresReplicationServingStarted `json:"serving_floor"`
	GrantRevision        int64                             `json:"grant_revision"`
	DispatchRevision     int64                             `json:"dispatch_revision"`
	ContinuationRevision int64                             `json:"continuation_revision"`
	AdmittedAt           time.Time                         `json:"admitted_at"`
	ExpiresAt            time.Time                         `json:"expires_at"`
}

func validInterruptedManagedReplicationEndpoint(scope PostgresReplicationBridgeRetirementScope,
	shutdown *PostgresReplicationInterruptedShutdownScope,
) bool {
	create := shutdown.Storage.Create
	start := create.Start
	endpoint := start.ManagedEndpoint
	return scope.Plan.Mode == backingchange.Managed && create.ManagedInput.Validate() == nil &&
		endpoint.ActivationRevision > start.StartedRevision && endpoint.GrantRevision > endpoint.ActivationRevision &&
		endpoint.DispatchRevision > endpoint.GrantRevision && endpoint.ContinuationRevision >= endpoint.DispatchRevision &&
		validBridgeRetirementInstant(endpoint.AdmittedAt) && validBridgeRetirementInstant(endpoint.ExpiresAt) &&
		!endpoint.AdmittedAt.Before(
			endpoint.ServingFloor.ObservedAt,
		) && endpoint.ExpiresAt.After(endpoint.AdmittedAt) &&
		(endpoint.ServingFloor == *start.Started || validInterruptedServingActivation(scope, shutdown, endpoint.ServingFloor))
}

func validInterruptedManagedReplicationReport(scope PostgresReplicationBridgeRetirementScope,
	start *PostgresReplicationInterruptedStartScope, report *backingchange.ManagedEndpointSwitchReport,
) bool {
	if report == nil {
		return false
	}
	endpoint := start.ManagedEndpoint
	progress, err := InterruptedPostgresReplicationEndpointProgress(scope)
	if err != nil {
		return false
	}
	pending := *progress.Pending
	create := scope.WriterFenceRecovery.VerifyFinalData.BeforeEnable.Promotion.Shutdown.Storage.Create
	return report.GrantRevision == endpoint.GrantRevision && report.DispatchRevision == endpoint.DispatchRevision &&
		report.Authority == create.ManagedInput && report.Original == progress.Receipts[1].Observed &&
		report.Candidate == pending.Target && report.Observation.Converged(pending.EndpointEpoch) &&
		backupCheckpointHexID(report.ConfigSHA256) && backupCheckpointHexID(report.Proxy.ContainerID) &&
		validBridgeRetirementInstant(report.ObservedAt) && !report.ObservedAt.Before(scope.Forward.Deadline) &&
		!report.ObservedAt.Before(endpoint.AdmittedAt) && report.ObservedAt.Before(endpoint.ExpiresAt)
}
