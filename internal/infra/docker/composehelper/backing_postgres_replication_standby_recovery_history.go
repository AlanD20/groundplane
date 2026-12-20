package composehelper

import (
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

func (input PostgresReplicationStandbyInterruptionInput) valid(now time.Time) bool {
	standby, launch := input.Bridge.Standby, input.Launch
	attempt, actor := standby.Scope.Attempt, input.Actor
	if !validPostgresReplicationStandbyPlacement(input.Bridge, input.Create.Preflight) ||
		!validPostgresReplicationCreateGrant(standby, input.Create) || input.TLS.Validate() != nil ||
		actor.Validate() != nil || actor.Executor != workexecution.Agent || actor.HostID != attempt.Executor.HostID ||
		actor.Generation <= attempt.Executor.Generation || attempt.FinishedAt != nil || now.Before(attempt.Deadline) {
		return false
	}
	anchor := backingchange.PostgresReplicationStandbyRecoveryObservation{CreateRevision: input.Create.Revision,
		CreatedRevision: input.CreatedRevision, LaunchRevision: launch.Revision, State: backingchange.PostgresReplicationStandbyAbsent,
		ObservedAt: now}
	if anchor.Validate(
		attempt,
		input.Create,
		input.Created,
		input.CreatedRevision,
		launch.Launch,
		launch.Revision,
	) != nil {
		return false
	}
	if launch.Revision == 0 {
		return launch == (PostgresReplicationStandbyAdmission{}) && input.LaunchExpiresAt.IsZero() &&
			input.StartupRevision == 0 &&
			input.Startup == (backingchange.PostgresReplicationStandbyObservation{})
	}
	standby.ContainerID, standby.ProtectedAccessRevision = input.Created.ContainerID, input.CreatedRevision
	if !standby.valid() || !validStandbyAdmission(standby, launch) ||
		!launch.RecordedAt.Before(input.LaunchExpiresAt) ||
		input.LaunchExpiresAt.After(attempt.Deadline) ||
		input.LaunchExpiresAt.After(launch.RecordedAt.Add(backingchange.PostgresReplicationStandbyDispatchWindow)) {
		return false
	}
	if input.StartupRevision == 0 {
		return input.Startup == (backingchange.PostgresReplicationStandbyObservation{})
	}
	startup := input.Startup
	return input.StartupRevision > launch.Revision && startup.Validate() == nil &&
		startup.LaunchRevision == launch.Revision &&
		startup.NetworkID == standby.NetworkID &&
		startup.Address == standby.StandbyAddress &&
		startup.StartedAt.After(launch.RecordedAt) &&
		startup.StartedAt.Before(input.LaunchExpiresAt) &&
		startup.ObservedAt.Before(attempt.Deadline)
}

func classifyInterruptedPostgresStandby(
	input PostgresReplicationStandbyInterruptionInput,
	runtime privatePostgresStandbyInspection,
	accessVolume bool,
	at time.Time,
) (backingchange.PostgresReplicationStandbyRecoveryObservation, error) {
	var zero backingchange.PostgresReplicationStandbyRecoveryObservation
	observed := backingchange.PostgresReplicationStandbyRecoveryObservation{CreateRevision: input.Create.Revision,
		CreatedRevision: input.CreatedRevision, LaunchRevision: input.Launch.Revision, ContainerID: runtime.ContainerID,
		CreatedAt: runtime.CreatedAt.UTC(), StartedAt: runtime.StartedAt.UTC(), FinishedAt: runtime.FinishedAt.UTC(),
		EndpointID: runtime.Endpoint.EndpointID, AccessVolumePresent: accessVolume, ObservedAt: at}
	switch {
	case runtime == (privatePostgresStandbyInspection{}):
		observed.State = backingchange.PostgresReplicationStandbyAbsent
	case runtime.created():
		observed.State = backingchange.PostgresReplicationStandbyCreated
	case runtime.running():
		observed.State = backingchange.PostgresReplicationStandbyRunning
	case runtime.exited():
		observed.State, observed.ExitCode, observed.OOMKilled = backingchange.PostgresReplicationStandbyExited, &runtime.ExitCode, runtime.OOMKilled
	default:
		return zero, invalidReplicationProbe()
	}
	if !observed.StartedAt.IsZero() && !observed.StartedAt.After(input.Launch.RecordedAt) ||
		input.StartupRevision != 0 &&
			(observed.State == backingchange.PostgresReplicationStandbyCreated || !observed.StartedAt.IsZero() &&
				!observed.StartedAt.Equal(input.Startup.StartedAt) || observed.State == backingchange.PostgresReplicationStandbyRunning &&
				observed.EndpointID != input.Startup.EndpointID) ||
		observed.Validate(
			input.Bridge.Standby.Scope.Attempt,
			input.Create,
			input.Created,
			input.CreatedRevision,
			input.Launch.Launch,
			input.Launch.Revision,
		) != nil {
		return zero, invalidReplicationProbe()
	}
	return observed, nil
}
