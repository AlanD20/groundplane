package composehelper

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
)

type postgresStandbyEffects struct {
	inspect func(context.Context) (privatePostgresStandbyInspection, error)
	confirm func(context.Context, bool) error
	start   func(context.Context) error
	verify  func(context.Context, privatePostgresStandbyInspection) (postgres16protocol.PhysicalReplay, error)
}

func startPostgresReplicationStandby(
	ctx context.Context,
	input PostgresReplicationStandbyInput,
	effects postgresStandbyEffects,
	record RecordPostgresStandbyLaunch,
) (PostgresReplicationStandbyObserved, error) {
	var zero PostgresReplicationStandbyObserved
	before, err := effects.inspect(ctx)
	if err != nil {
		return zero, err
	}
	if !before.created() {
		return zero, invalidReplicationProbe()
	}
	if err := effects.confirm(ctx, false); err != nil {
		return zero, err
	}
	claim := PostgresReplicationStandbyLaunch{
		ContainerID:             input.ContainerID,
		ImageID:                 input.ImageID,
		NetworkID:               input.NetworkID,
		Address:                 input.StandbyAddress,
		ManifestSHA256:          input.Seed.ManifestSHA256,
		SeedReceiptRevision:     input.SeedReceiptRevision,
		ProtectedAccessRevision: input.ProtectedAccessRevision,
		ObservedAt:              time.Now().UTC(),
	}
	admission, err := record(ctx, claim)
	if err != nil {
		return zero, err
	}
	if admission.Replay || admission.Launch != claim || !validStandbyAdmission(input, admission) {
		return zero, invalidReplicationProbe()
	}
	dispatch, cancel := context.WithDeadline(
		ctx,
		admission.RecordedAt.Add(backingchange.PostgresReplicationStandbyDispatchWindow),
	)
	defer cancel()
	current, err := effects.inspect(dispatch)
	if err != nil {
		return zero, err
	}
	if !current.created() {
		return zero, invalidReplicationProbe()
	}
	if err := effects.confirm(dispatch, false); err != nil {
		return zero, err
	}
	if err := dispatch.Err(); err != nil {
		return zero, err
	}
	// A lost response does not imply Docker failed to start. Verify that
	// exact same service and report only positive observed state.
	_ = effects.start(dispatch)
	return finishPostgresReplicationStandby(ctx, admission, effects)
}

func finishPostgresReplicationStandby(
	ctx context.Context,
	admission PostgresReplicationStandbyAdmission,
	effects postgresStandbyEffects,
) (
	PostgresReplicationStandbyObserved, error,
) {
	var zero PostgresReplicationStandbyObserved
	current, err := effects.inspect(ctx)
	if err != nil {
		return zero, err
	}
	if !current.running() || !current.StartedAt.After(admission.RecordedAt) ||
		!current.StartedAt.Before(admission.RecordedAt.Add(backingchange.PostgresReplicationStandbyDispatchWindow)) {
		return zero, invalidReplicationProbe()
	}
	if err := effects.confirm(ctx, true); err != nil {
		return zero, err
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	proof, err := effects.verify(ctx, current)
	if err != nil {
		return zero, err
	}
	after, err := effects.inspect(ctx)
	if err != nil {
		return zero, err
	}
	if !after.running() || !after.StartedAt.Equal(current.StartedAt) || after.Endpoint != current.Endpoint ||
		!proof.InRecovery || proof.ReplayPauseState != "not paused" || proof.ReceiverStatus != "streaming" {
		return zero, invalidReplicationProbe()
	}
	if err := effects.confirm(ctx, true); err != nil {
		return zero, err
	}
	return PostgresReplicationStandbyObserved{
		LaunchRevision: admission.Revision,
		StartedAt:      current.StartedAt,
		ObservedAt:     time.Now().UTC(),
		NetworkID:      current.Endpoint.NetworkID,
		EndpointID:     current.Endpoint.EndpointID,
		Address:        current.Endpoint.Address,
		Replay:         proof,
	}, nil
}

func validStandbyAdmission(input PostgresReplicationStandbyInput, admission PostgresReplicationStandbyAdmission) bool {
	attempt, launch, at := input.Scope.Attempt, admission.Launch, admission.RecordedAt
	return attempt.StartedAt != nil && launch.ContainerID == input.ContainerID && launch.ImageID == input.ImageID &&
		launch.NetworkID == input.NetworkID && launch.Address == input.StandbyAddress && launch.ManifestSHA256 == input.Seed.ManifestSHA256 &&
		launch.SeedReceiptRevision == input.SeedReceiptRevision &&
		launch.ProtectedAccessRevision == input.ProtectedAccessRevision && admission.Revision > max(input.SeedReceiptRevision, input.ProtectedAccessRevision) &&
		!launch.ObservedAt.Before(
			*attempt.StartedAt,
		) && !at.Before(launch.ObservedAt) && !at.After(time.Now()) && at.Before(attempt.Deadline)
}
