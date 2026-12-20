//go:build !linux

package composehelper

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
)

func retirePostgresStandbyAccessStage(context.Context, PostgresReplicationAccessStaging,
	backingchange.PostgresReplicationStandbyAccessRetirementGrant, postgresStandbyAccessRetirementEffects,
) error {
	return invalidReplicationProbe()
}

func observePostgresStandbyAccessRetirementStage(
	context.Context, PostgresReplicationAccessStaging, backingchange.PostgresReplicationStandbyAccessRetirementGrant,
	postgresStandbyAccessRetirementEffects,
) (backingchange.PostgresReplicationStandbyAccessRetirementRetryObservation, error) {
	return backingchange.PostgresReplicationStandbyAccessRetirementRetryObservation{}, invalidReplicationProbe()
}
