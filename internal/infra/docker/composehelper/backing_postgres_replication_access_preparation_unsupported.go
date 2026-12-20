//go:build !linux

package composehelper

import "context"

func allocatePostgresReplicationAccessStages(context.Context, PostgresReplicationSlotInput) (
	PostgresReplicationAccessStaging, PostgresReplicationAccessStaging, error,
) {
	return PostgresReplicationAccessStaging{}, PostgresReplicationAccessStaging{}, invalidReplicationProbe()
}
