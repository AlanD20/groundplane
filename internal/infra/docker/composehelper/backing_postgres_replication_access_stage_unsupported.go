//go:build !linux

package composehelper

import "context"

func writePostgresReplicationStage(
	context.Context,
	PostgresReplicationAccessStaging,
	[]PostgresReplicationAccessFile,
	uint32,
	uint32,
) error {
	return invalidReplicationProbe()
}

func readPostgresReplicationStage(
	context.Context,
	PostgresReplicationAccessStaging,
	[]PostgresReplicationAccessFile,
	uint32,
	uint32,
) error {
	return invalidReplicationProbe()
}
