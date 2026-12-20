//go:build !linux

package composehelper

import "context"

func confirmInterruptedPostgresStandbyAccessFiles(context.Context, PostgresReplicationStandbyInterruptionInput) error {
	return invalidReplicationProbe()
}
