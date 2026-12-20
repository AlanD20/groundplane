//go:build !linux

package composehelper

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
)

func withPostgresReplicationRollbackSourceFiles(
	context.Context,
	string,
	backingchange.PostgresRollbackReplicationCleanup,
	func(context.Context) error,
	bool,
	func(context.Context, func(context.Context) error, bool) error,
) error {
	return invalidReplicationProbe()
}
