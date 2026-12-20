//go:build !linux

package composehelper

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/backingprovision"
)

func retainFailedManagedPostgresData(
	context.Context,
	managedPostgresDormantSpec,
	backingprovision.ManagedPostgresRecovery,
) error {
	return invalidManagedPostgresProvisionCleanup()
}
