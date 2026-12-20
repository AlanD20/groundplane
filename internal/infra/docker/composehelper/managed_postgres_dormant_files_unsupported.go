//go:build !linux

package composehelper

import (
	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func readManagedPostgresPreparedFiles(managedPostgresDormantSpec) (backingchange.PostgresStorageIdentity, error) {
	return backingchange.PostgresStorageIdentity{}, invalidManagedPostgresDormant()
}

func readManagedPostgresProvisionDirectories(
	managedPostgresDormantSpec,
) (backingchange.PostgresStorageIdentity, error) {
	return backingchange.PostgresStorageIdentity{}, invalidManagedPostgresDormant()
}

func verifyManagedProvisionStorage(managedPostgresDormantSpec, backingchange.PostgresStorageIdentity, bool) error {
	return invalidManagedPostgresDormant()
}

func verifyManagedPostgresRestoreFile(string, *agentpb.MaterializeFile) error {
	return invalidManagedPostgresDormant()
}

func inspectManagedPostgresRestoreFile(string, *agentpb.MaterializeFile) (bool, error) {
	return false, invalidManagedPostgresDormant()
}
