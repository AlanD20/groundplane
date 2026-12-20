//go:build !linux

package composehelper

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

func readPostgresReplicationSourceConfigFiles(
	context.Context,
	PostgresReplicationSlotInput,
) (PostgresReplicationSourceConfigFiles, error) {
	return PostgresReplicationSourceConfigFiles{}, invalidReplicationProbe()
}

func publishPostgresReplicationSourceConfigFiles(
	context.Context,
	PostgresReplicationSlotInput,
	PostgresReplicationAccessFiles,
	backingchange.PostgresReplicationProtectedSourceInstallGrant,
) (time.Time, error) {
	return time.Time{}, invalidReplicationProbe()
}

func confirmPostgresReplicationSourceConfigFiles(
	context.Context,
	PostgresReplicationSlotInput,
	PostgresReplicationAccessFiles,
	backingchange.PostgresReplicationProtectedSourceInstallGrant,
) (time.Time, error) {
	return time.Time{}, invalidReplicationProbe()
}

func inspectPostgresReplicationSourceFileCustody(
	context.Context,
	PostgresReplicationSlotInput,
	postgresReplicationSourceFileIntent,
	backingchange.PostgresReplicationSourceFileManifest,
	backingchange.PostgresReplicationProtectedSourceInstallGrant,
) (PostgresReplicationSourceFileCustody, error) {
	return PostgresReplicationSourceFileCustody{}, invalidReplicationProbe()
}

func restorePostgresReplicationSourceFiles(
	context.Context,
	PostgresReplicationSlotInput,
	postgresReplicationSourceFileIntent,
	backingchange.PostgresReplicationSourceFileManifest,
	backingchange.PostgresReplicationProtectedSourceInstallGrant,
	backingchange.PostgresReplicationProtectedSourceFileUndoGrant,
	workexecution.Identity,
	func(context.Context) error,
) (backingchange.PostgresReplicationProtectedSourceFilesRestored, error) {
	return backingchange.PostgresReplicationProtectedSourceFilesRestored{}, invalidReplicationProbe()
}

func observePostgresReplicationSourceUndo(
	context.Context,
	PostgresReplicationSlotInput,
	postgresReplicationSourceFileIntent,
	backingchange.PostgresReplicationSourceFileManifest,
	backingchange.PostgresReplicationProtectedSourceInstallGrant,
	backingchange.PostgresReplicationProtectedSourceFileUndoGrant,
	*backingchange.PostgresReplicationProtectedSourceContinueUndoGrant,
	workexecution.Identity,
	func(context.Context) error,
) (backingchange.PostgresReplicationProtectedSourceFileUndoObservation, error) {
	return backingchange.PostgresReplicationProtectedSourceFileUndoObservation{}, invalidReplicationProbe()
}

func continuePostgresReplicationSourceUndo(
	context.Context,
	PostgresReplicationSlotInput,
	postgresReplicationSourceFileIntent,
	backingchange.PostgresReplicationSourceFileManifest,
	backingchange.PostgresReplicationProtectedSourceInstallGrant,
	backingchange.PostgresReplicationProtectedSourceFileUndoGrant,
	backingchange.PostgresReplicationProtectedSourceContinueUndoGrant,
	workexecution.Identity,
	func(context.Context) error,
) (backingchange.PostgresReplicationProtectedSourceFilesRestored, error) {
	return backingchange.PostgresReplicationProtectedSourceFilesRestored{}, invalidReplicationProbe()
}

func publishPostgresReplicationWALFiles(
	context.Context,
	PostgresReplicationSlotInput,
	backingchange.PostgresReplicationWALInstallGrant,
	func(context.Context) error,
) (PostgresReplicationWALFileCustody, error) {
	return PostgresReplicationWALFileCustody{}, invalidReplicationProbe()
}

func inspectPostgresReplicationWALFiles(PostgresReplicationSlotInput, backingchange.PostgresReplicationWALInstallGrant,
) (PostgresReplicationWALFileCustody, error) {
	return PostgresReplicationWALFileCustody{}, invalidReplicationProbe()
}

func restorePostgresReplicationWALFiles(
	context.Context,
	PostgresReplicationSlotInput,
	backingchange.PostgresReplicationWALInstallGrant,
	backingchange.PostgresReplicationWALUndoGrant,
	func(context.Context) error,
) error {
	return invalidReplicationProbe()
}

func inspectRestoredPostgresReplicationWALFiles(PostgresReplicationSlotInput,
	backingchange.PostgresReplicationWALInstallGrant, backingchange.PostgresReplicationWALUndoGrant,
) (bool, error) {
	return false, invalidReplicationProbe()
}

func reclaimPostgresReplicationWALFiles(
	context.Context,
	PostgresReplicationSlotInput,
	backingchange.PostgresReplicationWALInstallGrant,
	backingchange.PostgresReplicationWALUndoGrant,
	func(context.Context) error,
) error {
	return invalidReplicationProbe()
}
