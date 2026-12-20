//go:build !linux

package composehelper

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
)

func retirePostgresReplicationSourceTLS(
	context.Context,
	PostgresReplicationSourceTLSRetirementInput,
	postgresReplicationSourceFileIntent,
	backingchange.PostgresReplicationProtectedSourceTLSRetirementGrant,
	func(context.Context) error,
) error {
	return invalidReplicationProbe()
}

func confirmPostgresReplicationSourceTLSRetired(
	PostgresReplicationSourceTLSRetirementInput, postgresReplicationSourceFileIntent,
) error {
	return invalidReplicationProbe()
}

func inspectUnsealedPostgresReplicationSourceTLSRetirement(
	context.Context, PostgresReplicationSourceTLSRetirementInput, postgresReplicationSourceFileIntent,
	backingchange.PostgresReplicationProtectedSourceTLSRetirementGrant, func(context.Context) error,
) (PostgresReplicationSourceFileCustody, string, error) {
	return PostgresReplicationSourceFileCustody{}, "", invalidReplicationProbe()
}
