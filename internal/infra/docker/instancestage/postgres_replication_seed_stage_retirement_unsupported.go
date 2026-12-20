//go:build !linux

package instancestage

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
)

func (*Manager) RetireUnlaunchedPostgresReplicationSeedStage(
	context.Context,
	PostgresReplicationSeedStageRetirementInput,
	AdmitPostgresReplicationSeedStageRetirement,
) (backingchange.PostgresReplicationSeedStageRetired, error) {
	return backingchange.PostgresReplicationSeedStageRetired{}, unavailable()
}

func (*Manager) RetireAdmittedPostgresReplicationSeedStage(
	context.Context,
	PostgresReplicationAdmittedSeedStageRetirementInput,
	backingchange.PostgresReplicationAdmittedSeedStageGrant,
) (backingchange.PostgresReplicationAdmittedSeedStageRetired, error) {
	return backingchange.PostgresReplicationAdmittedSeedStageRetired{}, unavailable()
}
