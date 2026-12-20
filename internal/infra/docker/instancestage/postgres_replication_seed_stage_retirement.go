package instancestage

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

type PostgresReplicationSeedStageRetirementInput struct {
	Spec                Spec
	Forward             workexecution.Attempt
	Actor               workexecution.Identity
	SlotAbsenceRevision int64
	ConfirmClaim        func(context.Context, workexecution.Attempt, workexecution.Identity) error
}

type PostgresReplicationAdmittedSeedStageRetirementInput struct {
	Spec                  Spec
	Forward               workexecution.Attempt
	Actor                 workexecution.Identity
	Launch                backingchange.PostgresReplicationSeedLaunch
	LaunchRevision        int64
	HelperRemovedRevision int64
	SlotAbsenceRevision   int64
	ConfirmClaim          func(context.Context, workexecution.Attempt, workexecution.Identity) error
}

// AdmitPostgresReplicationSeedStageRetirement looks up a saved grant on nil
// input. A fresh grant covers one exact private stage, including proved absence.
type AdmitPostgresReplicationSeedStageRetirement func(context.Context, *backingchange.PostgresReplicationSeedStagePreflight) (
	backingchange.PostgresReplicationSeedStageGrant, error,
)
