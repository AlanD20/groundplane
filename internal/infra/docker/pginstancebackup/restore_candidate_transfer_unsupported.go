//go:build !linux

package pginstancebackup

import (
	"context"

	"github.com/AlanD20/groundplane/internal/infra/docker/instancestage"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func transferRestoreData(context.Context, RestoreCandidateVolumeTarget, *instancestage.Stage, RestoreCandidateStorage,
	func(context.Context) error,
) error {
	return errs.New(errs.KindStateConflict, "postgres restore storage transfer requires Linux descriptor confinement")
}

func syncPromotedReplicationTransfer(
	context.Context,
	RestoreCandidateVolumeTarget,
	*instancestage.Stage,
	RestoreCandidateStorage,
) error {
	return errs.New(errs.KindStateConflict, "postgres restore storage transfer requires Linux descriptor confinement")
}
