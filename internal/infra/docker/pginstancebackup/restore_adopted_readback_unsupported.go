//go:build !linux

package pginstancebackup

import (
	"context"

	"github.com/AlanD20/groundplane/internal/infra/docker/instancestage"
)

func observeRestoreTargetDirectory(context.Context, RestoreCandidateVolumeTarget) (bool, error) {
	return false, restoreTargetConflict()
}

func observeAdoptedRestoreData(context.Context, RestoreCandidateVolumeTarget, *instancestage.Stage,
	RestoreCandidateStorage,
) error {
	return restoreTargetConflict()
}

func observeRestoreTransferData(context.Context, RestoreCandidateVolumeTarget, *instancestage.Stage,
	RestoreCandidateStorage,
) (RestoreCandidateTransferState, error) {
	return "", restoreTargetConflict()
}

func RequireAdoptedRestoreSourceMoved(context.Context, *instancestage.Stage) error {
	return restoreTargetConflict()
}
