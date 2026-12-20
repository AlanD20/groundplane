//go:build !linux

package pginstancebackup

import (
	"context"
	"crypto/sha256"

	"github.com/AlanD20/groundplane/internal/infra/backupstage"
	"github.com/AlanD20/groundplane/internal/infra/docker/instancestage"
)

func stageLogicalRestoreArchive(context.Context, *instancestage.Stage, *backupstage.ArtifactReader,
	uint64, uint64, uint64, [sha256.Size]byte,
) (uint64, uint64, error) {
	return 0, 0, invalidLogicalRestoreCandidate()
}
