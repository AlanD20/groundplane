package pginstancebackup

import (
	"context"
	"errors"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/instancestage"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// RequireRetiredManagedLogicalRestoreCandidate only checks absence after
// Managed dormant placement has been committed. It has no authority to open
// a database session or retire anything from a still-present private stage.
func (executor *RestoreExecutor) RequireRetiredManagedLogicalRestoreCandidate(ctx context.Context,
	request LogicalRestoreCandidateRequest, launch *agentpb.BackingChangeCandidateLaunch, launchRevision int64,
	replacement workexecution.Identity, stages *instancestage.Manager,
) error {
	if ctx == nil || executor == nil || stages == nil || request.Plan.Mode != backingchange.Managed {
		return invalidLogicalRestoreCandidate()
	}
	private, start, err := openLogicalRestoreCandidateReadback(ctx, request, launch, launchRevision, replacement, true)
	if err != nil {
		return err
	}
	for range 2 {
		stage, err := stages.OpenPostgresRestoreRecovery(ctx, private.Stage, start.StageDevice, start.StageInode)
		if err != nil {
			return err
		}
		if stage.Stage != nil {
			return errors.Join(invalidLogicalRestoreCandidate(), stage.Stage.Close())
		}
		if stage.Spec != private.Stage || stage.VolumePresent {
			return invalidLogicalRestoreCandidate()
		}
		name, err := executor.runtime.findContainer(ctx, logicalRestoreCandidateName(private))
		if err != nil {
			return err
		}
		absent, err := executor.runtime.writerAbsent(ctx, start.Launch.ContainerID)
		if err != nil {
			return err
		}
		if name != "" || !absent {
			return invalidLogicalRestoreCandidate()
		}
	}
	return ctx.Err()
}
