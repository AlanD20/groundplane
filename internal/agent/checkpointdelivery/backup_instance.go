package checkpointdelivery

import (
	"context"

	"github.com/AlanD20/groundplane/proto/agentpb"
)

func (source *BackupSource) InstanceContainerObserved(
	ctx context.Context,
	value *agentpb.BackupInstanceContainerObserved,
) error {
	return source.publish(ctx, &agentpb.BackupWorkCheckpointRequest{
		Checkpoint: &agentpb.BackupWorkCheckpointRequest_InstanceContainerObserved{InstanceContainerObserved: value},
	})
}

func (source *BackupSource) InstanceCaptureStart(ctx context.Context, value *agentpb.BackupInstanceCaptureStart) error {
	return source.publish(ctx, &agentpb.BackupWorkCheckpointRequest{
		Checkpoint: &agentpb.BackupWorkCheckpointRequest_InstanceCaptureStart{InstanceCaptureStart: value},
	})
}
