package agentchannel

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/backup"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func sendInstanceRestoreWorkSecrets(ctx context.Context, stream agentpb.AgentChannel_ConnectServer,
	wire *agentpb.WorkAttemptIdentity, identity workexecution.Identity, delivery backup.InstanceRestoreSecretDelivery,
) error {
	defer delivery.Clear()
	if ctx == nil || stream == nil {
		return errs.New(errs.KindInternal, "Backing Service restore credential delivery is incomplete")
	}
	attempt, err := workexecution.DecodeAgentAttempt(wire, identity)
	if err != nil {
		return err
	}
	_, purposes, err := executionplan.OpenBackingInstanceRestoreSecretSource(
		attempt,
		delivery.Plan,
		delivery.Effect,
		delivery.Artifact,
	)
	if err != nil {
		return err
	}
	return sendValidatedBackupSecretSlots(ctx, stream, wire, 0, purposes, delivery.Slots,
		func(header *agentpb.BackupWorkSecretTransfer) error {
			_, err := executionplan.NewBackingInstanceRestoreSecretValidator(header, identity,
				delivery.Plan, delivery.Effect, delivery.Artifact)
			return err
		})
}
