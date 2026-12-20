package agent

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func (workers *executionWorkers) observeInterruptedPostgresReplicationWAL(
	ctx context.Context,
	session *backingChangeSession,
	slot composehelper.PostgresReplicationSlotInput,
	wal executionplan.PostgresReplicationWALRecovery,
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementScope,
	actor workexecution.Identity,
) error {
	if actor != workers.identity {
		return invalidInterruptedPostgresBridgeRetirement()
	}
	confirmClaim := func(ctx context.Context) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		return workers.ownership.Check()
	}
	if wal.UndoObservationRevision != 0 {
		return undoInterruptedPostgresReplicationWAL(ctx, session, slot, wal, wire, actor, confirmClaim)
	}
	observed, err := composehelper.ObserveInterruptedPostgresReplicationWAL(
		ctx,
		session.rollback,
		slot,
		wal.Grant,
		confirmClaim,
	)
	if err != nil {
		return err
	}
	request, err := executionplan.EncodePostgresReplicationWALRecoveryRequest(wire, observed)
	if err != nil {
		return err
	}
	result, err := session.native.requestPostgresBridgeRetirement(ctx, request, actor)
	if err != nil {
		return err
	}
	if result.WALObservation == nil || *result.WALObservation != observed ||
		result.Revision <= wal.ObservationParentRevision() {
		return invalidInterruptedPostgresBridgeRetirement()
	}
	return nil
}

func undoInterruptedPostgresReplicationWAL(ctx context.Context, session *backingChangeSession,
	slot composehelper.PostgresReplicationSlotInput, wal executionplan.PostgresReplicationWALRecovery,
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementScope, actor workexecution.Identity,
	confirmClaim func(context.Context) error,
) error {
	request, err := executionplan.EncodePostgresReplicationWALUndoRequest(wire, nil)
	if err != nil {
		return err
	}
	result, err := session.native.requestPostgresBridgeRetirement(ctx, request, actor)
	if err != nil {
		return err
	}
	grant := result.WALUndoGrant
	if grant == nil {
		return invalidInterruptedPostgresBridgeRetirement()
	}
	restored, err := composehelper.UndoInterruptedPostgresReplicationWAL(
		ctx,
		session.rollback,
		slot,
		wal.Grant,
		*grant,
		actor,
		confirmClaim,
	)
	if err != nil {
		return err
	}
	report, err := executionplan.EncodePostgresReplicationWALUndoRequest(wire, &restored)
	if err != nil {
		return err
	}
	result, err = session.native.requestPostgresBridgeRetirement(ctx, report, actor)
	if err != nil {
		return err
	}
	if result.WALRestored == nil || *result.WALRestored != restored || result.Revision <= restored.UndoRevision {
		return invalidInterruptedPostgresBridgeRetirement()
	}
	return nil
}
