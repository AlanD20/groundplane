package agent

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func (workers *executionWorkers) continueInterruptedPostgresReplicationProtectedSourceFiles(
	ctx context.Context,
	session *backingChangeSession,
	slot composehelper.PostgresReplicationSlotInput,
	scope executionplan.PostgresReplicationBridgeRetirementScope,
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementScope,
) error {
	protected := scope.ProtectedSourceRecovery
	if protected == nil || protected.FileUndo == nil || protected.FileUndo.Continuation == nil {
		return invalidInterruptedPostgresBridgeRetirement()
	}
	continuation := protected.FileUndo.Continuation
	helperID, confirmSeed, err := workers.pinInterruptedPostgresProtectedSourceSeed(ctx, session, slot, scope)
	if err != nil {
		return err
	}
	if continuation.Observation == nil {
		observed, err := composehelper.InspectInterruptedPostgresReplicationSourceFileUndo(
			ctx, session.rollback, slot, protected.Materials.SourceFiles, protected.Install,
			continuation.Grant, continuation.Previous, scope.Replacement, helperID, confirmSeed,
		)
		if err != nil {
			return err
		}
		if err := confirmSeed(ctx); err != nil {
			return err
		}
		report, err := executionplan.EncodePostgresReplicationProtectedSourceUndoContinuationRequest(
			wire,
			&observed,
			nil,
		)
		if err != nil {
			return err
		}
		result, err := session.native.requestPostgresBridgeRetirement(ctx, report, scope.Replacement)
		if err != nil {
			return err
		}
		parentRevision := continuation.Grant.Revision
		if continuation.Previous != nil {
			parentRevision = continuation.Previous.Revision
		}
		if result.ProtectedSourceUndoObservation == nil || *result.ProtectedSourceUndoObservation != observed ||
			result.Revision <= parentRevision {
			return invalidInterruptedPostgresBridgeRetirement()
		}
		return nil
	}
	request, err := executionplan.EncodePostgresReplicationProtectedSourceUndoContinuationRequest(wire, nil, nil)
	if err != nil {
		return err
	}
	result, err := session.native.requestPostgresBridgeRetirement(ctx, request, scope.Replacement)
	if err != nil {
		return err
	}
	grant := result.ProtectedSourceUndoContinuationGrant
	if grant == nil || grant.ObservationRevision != continuation.ObservationRevision ||
		grant.Observation != *continuation.Observation {
		return invalidInterruptedPostgresBridgeRetirement()
	}
	restored, err := composehelper.ContinuePostgresReplicationSourceFileUndo(
		ctx, session.rollback, slot, protected.Materials.SourceFiles, protected.Install,
		continuation.Grant, *grant, scope.Replacement, helperID, confirmSeed,
	)
	if err != nil {
		return err
	}
	if restored.UndoRevision != continuation.Grant.Revision || restored.ContinuationRevision != grant.Revision {
		return invalidInterruptedPostgresBridgeRetirement()
	}
	if err := confirmSeed(ctx); err != nil {
		return err
	}
	report, err := executionplan.EncodePostgresReplicationProtectedSourceUndoContinuationRequest(wire, nil, &restored)
	if err != nil {
		return err
	}
	result, err = session.native.requestPostgresBridgeRetirement(ctx, report, scope.Replacement)
	if err != nil {
		return err
	}
	if result.ProtectedSourceFilesRestored == nil || *result.ProtectedSourceFilesRestored != restored ||
		result.Revision <= restored.ContinuationRevision {
		return invalidInterruptedPostgresBridgeRetirement()
	}
	return nil
}
