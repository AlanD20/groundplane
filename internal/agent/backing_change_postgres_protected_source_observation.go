package agent

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/internal/infra/docker/pginstancebackup"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func (workers *executionWorkers) observeInterruptedPostgresReplicationProtectedSource(
	ctx context.Context,
	session *backingChangeSession,
	slot composehelper.PostgresReplicationSlotInput,
	scope executionplan.PostgresReplicationBridgeRetirementScope,
) (backingchange.PostgresReplicationProtectedSourceRecoveryObservation, error) {
	var zero backingchange.PostgresReplicationProtectedSourceRecoveryObservation
	helperID, confirmSeed, err := workers.pinInterruptedPostgresProtectedSourceSeed(ctx, session, slot, scope)
	if err != nil {
		return zero, err
	}
	protected := scope.ProtectedSourceRecovery
	files, err := composehelper.InspectPostgresReplicationSourceFileCustodyFromManifest(
		ctx, session.rollback, slot, protected.Materials.SourceFiles, protected.Install, helperID, confirmSeed,
	)
	if err != nil {
		return zero, err
	}
	if err := confirmSeed(ctx); err != nil {
		return zero, err
	}
	if protected.SourceReceiptRevision > 0 && (files.State != backingchange.PostgresReplicationSourcePublished ||
		!files.InstalledAt.Equal(protected.SourceReceipt.InstalledAt)) {
		return zero, invalidInterruptedPostgresBridgeRetirement()
	}
	observed := backingchange.PostgresReplicationProtectedSourceRecoveryObservation{
		InstallRevision: protected.Install.Revision, Files: files, ObservedAt: time.Now().UTC(),
	}
	if err := observed.Validate(scope.Forward, protected.Install); err != nil {
		return zero, err
	}
	return observed, nil
}

func (workers *executionWorkers) pinInterruptedPostgresProtectedSourceSeed(
	ctx context.Context,
	session *backingChangeSession,
	slot composehelper.PostgresReplicationSlotInput,
	scope executionplan.PostgresReplicationBridgeRetirementScope,
) (string, func(context.Context) error, error) {
	protected, slotRecovery, seed := scope.ProtectedSourceRecovery, scope.SlotRecovery, scope.SeedRecovery
	if !workexecution.SameAssignment(slot.Attempt, scope.Forward) ||
		protected == nil || slotRecovery == nil || seed == nil || seed.SeedReceiptRevision <= seed.LaunchRevision ||
		protected.SeedReceipt.Validate(scope.Forward.ID, scope.Review.Source.Storage) != nil ||
		protected.SeedReceipt.Launch != seed.Launch || protected.SeedReceipt.LaunchRevision != seed.LaunchRevision {
		return "", nil, invalidInterruptedPostgresBridgeRetirement()
	}
	confirmClaim := func(ctx context.Context, forward workexecution.Attempt, actor workexecution.Identity) error {
		if !workexecution.SameAssignment(forward, scope.Forward) || actor != scope.Replacement ||
			actor != workers.identity {
			return invalidInterruptedPostgresBridgeRetirement()
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		return workers.ownership.Check()
	}
	stage, err := interruptedPostgresReplicationSeedStage(scope, session.volumeRoot)
	if err != nil {
		return "", nil, err
	}
	tools := scope.Review.SeedTools
	executor, err := pginstancebackup.New(session.rollback, tools)
	if err != nil {
		return "", nil, err
	}
	input := pginstancebackup.InterruptedPostgresReplicationSeedInput{
		Request: pginstancebackup.ReplicationSeedRequest{
			Attempt:             scope.Forward,
			Stage:               stage,
			Source:              scope.Review.Source,
			Tools:               tools,
			SlotReceipt:         slotRecovery.Receipt,
			SlotReceiptRevision: slotRecovery.ReceiptRevision,
			SlotReceiptEvidence: seed.Launch.SlotReceiptEvidence,
		},
		Admission: pginstancebackup.ReplicationSeedAdmission{
			Launch: seed.Launch, Revision: seed.LaunchRevision, RecordedAt: seed.LaunchRecordedAt, Replay: true,
		},
		Actor: scope.Replacement, ConfirmClaim: confirmClaim,
	}
	first, err := executor.ObserveInterruptedPostgresReplicationSeed(ctx, input)
	if err != nil {
		return "", nil, err
	}
	helperID := ""
	switch first.State {
	case backingchange.PostgresReplicationSeedAbsent:
	case backingchange.PostgresReplicationSeedExited:
		if first.ExitCode == nil || *first.ExitCode != 0 || !first.StartedAt.Equal(protected.SeedReceipt.StartedAt) ||
			first.FinishedAt.After(protected.SeedReceipt.ObservedAt) {
			return "", nil, invalidInterruptedPostgresBridgeRetirement()
		}
		helperID = seed.Launch.HelperContainerID
	default:
		return "", nil, invalidInterruptedPostgresBridgeRetirement()
	}
	confirmSeed := func(ctx context.Context) error {
		current, err := executor.ObserveInterruptedPostgresReplicationSeed(ctx, input)
		if err != nil {
			return err
		}
		current.ObservedAt = first.ObservedAt
		if !first.Equal(current) {
			return invalidInterruptedPostgresBridgeRetirement()
		}
		return nil
	}
	return helperID, confirmSeed, nil
}

func (workers *executionWorkers) undoInterruptedPostgresReplicationProtectedSourceFiles(
	ctx context.Context,
	session *backingChangeSession,
	slot composehelper.PostgresReplicationSlotInput,
	scope executionplan.PostgresReplicationBridgeRetirementScope,
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementScope,
) error {
	protected := scope.ProtectedSourceRecovery
	if protected == nil || protected.FileUndo == nil {
		return invalidInterruptedPostgresBridgeRetirement()
	}
	helperID, confirmSeed, err := workers.pinInterruptedPostgresProtectedSourceSeed(ctx, session, slot, scope)
	if err != nil {
		return err
	}
	request, err := executionplan.EncodePostgresReplicationProtectedSourceFileUndoRequest(wire, nil)
	if err != nil {
		return err
	}
	result, err := session.native.requestPostgresBridgeRetirement(ctx, request, scope.Replacement)
	if err != nil {
		return err
	}
	grant := result.ProtectedSourceFileUndoGrant
	if grant == nil || grant.ObservationRevision != protected.FileUndo.Revision ||
		grant.Observation != protected.FileUndo.Observation {
		return invalidInterruptedPostgresBridgeRetirement()
	}
	restored, err := composehelper.RestorePostgresReplicationSourceConfigFiles(
		ctx, session.rollback, slot, protected.Materials.SourceFiles, protected.Install, *grant, scope.Replacement,
		helperID, confirmSeed,
	)
	if err != nil {
		return err
	}
	if err := confirmSeed(ctx); err != nil {
		return err
	}
	report, err := executionplan.EncodePostgresReplicationProtectedSourceFileUndoRequest(wire, &restored)
	if err != nil {
		return err
	}
	result, err = session.native.requestPostgresBridgeRetirement(ctx, report, scope.Replacement)
	if err != nil {
		return err
	}
	if result.ProtectedSourceFilesRestored == nil || *result.ProtectedSourceFilesRestored != restored ||
		result.Revision <= restored.UndoRevision {
		return invalidInterruptedPostgresBridgeRetirement()
	}
	return nil
}
