package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/postgrescandidateaccess"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

// PrepareInterruptedPostgresStoppedResult settles exactly the stopped helper
// after an authenticated replacement confirms local destination absence and
// retirement. Until its receipt commits, locks and the source index remain.
func (repository *Repository) PrepareInterruptedPostgresStoppedResult(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	replacement workexecution.Identity,
	readback executionplan.InterruptedPostgresStoppedReadback,
	at time.Time,
) (PreparedPostgresCandidateCleanupResult, error) {
	var zero PreparedPostgresCandidateCleanupResult
	if !readback.AdoptionDestinationAbsent || readback.ShutdownRevision <= 0 {
		return zero, conflict("PostgreSQL stopped cleanup requires verified absence of the adoption destination")
	}
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	view := loaded.view
	if view.Attempt.Attempt.FinishedAt != nil {
		saved, guards, err := repository.readPostgresCandidateCleanupResult(
			ctx,
			view.Work,
			loaded.state,
			loaded.stateRevision,
			ref,
		)
		if err != nil || saved.Replacement != replacement ||
			saved.Readback != readback.InterruptedPostgresCandidateReadback ||
			saved.ShutdownRevision != readback.ShutdownRevision ||
			saved.TransferRevision != readback.TransferRevision ||
			saved.RetirementRevision != readback.RetirementRevision ||
			saved.PlacementRevision != readback.PlacementRevision ||
			!saved.AdoptionDestinationAbsent {
			return zero, conflict("PostgreSQL stopped cleanup replay differs from its settled observation")
		}
		return PreparedPostgresCandidateCleanupResult{
			Change:         workqueue.Change{Conditions: append(loaded.guards(ref), guards...)},
			ReplayRevision: view.Attempt.Revision,
		}, nil
	}
	prepared, err := repository.PrepareInterruptedPostgresStoppedCleanup(ctx, ref, revision, replacement, at)
	if err != nil {
		return zero, err
	}
	grant := prepared.PreparedPostgresCandidateCleanup
	defer clear(grant.RestoreArtifact)
	defer clear(grant.RuntimeInput)
	defer clear(prepared.PriorRuntime)
	defer clear(prepared.PriorAbsence)
	defer keyvalue.ClearMutationValues(grant.Change.Mutations)
	observed := readback.InterruptedPostgresCandidateReadback
	if grant.ReplayRevision <= 0 || readback.ShutdownRevision != prepared.ShutdownRevision ||
		readback.TransferRevision != prepared.TransferRevision ||
		readback.RetirementRevision != prepared.RetirementRevision ||
		readback.PlacementRevision != prepared.PlacementRevision ||
		prepared.PlacementRevision != 0 &&
			prepared.RetirementRevision <= max(prepared.PlacementRevision, prepared.DormantRevision) ||
		prepared.RetirementRevision != 0 && observed.ObservedAt.Before(prepared.retirement.Record.AdmittedAt) ||
		!matchesPostgresCandidateCleanupReadback(observed, ref, grant.Plan, grant.CandidateGrantRevision,
			grant.ReplayRevision, grant.Launch.GetContainerId()) ||
		observed.ObservedAt.Before(grant.RecordedAt) ||
		observed.ObservedAt.After(at) {
		return zero, conflict("PostgreSQL stopped cleanup observation differs from its committed grant and shutdown")
	}
	completion, err := repository.work.ReadBackingCandidateCleanupAt(ctx, view, grant.CandidateGrantRevision)
	if err != nil {
		return zero, err
	}
	locks, err := repository.prepareLockRelease(ctx, loaded, nil, ref)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearMutationValues(locks.Mutations)
	outcome := workexecution.Failed
	if view.Work.Task.Task.Stop != nil {
		outcome = view.Work.Task.Task.Stop.Outcome
	} else if view.Work.Item.Item.ForwardRevoked {
		outcome = workexecution.Superseded
	}
	return preparePostgresCandidateCleanupCompletion(completion, grant, locks, storedPostgresInterruptedCleanupResult{
		Attempt: ref, Replacement: replacement, Plan: grant.Forward.Input, Readback: observed, Outcome: outcome,
		RecordedAt: at.UTC(), ShutdownRevision: prepared.ShutdownRevision, TransferRevision: prepared.TransferRevision,
		RetirementRevision: prepared.RetirementRevision, PlacementRevision: prepared.PlacementRevision, AdoptionDestinationAbsent: true,
	})
}

func (repository *Repository) readPostgresTerminalCleanupGrant(
	ctx context.Context,
	result storedPostgresInterruptedCleanupResult,
	value *keyvalue.KeyValue,
	key string,
	revision int64,
	endpointInput workexecution.Input,
	managed *managedStoppedPlacementAuthority,
) (storedPostgresInterruptedCleanupGrant, []keyvalue.Condition, error) {
	if result.Adopted != nil {
		return repository.readPostgresTerminalRecoveredAdoption(ctx, result, value, key, revision)
	}
	if !result.AdoptionDestinationAbsent {
		grant, err := decode[storedPostgresInterruptedCleanupGrant](
			postgresInterruptedCleanupGrantKind,
			value,
			key,
			revision,
		)
		return grant, nil, err
	}
	var zero storedPostgresInterruptedCleanupGrant
	stopped, err := decode[storedPostgresInterruptedStoppedCleanupGrant](
		postgresInterruptedStoppedCleanupGrantKind,
		value,
		key,
		revision,
	)
	if err != nil || stopped.ManagedEndpointInput != endpointInput {
		return zero, nil, conflict("PostgreSQL stopped cleanup history differs from its sealed endpoint")
	}
	guards, err := repository.readPostgresTerminalStoppedCheckpoint(
		ctx,
		result,
		stopped,
		value.ModRevision,
		revision,
		managed,
	)
	return stopped.storedPostgresInterruptedCleanupGrant, guards, err
}

func (repository *Repository) readPostgresTerminalStoppedCheckpoint(
	ctx context.Context,
	result storedPostgresInterruptedCleanupResult,
	stopped storedPostgresInterruptedStoppedCleanupGrant,
	inspectedRevision, revision int64,
	managed *managedStoppedPlacementAuthority,
) ([]keyvalue.Condition, error) {
	grant := stopped.storedPostgresInterruptedCleanupGrant
	if stopped.ShutdownRevision != result.ShutdownRevision || stopped.TransferRevision != result.TransferRevision ||
		stopped.PlacementRevision != result.PlacementRevision ||
		stopped.PlacementRevision != 0 && (managed == nil || stopped.PlacementRevision <= stopped.TransferRevision ||
			stopped.PlacementRevision >= inspectedRevision || result.RetirementRevision <= stopped.PlacementRevision) ||
		stopped.DormantRevision != 0 && (managed == nil || managed.plan.PriorAbsence == nil ||
			stopped.PlacementRevision == 0 || stopped.DormantRevision <= stopped.PlacementRevision ||
			stopped.DormantRevision >= inspectedRevision || result.RetirementRevision <= stopped.DormantRevision) ||
		(stopped.TransferRevision == 0) != stopped.TransferDeadline.IsZero() ||
		stopped.TransferRevision != 0 && (managed == nil || !recordcodec.IsCanonicalUTC(stopped.TransferDeadline) ||
			stopped.TransferRevision <= stopped.ShutdownRevision || stopped.TransferRevision >= inspectedRevision) ||
		stopped.LaunchRevision <= stopped.CandidateGrantRevision ||
		stopped.RecoveryRevision <= stopped.LaunchRevision || stopped.AccessRevision <= stopped.RecoveryRevision ||
		stopped.ShutdownRevision <= stopped.AccessRevision || stopped.ShutdownRevision >= inspectedRevision {
		return nil, conflict("PostgreSQL stopped cleanup lost the private shutdown revision chain")
	}
	workID := result.Attempt.WorkID
	launch := CandidateLaunchKey(workID)
	recoveryKey, accessKey, shutdownKey := launch+"/postgres-recovery", postgresAccessProofKey(
		workID,
	), launch+"/postgres-shutdown"
	dormantKey := postgresDormantKey(workID)
	records, err := repository.readExact(ctx, revision, recoveryKey, accessKey, shutdownKey, dormantKey)
	if err != nil {
		return nil, err
	}
	defer keyvalue.ClearValues(records)
	recovery, err := readCandidateCheckpoint[executionplan.PostgresRecoveryObservation](
		records[0],
		recoveryKey,
		stopped.LaunchRevision,
		revision,
	)
	if err != nil || records[0].ModRevision != stopped.RecoveryRevision {
		return nil, conflict("PostgreSQL stopped cleanup lost the original private recovery")
	}
	access, err := readCandidateCheckpoint[postgrescandidateaccess.Proof](
		records[1],
		accessKey,
		stopped.RecoveryRevision,
		revision,
	)
	if err != nil || records[1].ModRevision != stopped.AccessRevision ||
		access.Scope.ContainerID != recovery.ContainerID ||
		access.Scope.ContainerStartedAtUnixNano != recovery.StartedAt.UnixNano() ||
		access.Scope.GrantRevision != stopped.CandidateGrantRevision ||
		access.Scope.Plan != stopped.Plan ||
		access.Scope.AttemptID != result.Attempt.AttemptID {
		return nil, conflict("PostgreSQL stopped cleanup lost the scoped private access proof")
	}
	shutdown, err := readCandidateCheckpoint[executionplan.PostgresShutdownObservation](
		records[2],
		shutdownKey,
		stopped.AccessRevision,
		revision,
	)
	if err != nil || records[2].ModRevision != stopped.ShutdownRevision ||
		shutdown.ContainerID != recovery.ContainerID ||
		shutdown.ContainerID != result.Readback.RetainedContainerID ||
		!shutdown.StartedAt.Equal(recovery.StartedAt) ||
		!shutdown.FinishedAt.After(recovery.StartedAt) ||
		shutdown.FinishedAt.After(grant.RecordedAt) {
		return nil, conflict("PostgreSQL stopped cleanup history differs from the original clean stop")
	}
	if (records[3] == nil) != (stopped.DormantRevision == 0) {
		return nil, conflict("PostgreSQL stopped cleanup history lost the recorded dormant placement")
	}
	if stopped.DormantRevision != 0 {
		dormant, err := readCandidateCheckpoint[executionplan.DormantBackingCandidate](
			records[3],
			dormantKey,
			stopped.PlacementRevision,
			revision,
		)
		if err != nil || records[3].ModRevision != stopped.DormantRevision ||
			dormant.Input != managed.plan.CandidateInput ||
			dormant.ContainerID == recovery.ContainerID ||
			dormant.ContainerID == managed.endpoint.Proxy.ContainerID ||
			dormant.DataVolumeID != managed.plan.CandidateVolume ||
			dormant.DataDevice != recovery.PayloadDevice ||
			dormant.DataInode != recovery.DataInode {
			return nil, conflict("PostgreSQL stopped cleanup history differs from the recorded dormant placement")
		}
		if _, err := dormant.Generation(); err != nil {
			return nil, err
		}
	}
	guards := []keyvalue.Condition{{Key: recoveryKey, ModRevision: stopped.RecoveryRevision},
		{
			Key:         accessKey,
			ModRevision: stopped.AccessRevision,
		}, {Key: shutdownKey, ModRevision: stopped.ShutdownRevision},
		{Key: dormantKey, ModRevision: stopped.DormantRevision}}
	if managed != nil {
		transfer, transferAt, err := repository.readManagedPostgresStoppedTransfer(
			ctx,
			revision,
			stopped,
			managed.effect,
			recovery,
			shutdown,
			stopped.TransferDeadline,
		)
		if err != nil || transfer.ModRevision != stopped.TransferRevision {
			return nil, conflict("Managed PostgreSQL stopped cleanup history has a different transfer admission")
		}
		storage := change.PostgresStorageIdentity{Device: recovery.PayloadDevice, Inode: recovery.DataInode}
		placement, _, err := repository.readManagedPostgresStoppedPlacement(ctx, revision, stopped, *managed, storage,
			shutdown.FinishedAt, transferAt)
		if err != nil || placement.ModRevision != stopped.PlacementRevision {
			return nil, conflict("Managed PostgreSQL stopped cleanup history has a different placement admission")
		}
		guards = append(guards, transfer, placement)
		custody, err := repository.readManagedStoppedStorageRetirement(ctx, revision, stopped, inspectedRevision,
			storage, result.RecordedAt)
		if err != nil || custody.Revision != result.RetirementRevision ||
			custody.Revision != 0 && result.Readback.ObservedAt.Before(custody.Record.AdmittedAt) {
			return nil, invalidManagedStoppedStorageRetirement()
		}
		guards = append(guards, custody.Conditions...)
	}
	return guards, nil
}
