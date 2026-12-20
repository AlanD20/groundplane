package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/postgrescandidateaccess"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupplanning"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

type InterruptedPostgresReplicationVerifyServing struct {
	Endpoint            InterruptedPostgresReplicationServingEndpoint
	Forward             workexecution.Attempt
	GrantRevision       int64
	GrantRecordedAt     time.Time
	Candidate           executionplan.StartedBackingPostgresCandidate
	Replacement         postgrescandidateaccess.ServingReplacement
	AccessProbeRequired bool
	Conditions          []keyvalue.Condition
}

type interruptedReplicationServingBasis struct {
	InterruptedPostgresReplicationVerifyServing
	loaded        snapshot
	cutover       change.Cutover
	consumers     []backupplanning.InstanceRestoreConsumer
	proofRevision int64
}

func (repository *Repository) readInterruptedReplicationServingBasis(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	actor workexecution.Identity,
	at time.Time,
) (interruptedReplicationServingBasis, error) {
	var zero interruptedReplicationServingBasis
	interrupted, err := repository.ReadPostgresReplicationInterruption(ctx, ref, revision, actor, at)
	if err != nil {
		return zero, err
	}
	if interrupted.Phase != PostgresReplicationInterruptedVerifyServing || at.Before(interrupted.Forward.Deadline) {
		return zero, invalidPostgresReplicationServingEndpoint()
	}
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	endpoint, err := repository.ReadInterruptedPostgresReplicationServingEndpoint(ctx, ref, revision, actor, at)
	if err != nil {
		return zero, err
	}
	checkpoint, next := loaded.view.Checkpoint, loaded.state.Cutover
	if len(next.Receipts) != 5 || next.Receipts[4] != endpoint.Switch || checkpoint.Record == nil ||
		checkpoint.Revision != loaded.stateRevision || endpoint.SwitchRevision <= endpoint.Endpoint.Activation.ReplayRevision ||
		loaded.view.Work.Item.Item.Phase != workexecution.Running {
		return zero, invalidPostgresReplicationServingEndpoint()
	}
	grantRevision := interrupted.GrantRevision
	var grantedAt time.Time
	if grantRevision == 0 {
		if next.Pending != nil || checkpoint.Record.Sequence != 10 || checkpoint.Revision != endpoint.SwitchRevision {
			return zero, invalidPostgresReplicationServingEndpoint()
		}
		next, err = next.Begin(loaded.state.Plan)
		if err != nil {
			return zero, err
		}
	} else {
		if checkpoint.Record.Sequence != 11 || checkpoint.Revision != grantRevision || grantRevision <= endpoint.SwitchRevision {
			return zero, invalidPostgresReplicationServingEndpoint()
		}
		grantedAt = checkpoint.Record.RecordedAt
	}
	candidate := endpoint.Endpoint.Activation.startedCandidate()
	generation, err := candidate.Prepared.Generation()
	if err != nil || next.Pending == nil || next.Pending.Step != change.VerifyServing || next.Pending.Sequence != 6 ||
		next.Pending.After != endpoint.Switch.Proof || next.Pending.Target != generation || endpoint.Switch.Observed != generation {
		return zero, invalidPostgresReplicationServingEndpoint()
	}
	consumers, closure, err := repository.readPostgresReplicationConsumerAccess(ctx, ref, revision, loaded)
	if err != nil {
		return zero, err
	}
	native, proof, err := repository.interruptedReplicationServingNativeGuards(
		ctx,
		ref,
		loaded,
		grantRevision,
		*next.Pending,
		consumers,
	)
	if err != nil {
		return zero, err
	}
	locks, publication, err := repository.readLocks(ctx, loaded)
	if err != nil {
		return zero, err
	}
	reservations, err := repository.readReservations(ctx, loaded, publication)
	if err != nil {
		return zero, err
	}
	bridge, err := repository.preparePostgresReplicationReviewedBridgeRelease(ctx, loaded)
	if err != nil {
		return zero, err
	}
	keyvalue.ClearMutationValues(bridge.Mutations)
	guards, err := joinPostgresCredentialReadConditionsWithin(
		keyvalue.MaximumDirectPostgresRestoreOperationsPerArm,
		endpoint.Conditions,
		interrupted.Conditions,
		native,
		locks,
		reservations,
		bridge.Conditions,
		[]keyvalue.Condition{closure},
	)
	if err != nil {
		return zero, err
	}
	result := InterruptedPostgresReplicationVerifyServing{
		Endpoint: endpoint, Forward: interrupted.Forward, GrantRevision: grantRevision,
		GrantRecordedAt: grantedAt, Candidate: candidate, Conditions: guards,
	}
	return interruptedReplicationServingBasis{InterruptedPostgresReplicationVerifyServing: result,
		loaded: loaded, cutover: next, consumers: consumers, proofRevision: proof}, nil
}

func (repository *Repository) interruptedReplicationServingNativeGuards(ctx context.Context, ref AttemptRef,
	loaded snapshot, grantRevision int64, effect change.Effect, consumers []backupplanning.InstanceRestoreConsumer,
) ([]keyvalue.Condition, int64, error) {
	revision := loaded.view.Work.ReadRevision
	grantKey, proofKey := GrantKey(ref.WorkID, 6), postgresServingAccessProofKey(ref.WorkID)
	hostFence := workqueue.HostForwardFenceKey(ref.Executor.HostID)
	rows, err := repository.readExact(ctx, revision, grantKey, proofKey, hostFence)
	if err != nil {
		return nil, 0, err
	}
	defer keyvalue.ClearValues(rows)
	proof := rollbackOptionalRevision(rows[1])
	if !keyvalue.ConditionMatchesRead(keyvalue.Condition{Key: grantKey, ModRevision: grantRevision}, rows[0]) ||
		(proof != 0 && (grantRevision <= 0 || proof <= grantRevision || len(consumers) == 0)) ||
		rows[2] != nil || loaded.view.Work.Task.Task.Stop != nil || loaded.view.Work.Item.Item.ForwardRevoked {
		return nil, 0, invalidPostgresReplicationServingEndpoint()
	}
	if grantRevision > 0 {
		grant, err := decode[storedGrant](grantKind, rows[0], grantKey, revision)
		if err != nil || rows[0].Version != 1 || grant != (storedGrant{Attempt: ref, Effect: effect}) {
			return nil, 0, invalidPostgresReplicationServingEndpoint()
		}
	}
	guards := []keyvalue.Condition{
		{Key: grantKey, ModRevision: grantRevision},
		{Key: proofKey, ModRevision: proof},
		{Key: hostFence},
	}
	guards, err = repository.requirePostgresReplicationProtectedSetupAbsenceWithin(ctx, revision,
		keyvalue.MaximumDirectPostgresRestoreOperationsPerArm, guards, ReceiptKey(ref.WorkID, 6),
		postgresReplicationVerifiedServingKey(ref.WorkID), postgresReplicationServingRecoveryKey(ref.WorkID),
		postgresReplicationOriginalRetirementKey(ref.WorkID), postgresReplicationOriginalRetiredKey(ref.WorkID),
		postgresReplicationReplacementRestartKey(ref.WorkID), postgresReplicationReplacementRestartedKey(ref.WorkID),
		postgresReplicationPublicationKey(ref.WorkID), managedPostgresRestartActionKey(ref.WorkID))
	return guards, proof, err
}
