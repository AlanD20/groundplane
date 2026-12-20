package backingchange

import (
	"context"
	"strconv"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const postgresReplicationStandbyRecoveryObservationKind = "postgres-replication-standby-recovery-observation"

type postgresReplicationStandbyObservationBasis struct {
	ParentRevision int64               `json:"parent_revision"`
	SourceReceipt  workexecution.Input `json:"source_receipt"`
	Create         workexecution.Input `json:"create"`
	Created        workexecution.Input `json:"created,omitzero"`
	Launch         workexecution.Input `json:"launch,omitzero"`
	Startup        workexecution.Input `json:"startup,omitzero"`
}

type storedPostgresReplicationStandbyRecoveryObservation struct {
	Forward          AttemptRef                                           `json:"forward"`
	Actor            workexecution.Identity                               `json:"actor"`
	ExecutorRevision int64                                                `json:"executor_revision"`
	Basis            postgresReplicationStandbyObservationBasis           `json:"basis"`
	Observation      change.PostgresReplicationStandbyRecoveryObservation `json:"observation"`
	RecordedAt       time.Time                                            `json:"recorded_at"`
}

type PreparedInterruptedPostgresReplicationStandbyObservation struct {
	Change         workqueue.Change
	Observation    change.PostgresReplicationStandbyRecoveryObservation
	Evidence       workexecution.Input
	ReplayRevision int64
}

func postgresReplicationStandbyRecoveryObservationKey(workID string, actor workexecution.Identity) string {
	return StateKey(workID) + "/postgres-replication-standby-recovery-observation/" +
		actor.AgentID + "/" + strconv.FormatUint(actor.Generation, 10)
}

func (scope InterruptedPostgresReplicationStandby) recoveryObservationBasis() postgresReplicationStandbyObservationBasis {
	return postgresReplicationStandbyObservationBasis{
		ParentRevision: scope.VerifyCandidateRevision, SourceReceipt: scope.SourceReceiptEvidence,
		Create: scope.CreateEvidence, Created: scope.CreatedEvidence, Launch: scope.LaunchEvidence, Startup: scope.StartupEvidence,
	}
}

// PrepareInterruptedPostgresReplicationStandbyObservation records the exact
// replacement Agent's readback. The receipt grants no host effects and keeps
// Work, the private standby and the original source in custody.
func (repository *Repository) PrepareInterruptedPostgresReplicationStandbyObservation(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	actor workexecution.Identity,
	observed change.PostgresReplicationStandbyRecoveryObservation,
	at time.Time,
) (PreparedInterruptedPostgresReplicationStandbyObservation, error) {
	var zero PreparedInterruptedPostgresReplicationStandbyObservation
	scope, err := repository.ReadInterruptedPostgresReplicationStandby(ctx, ref, revision, actor, at)
	if err != nil {
		return zero, err
	}
	result := PreparedInterruptedPostgresReplicationStandbyObservation{
		Change: workqueue.Change{Conditions: scope.Conditions}, Observation: observed,
	}
	if scope.RecoveryObservationRevision > 0 {
		if !observed.Equal(scope.RecoveryObservation) {
			return zero, invalidPostgresReplicationInterruptedStandby()
		}
		result.Observation, result.Evidence, result.ReplayRevision =
			scope.RecoveryObservation, scope.RecoveryObservationEvidence, scope.RecoveryObservationRevision
		return result, nil
	}
	if scope.StandbyStopClaimed || scope.StandbyRemovalClaimed ||
		!matchesInterruptedPostgresReplicationStandbyObservation(scope, observed, at) ||
		len(scope.Conditions) > keyvalue.MaximumDirectPostgresRestoreOperationsPerArm {
		return zero, invalidPostgresReplicationInterruptedStandby()
	}
	raw, err := encode(
		postgresReplicationStandbyRecoveryObservationKind,
		storedPostgresReplicationStandbyRecoveryObservation{
			Forward: ref, Actor: actor, ExecutorRevision: scope.executorRevision, Basis: scope.recoveryObservationBasis(),
			Observation: observed, RecordedAt: at,
		},
	)
	if err != nil {
		return zero, err
	}
	result.Evidence = evidence(raw, scope.Cutover.Plan)
	result.Change.Mutations = []keyvalue.Mutation{{
		Type: keyvalue.MutationPut, Key: postgresReplicationStandbyRecoveryObservationKey(ref.WorkID, actor), Value: raw,
	}}
	return result, nil
}

func (repository *Repository) readInterruptedPostgresReplicationStandbyObservation(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	scope *InterruptedPostgresReplicationStandby,
	at time.Time,
) error {
	key := postgresReplicationStandbyRecoveryObservationKey(ref.WorkID, scope.Replacement)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return err
	}
	defer keyvalue.ClearValues(rows)
	guard := keyvalue.Condition{Key: key}
	if row := rows[0]; row != nil {
		saved, err := openInterruptedPostgresReplicationStandbyObservation(
			ref,
			revision,
			*scope,
			scope.Replacement,
			row,
			at,
		)
		if err != nil {
			return err
		}
		scope.RecoveryObservation, scope.RecoveryObservationRevision = saved.Observation, row.ModRevision
		scope.RecoveryObservationEvidence = evidence(row.Value, scope.Cutover.Plan)
		scope.recoveryObservationRecordedAt = saved.RecordedAt
		guard.ModRevision = row.ModRevision
	}
	scope.Conditions, err = joinPostgresReplicationStandbyConditions(scope.Conditions, []keyvalue.Condition{guard})
	return err
}

func openInterruptedPostgresReplicationStandbyObservation(
	ref AttemptRef,
	revision int64,
	scope InterruptedPostgresReplicationStandby,
	actor workexecution.Identity,
	row *keyvalue.KeyValue,
	at time.Time,
) (storedPostgresReplicationStandbyRecoveryObservation, error) {
	key := postgresReplicationStandbyRecoveryObservationKey(ref.WorkID, actor)
	saved, err := decode[storedPostgresReplicationStandbyRecoveryObservation](
		postgresReplicationStandbyRecoveryObservationKind,
		row,
		key,
		revision,
	)
	if err != nil || row.Version != 1 || saved.Forward != ref || saved.Actor != actor ||
		!validBridgeRetirementActor(ref.Executor, scope.Replacement, actor) ||
		saved.ExecutorRevision <= max(
			scope.Create.Revision,
			scope.CreatedRevision,
			scope.LaunchRevision,
			scope.StartupRevision,
		) ||
		!validPostgresReplicationSlotRetirementSession(
			scope.InterruptedPostgresReplicationSlot,
			actor,
			saved.ExecutorRevision,
			row.ModRevision,
		) ||
		saved.Basis != scope.recoveryObservationBasis() || saved.RecordedAt.After(at) ||
		!matchesInterruptedPostgresReplicationStandbyObservation(scope, saved.Observation, saved.RecordedAt) {
		return storedPostgresReplicationStandbyRecoveryObservation{}, invalidPostgresReplicationInterruptedStandby()
	}
	return saved, nil
}

func matchesInterruptedPostgresReplicationStandbyObservation(scope InterruptedPostgresReplicationStandby,
	observed change.PostgresReplicationStandbyRecoveryObservation, at time.Time,
) bool {
	if observed.Validate(
		scope.Forward,
		scope.Create,
		scope.Created,
		scope.CreatedRevision,
		scope.Launch,
		scope.LaunchRevision,
	) != nil ||
		!freshPostgresReplicationStandbyObservation(observed.ObservedAt, scope.Forward.Deadline, at) ||
		!observed.StartedAt.IsZero() && !observed.StartedAt.After(scope.LaunchRecordedAt) ||
		observed.ContainerID != "" && (observed.ContainerID == scope.Binding.Source.Target.ContainerID ||
			observed.ContainerID == scope.InterruptedPostgresReplicationSeed.Launch.HelperContainerID) ||
		observed.EndpointID != "" && observed.EndpointID == scope.Attached.SourceEndpointID {
		return false
	}
	if scope.StartupRevision == 0 || observed.State == change.PostgresReplicationStandbyAbsent {
		return true
	}
	if observed.State != change.PostgresReplicationStandbyRunning &&
		observed.State != change.PostgresReplicationStandbyExited {
		return false
	}
	return observed.StartedAt.Equal(scope.Startup.StartedAt) &&
		(observed.State != change.PostgresReplicationStandbyRunning || observed.EndpointID == scope.Startup.EndpointID)
}
