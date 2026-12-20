package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const postgresInterruptedAdoptedObservationKind = "backing-instance-postgres-interrupted-adopted-observation"

func postgresInterruptedAdoptedObservationKey(ref AttemptRef) string {
	return StateKey(ref.WorkID) + "/interrupted-postgres-cleanup/" + ref.AttemptID + "/observed-adoption"
}

// InterruptedPostgresAdoptedObservation is a read-only inspection report for
// an already created, never-started candidate. PriorReference identifies the
// approved running original whose independent storage the Agent rechecked.
type InterruptedPostgresAdoptedObservation struct {
	ShutdownRevision        int64                                 `json:"shutdown_revision"`
	InspectionGrantRevision int64                                 `json:"inspection_grant_revision"`
	Dormant                 executionplan.DormantBackingCandidate `json:"dormant"`
	PriorReference          workexecution.Input                   `json:"prior_reference"`
	PriorData               change.PostgresStorageIdentity        `json:"prior_data"`
	ObservedAt              time.Time                             `json:"observed_at"`
}

type storedPostgresInterruptedAdoptedObservation struct {
	Attempt     AttemptRef                            `json:"attempt"`
	Observer    workexecution.Identity                `json:"observer"`
	Plan        workexecution.Input                   `json:"plan"`
	Observation InterruptedPostgresAdoptedObservation `json:"observation"`
	RecordedAt  time.Time                             `json:"recorded_at"`
}

type PreparedPostgresAdoptedObservation struct {
	Change         workqueue.Change
	ReplayRevision int64
}

// HasInterruptedPostgresAdoptedObservation distinguishes the two stopped
// branches. Present including corrupt evidence must select recovery, never a
// candidate-absence settlement. The caller must reuse the snapshot revision.
func (repository *Repository) HasInterruptedPostgresAdoptedObservation(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
) (bool, error) {
	if ref.validate() != nil || revision <= 0 {
		return false, conflict("PostgreSQL candidate observation requires its exact attempt and revision")
	}
	key := postgresInterruptedAdoptedObservationKey(ref)
	values, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return false, err
	}
	defer keyvalue.ClearValues(values)
	return values[0] != nil, nil
}

// PrepareInterruptedPostgresAdoptedObservation records observed adoption
// without writing a native VerifyCandidate receipt or granting FenceOriginal.
// Any competing ordinary stopped result and all cutover authorities are CAS
// fences. The caller authenticates the same replacement session.
func (repository *Repository) PrepareInterruptedPostgresAdoptedObservation(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	replacement workexecution.Identity,
	observed InterruptedPostgresAdoptedObservation,
	at time.Time,
) (PreparedPostgresAdoptedObservation, error) {
	var zero PreparedPostgresAdoptedObservation
	stopped, err := repository.prepareInterruptedPostgresStoppedCleanup(ctx, ref, revision, replacement, at, true)
	if err != nil {
		return zero, err
	}
	defer clearPreparedPostgresStoppedCleanup(stopped)
	if stopped.ReplayRevision <= 0 || !recordcodec.IsCanonicalUTC(observed.ObservedAt) ||
		observed.InspectionGrantRevision != stopped.ReplayRevision || observed.ShutdownRevision != stopped.ShutdownRevision ||
		observed.ObservedAt.Before(stopped.RecordedAt) || observed.ObservedAt.After(at) {
		return zero, conflict("PostgreSQL adoption observation differs from its fixed inspection authority")
	}
	if err := validateInterruptedPostgresAdoptedObservation(stopped, observed); err != nil {
		return zero, err
	}
	key := postgresInterruptedAdoptedObservationKey(ref)
	values, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(values)
	expected := storedPostgresInterruptedAdoptedObservation{
		Attempt:     ref,
		Observer:    replacement,
		Plan:        stopped.Forward.Input,
		Observation: observed,
		RecordedAt:  at.UTC(),
	}
	guard := keyvalue.Condition{Key: key}
	if row := values[0]; row != nil {
		saved, err := decode[storedPostgresInterruptedAdoptedObservation](
			postgresInterruptedAdoptedObservationKind,
			row,
			key,
			revision,
		)
		expected.RecordedAt = saved.RecordedAt
		if err != nil || row.Version != 1 || row.ModRevision <= stopped.ReplayRevision || saved != expected ||
			!recordcodec.IsCanonicalUTC(saved.RecordedAt) || saved.RecordedAt.Before(observed.ObservedAt) {
			return zero, conflict("PostgreSQL adoption observation differs from its immutable recovery proof")
		}
		guard.ModRevision = row.ModRevision
		return PreparedPostgresAdoptedObservation{ReplayRevision: row.ModRevision,
			Change: workqueue.Change{Conditions: append(stopped.Change.Conditions, guard)}}, nil
	}
	raw, err := encode(postgresInterruptedAdoptedObservationKind, expected)
	if err != nil {
		return zero, err
	}
	return PreparedPostgresAdoptedObservation{Change: workqueue.Change{
		Conditions: append(stopped.Change.Conditions, guard),
		Mutations:  []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: raw}},
	}}, nil
}

func validateInterruptedPostgresAdoptedObservation(stopped PreparedPostgresStoppedCleanup,
	observed InterruptedPostgresAdoptedObservation,
) error {
	plan := stopped.Plan
	dormant := observed.Dormant
	if plan.PriorRuntime == nil || observed.PriorReference != *plan.PriorRuntime || !observed.PriorData.Valid() ||
		observed.PriorData == (change.PostgresStorageIdentity{Device: dormant.DataDevice, Inode: dormant.DataInode}) ||
		dormant.DataVolumeID == plan.PriorVolume || stopped.Launch.GetPostgres() == nil {
		return conflict("PostgreSQL adoption recovery requires separately proven unchanged serving predecessor storage")
	}
	runtime, err := executionplan.OpenBackingInstanceRuntime(stopped.RuntimeInput, plan)
	if err != nil {
		return err
	}
	prior, err := executionplan.OpenBackingInstancePriorForRuntime(stopped.PriorRuntime, stopped.PriorAbsence, plan,
		stopped.Forward.Executor.HostID, runtime.GetCompose())
	if err != nil || prior.Runtime == nil || prior.Runtime.Target.Engine != change.Postgres ||
		prior.Runtime.Target.ContainerID == dormant.ContainerID || observed.ObservedAt.Before(prior.Runtime.Target.StartedAt) {
		return conflict("PostgreSQL adoption observation differs from its reviewed predecessor")
	}
	launch := stopped.Launch.GetPostgres()
	_, err = executionplan.ValidateDormantPostgresCandidate(
		dormant,
		plan,
		runtime,
		executionplan.PostgresRecoveryObservation{
			ContainerID: stopped.Launch.GetContainerId(), PayloadDevice: launch.GetPayloadDevice(), DataInode: launch.GetDataInode(),
		},
	)
	return err
}

func clearPreparedPostgresStoppedCleanup(grant PreparedPostgresStoppedCleanup) {
	clear(grant.RestoreArtifact)
	clear(grant.RuntimeInput)
	clear(grant.PriorRuntime)
	clear(grant.PriorAbsence)
	keyvalue.ClearMutationValues(grant.Change.Mutations)
}
