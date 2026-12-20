package backingchange

import (
	"bytes"
	"context"
	"encoding/json"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

const maximumCandidateCheckpointBytes = 1024

type PreparedCandidateCheckpoint[T comparable] struct {
	Change         workqueue.Change
	Observation    *T
	ReplayRevision int64
}

// PreparePostgresRecovery records the isolated generation before storage
// adoption. A nil observation looks up the checkpoint before resuming the
// isolated engine; an existing record can never be replaced.
func (repository *Repository) PreparePostgresRecovery(ctx context.Context, ref AttemptRef, revision int64,
	request *agentpb.BackingChangeLaunchRequest, observed *executionplan.PostgresRecoveryObservation, at time.Time,
) (PreparedCandidateCheckpoint[executionplan.PostgresRecoveryObservation], error) {
	var zero PreparedCandidateCheckpoint[executionplan.PostgresRecoveryObservation]
	if !request.GetLookup() {
		return zero, conflict("postgres recovery requires a lookup of the recorded launch")
	}
	launch, err := repository.PrepareCandidateLaunch(ctx, ref, revision, request, at)
	if err != nil {
		return zero, err
	}
	if (launch.Launch.GetPostgres() == nil && launch.Launch.GetPostgresLogical() == nil) || launch.LaunchRevision <= 0 {
		return zero, conflict("postgres recovery requires a durable candidate launch")
	}
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	inputs, _, err := repository.readInstanceGrantInputs(ctx, ref, revision, loaded, 1)
	if err != nil {
		return zero, err
	}
	defer clearInterruptedPostgresServingInputs(inputs)
	artifact, err := executionplan.OpenBackupInstanceRestoreArtifact(
		inputs.Artifact,
		*loaded.state.Plan.RestoreArtifact,
	)
	if err != nil {
		return zero, err
	}
	runtime, err := repository.openPostgresRecoveryRuntime(ctx, ref, revision, loaded, inputs)
	if err != nil {
		return zero, err
	}
	validate := func(observation executionplan.PostgresRecoveryObservation) error {
		if loaded.state.Plan.Operation == change.ReplaceWithDatabase {
			return executionplan.ValidatePostgresLogicalRecoveryObservation(
				observation,
				launch.Launch,
				loaded.view.Attempt.Attempt,
				runtime,
				at,
			)
		}
		return executionplan.ValidatePostgresRecoveryObservation(observation, launch.Launch,
			loaded.view.Attempt.Attempt, artifact.GetArchive(), runtime, at)
	}
	if observed != nil {
		canonical := *observed
		canonical.StartedAt = canonical.StartedAt.UTC()
		observed = &canonical
	}
	return prepareCandidateCheckpoint(
		ctx,
		repository,
		launch.Change,
		CandidateLaunchKey(ref.WorkID)+"/postgres-recovery",
		revision,
		launch.LaunchRevision,
		observed,
		validate,
	)
}

func (repository *Repository) openPostgresRecoveryRuntime(ctx context.Context, ref AttemptRef, revision int64,
	loaded snapshot, inputs InstanceInputs,
) (*agentpb.BackingInstanceRuntime, error) {
	if loaded.state.Plan.Mode == change.Managed {
		authority, approved, _, err := repository.loadManagedEndpointAuthority(ctx, ref, revision, loaded)
		if err != nil {
			return nil, err
		}
		return executionplan.OpenManagedPostgresPreparation(
			loaded.state.Plan,
			authority,
			approved,
			ref.Executor.HostID,
			inputs.Runtime,
		)
	}
	return executionplan.OpenBackingInstanceRuntime(inputs.Runtime, loaded.state.Plan)
}

// PreparePostgresShutdown requires verified recovery before authorizing an
// immutable clean stop checkpoint. The Agent may move the data only after the
// stop checkpoint is committed, so a replay can adopt the same existing inode.
func (repository *Repository) PreparePostgresShutdown(ctx context.Context, ref AttemptRef, revision int64,
	request *agentpb.BackingChangeLaunchRequest, observed *executionplan.PostgresShutdownObservation, at time.Time,
) (PreparedCandidateCheckpoint[executionplan.PostgresShutdownObservation], error) {
	var zero PreparedCandidateCheckpoint[executionplan.PostgresShutdownObservation]
	recovery, err := repository.PreparePostgresRecovery(ctx, ref, revision, request, nil, at)
	if err != nil {
		return zero, err
	}
	return repository.preparePostgresShutdownWithAccess(ctx, ref, revision, request, observed, recovery, at)
}

func (repository *Repository) preparePostgresShutdownWithAccess(ctx context.Context, ref AttemptRef, revision int64,
	request *agentpb.BackingChangeLaunchRequest, observed *executionplan.PostgresShutdownObservation,
	recovery PreparedCandidateCheckpoint[executionplan.PostgresRecoveryObservation], at time.Time,
) (PreparedCandidateCheckpoint[executionplan.PostgresShutdownObservation], error) {
	var zero PreparedCandidateCheckpoint[executionplan.PostgresShutdownObservation]
	guard, err := repository.requirePostgresCandidateAccessProof(ctx, ref, revision, request, recovery)
	if err != nil {
		return zero, err
	}
	shutdown, err := repository.preparePostgresShutdownAfterRecovery(ctx, ref, revision, observed, recovery, at)
	if err != nil {
		return zero, err
	}
	if shutdown.ReplayRevision != 0 && shutdown.ReplayRevision <= guard.ModRevision {
		return zero, conflict("PostgreSQL candidate shutdown predates its access proof")
	}
	shutdown.Change.Conditions, err = keyvalue.MergeExactGuards(shutdown.Change.Conditions, []keyvalue.Condition{guard})
	if err != nil {
		keyvalue.ClearMutationValues(shutdown.Change.Mutations)
		return zero, err
	}
	return shutdown, nil
}

func (repository *Repository) preparePostgresShutdownAfterRecovery(ctx context.Context, ref AttemptRef, revision int64,
	observed *executionplan.PostgresShutdownObservation,
	recovery PreparedCandidateCheckpoint[executionplan.PostgresRecoveryObservation], at time.Time,
) (PreparedCandidateCheckpoint[executionplan.PostgresShutdownObservation], error) {
	var zero PreparedCandidateCheckpoint[executionplan.PostgresShutdownObservation]
	if recovery.Observation == nil || recovery.ReplayRevision <= 0 {
		return zero, conflict("postgres shutdown requires a durable recovery checkpoint")
	}
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	validate := func(observation executionplan.PostgresShutdownObservation) error {
		return executionplan.ValidatePostgresShutdownObservation(observation, *recovery.Observation,
			loaded.view.Attempt.Attempt.Deadline, at)
	}
	if observed != nil {
		canonical := *observed
		canonical.StartedAt = canonical.StartedAt.UTC()
		canonical.FinishedAt = canonical.FinishedAt.UTC()
		observed = &canonical
	}
	return prepareCandidateCheckpoint(
		ctx,
		repository,
		recovery.Change,
		CandidateLaunchKey(ref.WorkID)+"/postgres-shutdown",
		revision,
		recovery.ReplayRevision,
		observed,
		validate,
	)
}

// PrepareDormantPostgresCandidate records the separate final runtime only
// after its verified data was stopped for adoption. This checkpoint does not
// fence the predecessor or permit starting the candidate.
func (repository *Repository) PrepareDormantPostgresCandidate(ctx context.Context, ref AttemptRef, revision int64,
	request *agentpb.BackingChangeLaunchRequest, observed *executionplan.DormantBackingCandidate, at time.Time,
) (PreparedCandidateCheckpoint[executionplan.DormantBackingCandidate], error) {
	var zero PreparedCandidateCheckpoint[executionplan.DormantBackingCandidate]
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	if requiresManagedPostgresPrivateStageRetirement(loaded.state.Plan) {
		return repository.prepareManagedPostgresPrivateStageDormant(ctx, ref, revision, loaded, request, observed, at)
	}
	if len(loaded.state.Cutover.Receipts) != 0 {
		stored, err := repository.readRecordedPostgresDormant(
			ctx,
			ref,
			revision,
			request.GetGrantRevision(),
			loaded.stateRevision,
		)
		if err != nil {
			return zero, err
		}
		if observed != nil && *observed != *stored.Observation {
			return zero, conflict("postgres dormant replay differs from the verified runtime")
		}
		verified, err := repository.PrepareVerifiedPostgresCandidate(
			ctx,
			ref,
			revision,
			request,
			*stored.Observation,
			at,
		)
		if err != nil {
			return zero, err
		}
		stored.Change = verified.Change
		return stored, nil
	}
	key := postgresDormantKey(ref.WorkID)
	if observed == nil && request.GetLookup() {
		values, err := repository.readExact(ctx, revision, key)
		if err != nil {
			return zero, err
		}
		absent := values[0] == nil
		keyvalue.ClearValues(values)
		if absent {
			// The Agent checks for a prior dormant runtime before doing any
			// engine work. Prove absence under the original grant even when
			// there has not been a launch. An existing checkpoint must still
			// pass the full predecessor-checkpoint validation below.
			grant, _, err := repository.requireCandidateLaunchGrant(ctx, ref, revision, request, at)
			if err != nil {
				return zero, err
			}
			defer clearInterruptedPostgresServingInputs(grant.Inputs)
			artifact, err := executionplan.OpenBackupInstanceRestoreArtifact(
				grant.Inputs.Artifact,
				*loaded.state.Plan.RestoreArtifact,
			)
			if err != nil {
				return zero, err
			}
			if executionplan.ValidatePostgresBackingRestoreArtifact(loaded.state.Plan, artifact) != nil {
				return zero, conflict("postgres dormant lookup requires an approved PostgreSQL archive")
			}
			grant.Change.Conditions = append(grant.Change.Conditions, keyvalue.Condition{Key: key})
			return PreparedCandidateCheckpoint[executionplan.DormantBackingCandidate]{Change: grant.Change}, nil
		}
	}
	recovery, err := repository.PreparePostgresRecovery(ctx, ref, revision, request, nil, at)
	if err != nil {
		return zero, err
	}
	shutdown, err := repository.preparePostgresShutdownWithAccess(ctx, ref, revision, request, nil, recovery, at)
	if err != nil {
		return zero, err
	}
	if shutdown.Observation == nil || shutdown.ReplayRevision <= 0 {
		return zero, conflict("postgres serving preparation requires a durable candidate shutdown")
	}
	inputs, _, err := repository.ReadInstanceInputs(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	runtime, err := executionplan.OpenBackingInstanceRuntime(inputs.Runtime, loaded.state.Plan)
	if err != nil {
		return zero, err
	}
	var priorContainerID string
	if loaded.state.Plan.PriorRuntime != nil {
		prior, err := executionplan.OpenBackingInstancePredecessorFromVolumeDirectory(
			inputs.PriorRuntime,
			loaded.state.Plan,
			ref.Executor.HostID,
			runtime.GetCompose().GetAuthorizedVolumeDir(),
		)
		if err != nil {
			return zero, err
		}
		priorContainerID = prior.Target.ContainerID
	}
	validate := func(observation executionplan.DormantBackingCandidate) error {
		if observation.ContainerID == priorContainerID {
			return conflict("postgres dormant candidate cannot be the approved predecessor")
		}
		_, err := executionplan.ValidateDormantPostgresCandidate(
			observation,
			loaded.state.Plan,
			runtime,
			*recovery.Observation,
		)
		return err
	}
	return prepareCandidateCheckpoint(ctx, repository, shutdown.Change, key,
		revision, shutdown.ReplayRevision, observed, validate)
}

func prepareCandidateCheckpoint[T comparable](ctx context.Context, repository *Repository, change workqueue.Change,
	key string, revision, priorRevision int64, observed *T, validate func(T) error,
) (PreparedCandidateCheckpoint[T], error) {
	var zero PreparedCandidateCheckpoint[T]
	values, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(values)
	prepared := PreparedCandidateCheckpoint[T]{Change: change}
	if value := values[0]; value != nil {
		retained, err := readCandidateCheckpoint[T](value, key, priorRevision, revision)
		if err != nil {
			return zero, err
		}
		if err := validate(retained); err != nil {
			return zero, err
		}
		if observed != nil && *observed != retained {
			return zero, conflict("Backing Service candidate checkpoint differs from the original record")
		}
		prepared.Change.Conditions = append(
			prepared.Change.Conditions,
			keyvalue.Condition{Key: key, ModRevision: value.ModRevision},
		)
		prepared.Observation, prepared.ReplayRevision = &retained, value.ModRevision
		return prepared, nil
	}
	prepared.Change.Conditions = append(prepared.Change.Conditions, keyvalue.Condition{Key: key})
	if observed == nil {
		return prepared, nil
	}
	if err := validate(*observed); err != nil {
		return zero, err
	}
	raw, err := json.Marshal(observed)
	if err != nil || len(raw) > maximumCandidateCheckpointBytes {
		return zero, conflict("Backing Service candidate checkpoint exceeds its durable bounds")
	}
	prepared.Change.Mutations = []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: raw}}
	prepared.Observation = observed
	return prepared, nil
}

func readCandidateCheckpoint[T comparable](
	value *keyvalue.KeyValue,
	key string,
	priorRevision, revision int64,
) (T, error) {
	var retained T
	if value == nil || value.Key != key || value.Version != 1 || value.ModRevision <= priorRevision ||
		value.ModRevision > revision ||
		len(value.Value) == 0 ||
		len(value.Value) > maximumCandidateCheckpointBytes ||
		json.Unmarshal(value.Value, &retained) != nil {
		return retained, conflict("durable Backing Service candidate checkpoint is invalid")
	}
	canonical, err := json.Marshal(retained)
	if err != nil || !bytes.Equal(canonical, value.Value) {
		return retained, conflict("durable Backing Service candidate checkpoint is not canonical")
	}
	return retained, nil
}
