package backingchange

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"slices"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingpostgresruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const postgresRollbackPublicationKind = "backing-change-postgres-rollback-publication"

// postgresRollbackPublication links settled work to immutable desired and
// physical runtime evidence. Future mutations may advance the current runtime.
type postgresRollbackPublication struct {
	Attempt           AttemptRef          `json:"attempt"`
	ServiceID         string              `json:"service_id"`
	Proof             workexecution.Input `json:"proof"`
	DesiredSHA256     string              `json:"desired_sha256"`
	ArtifactSHA256    string              `json:"artifact_sha256"`
	OriginalVolumeID  string              `json:"original_volume_id"`
	OriginalVolumeKey string              `json:"original_volume_key,omitempty"`
}

func postgresRollbackPublicationKey(workID string) string {
	return postgresRollbackStateKey(workID) + "/publication"
}

// ReadPostgresRollbackPublicationSource reopens the reviewed desired source at
// the same revision as the authenticated final runtime proof.
func (repository *Repository) ReadPostgresRollbackPublicationSource(ctx context.Context, authority workqueue.ResumeView,
	proof workexecution.Input,
) (PostgresRollbackSource, error) {
	ref := postgresRollbackResultRef(authority)
	loaded, err := repository.loadPostgresRollbackForSettlement(ctx, ref, authority)
	if err != nil {
		return PostgresRollbackSource{}, err
	}
	if _, err := postgresRollbackPublicationReceipt(loaded, proof); err != nil {
		return PostgresRollbackSource{}, err
	}
	return loaded.source, nil
}

// PrepareSuccessfulPostgresRollback reserves one transaction for restoring the
// reviewed desired state, publishing the verified original, finishing native
// work, and releasing its lifecycle locks. The Controller must join the
// authenticated result guards before committing.
func (repository *Repository) PrepareSuccessfulPostgresRollback(
	ctx context.Context,
	authority workqueue.ResumeView,
	proof workexecution.Input,
	compiled environmentprojection.EnvironmentComposeProjection,
	desired workqueue.Change,
	at time.Time,
) (workqueue.Change, error) {
	return repository.prepareSuccessfulPostgresRollback(ctx, authority, proof, compiled, desired, at, nil)
}

func (repository *Repository) prepareSuccessfulPostgresRollback(
	ctx context.Context,
	authority workqueue.ResumeView,
	proof workexecution.Input,
	compiled environmentprojection.EnvironmentComposeProjection,
	desired workqueue.Change,
	at time.Time,
	logicalAccess *bool,
) (workqueue.Change, error) {
	ref := postgresRollbackResultRef(authority)
	loaded, err := repository.loadPostgresRollbackForSettlement(ctx, ref, authority)
	if err != nil {
		return workqueue.Change{}, err
	}
	defer clear(loaded.source.OriginalPostgres.Artifact)
	serving, err := postgresRollbackPublicationReceipt(loaded, proof)
	if err != nil {
		return workqueue.Change{}, err
	}
	if !backupruntime.ValidBackupRuntimeInstant(at) || at.Before(loaded.serving.RecordedAt) ||
		compiled.BackingRuntime != nil ||
		!bytes.Equal(compiled.ComposeArtifact, loaded.source.OriginalPostgres.Artifact) ||
		!bytes.Equal(compiled.NormalizedCompose, loaded.source.OriginalDesired.Input.NormalizedCompose) {
		return workqueue.Change{}, conflict(
			"PostgreSQL rollback publication must use its exact reviewed retained configuration",
		)
	}
	additionalVolumes := postgresRollbackSupportsAdditionalVolumes(loaded.source.Forward.Operation) &&
		len(compiled.Volumes) > 1
	if err := validateInstanceRestoreDesiredVolumePublication(compiled, desired, loaded.guards, additionalVolumes); err != nil {
		return workqueue.Change{}, err
	}
	var volumeGuards []keyvalue.Condition
	if additionalVolumes {
		volumeGuards, err = repository.requireHistoricalPostgresVolumeOwnership(
			ctx,
			loaded.source.OriginalDesired,
			compiled,
			desired,
			loaded.source.Conditions,
			authority.Work.ReadRevision,
		)
		if err != nil {
			return workqueue.Change{}, err
		}
	}
	completion, err := repository.work.ReadCompletionAt(ctx, authority)
	if err != nil {
		return workqueue.Change{}, err
	}
	completion.At = at
	completion.Result = workexecution.Completion{
		Outcome:        workexecution.Succeeded,
		Evidence:       serving.Proof,
		EffectsSettled: true,
	}
	_, terminal, err := workexecution.Finish(
		loaded.view.Work.Item.Item,
		loaded.view.Attempt.Attempt,
		completion.Result,
		completion.At,
	)
	if err != nil {
		return workqueue.Change{}, err
	}
	settled, err := workqueue.PrepareCompletion(completion)
	if err != nil {
		return workqueue.Change{}, err
	}
	defer keyvalue.ClearMutationValues(settled.Mutations)
	applied := compiled
	applied.BackingRuntime, err = makePostgresRollbackRuntimeProof(loaded, terminal)
	if err != nil {
		return workqueue.Change{}, err
	}
	runtime, err := backingpostgresruntime.FromRollback(applied)
	if err != nil {
		return workqueue.Change{}, err
	}
	records, err := repository.preparePostgresRollbackPublicationRecords(
		ctx,
		loaded,
		ref,
		compiled,
		applied,
		runtime,
		serving.Proof,
	)
	if err != nil {
		return workqueue.Change{}, err
	}
	defer keyvalue.ClearMutationValues(records.Mutations)
	retained, err := repository.preparePostgresRollbackRetentionOwner(ctx, ref, loaded, terminal)
	if err != nil {
		return workqueue.Change{}, err
	}
	defer keyvalue.ClearMutationValues(retained.Mutations)
	access, err := repository.preparePostgresLogicalRollbackAccess(
		ctx,
		loaded.source.Forward,
		loaded.source.ForwardAttempt,
		authority.Work.ReadRevision,
		loaded.source.replacementAccessRevision,
	)
	if err != nil {
		return workqueue.Change{}, err
	}
	defer keyvalue.ClearMutationValues(access.Mutations)
	// Build the lock fragment separately so the final join counts overlapping
	// lock, reservation, and owner comparisons once.
	locks, err := repository.prepareOwnedLockRelease(ctx, snapshot{view: loaded.view, state: storedState{
		Locks: loaded.state.Locks, LockRevision: loaded.grant.LockRevision,
	}}, nil)
	if err != nil {
		return workqueue.Change{}, err
	}
	defer keyvalue.ClearMutationValues(locks.Mutations)
	joined, err := workqueue.JoinChanges(
		locks,
		settled,
		records,
		desired,
		retained,
		access,
		workqueue.Change{Conditions: append(slices.Clone(loaded.guards), volumeGuards...)},
	)
	if err != nil {
		return workqueue.Change{}, err
	}
	joined.Mutations = keyvalue.CloneMutations(joined.Mutations)
	if logicalAccess != nil {
		*logicalAccess = len(access.Mutations) != 0
	}
	return joined, nil
}

func postgresRollbackResultRef(authority workqueue.ResumeView) AttemptRef {
	attempt := authority.Attempt.Attempt
	return AttemptRef{
		TaskID:    attempt.TaskID,
		WorkID:    attempt.WorkItemID,
		AttemptID: attempt.ID,
		Executor:  attempt.Executor,
	}
}

func postgresRollbackPublicationReceipt(
	loaded postgresRollbackSnapshot,
	proof workexecution.Input,
) (change.RollbackReceipt, error) {
	receipts := loaded.state.Progress.Receipts
	checkpoint := loaded.view.Checkpoint
	if loaded.grant == nil || loaded.serving == nil || loaded.servingRevision <= 0 || len(receipts) != 5 ||
		loaded.state.Progress.Pending != nil || checkpoint.Record == nil || checkpoint.Revision != loaded.servingRevision ||
		checkpoint.Record.Sequence != 6 || checkpoint.Record.Evidence != proof || receipts[4].Effect.Step != change.VerifyOriginalServing ||
		receipts[4].Proof != proof || proof.Validate() != nil {
		return change.RollbackReceipt{}, conflict(
			"PostgreSQL rollback publication requires the exact native serving receipt",
		)
	}
	return receipts[4], nil
}

func makePostgresRollbackRuntimeProof(
	loaded postgresRollbackSnapshot,
	terminal workexecution.Attempt,
) (*environmentprojection.BackingRuntimeReceipt, error) {
	source := loaded.source
	return environmentprojection.NewBackingPostgresRollbackReceipt(
		source.OriginalPostgres.Artifact,
		source.OriginalPostgres.CatalogSHA256,
		terminal,
		*loaded.view.Checkpoint.Record,
		environmentprojection.BackingRollbackRuntimeReceipt{
			TaskCreatedAt: loaded.view.Work.Task.Task.CreatedAt, ForwardPlan: source.Forward, ForwardProgress: source.Cutover,
			Plan: source.Plan, Progress: loaded.state.Progress, Original: source.OriginalRuntime,
			OriginalReplication: source.OriginalReplication, Witness: loaded.serving.witness(),
		},
	)
}

func (repository *Repository) preparePostgresRollbackPublicationRecords(
	ctx context.Context,
	loaded postgresRollbackSnapshot,
	ref AttemptRef,
	compiled, applied environmentprojection.EnvironmentComposeProjection,
	runtime backingpostgresruntime.Record,
	proof workexecution.Input,
) (workqueue.Change, error) {
	source := loaded.source
	artifactDigest := sha256.Sum256(runtime.Artifact)
	if runtime.EnvironmentID != source.Forward.Environment || runtime.ServiceID != source.Forward.Service ||
		compiled.EnvironmentID != source.Forward.Environment || compiled.RevisionID != ref.TaskID ||
		applied.EnvironmentID != compiled.EnvironmentID || applied.RevisionID != compiled.RevisionID ||
		hex.EncodeToString(artifactDigest[:]) != source.OriginalRuntime.AppliedArtifactSHA256 {
		return workqueue.Change{}, conflict(
			"PostgreSQL rollback publication differs from its reviewed retained configuration and volume",
		)
	}
	var dataKey string
	if len(compiled.Volumes) > 1 || len(source.OriginalApplied.Volumes) > 1 {
		if !postgresRollbackSupportsAdditionalVolumes(source.Forward.Operation) ||
			!slices.Equal(compiled.Volumes, source.OriginalApplied.Volumes) ||
			!slices.Equal(compiled.VolumeMounts, source.OriginalApplied.VolumeMounts) ||
			source.OriginalRuntime.Target.DataVolumeID != source.Plan.Request.Retained.VolumeID {
			return workqueue.Change{}, conflict(
				"PostgreSQL rollback changed the reviewed retained Volume declarations or mounts",
			)
		}
		dataKey = source.OriginalRuntime.Target.DataVolumeKey
	}
	if err := validatePostgresRollbackVolumes(compiled, source.Plan.Request.Retained.VolumeID, dataKey); err != nil {
		return workqueue.Change{}, err
	}
	desired, err := environmentprojection.EncodePreparedEnvironmentComposeProjectionStorage(compiled)
	if err != nil {
		return workqueue.Change{}, err
	}
	desiredDigest := sha256.Sum256(desired)
	clear(desired)
	key := postgresRollbackPublicationKey(ref.WorkID)
	stamp, err := encode(
		postgresRollbackPublicationKind,
		postgresRollbackPublication{Attempt: ref, ServiceID: runtime.ServiceID, Proof: proof,
			DesiredSHA256: hex.EncodeToString(desiredDigest[:]), ArtifactSHA256: hex.EncodeToString(artifactDigest[:]),
			OriginalVolumeID: source.Plan.Request.Retained.VolumeID, OriginalVolumeKey: dataKey},
	)
	if err != nil {
		return workqueue.Change{}, err
	}
	defer clear(stamp)
	appliedBytes, err := environmentprojection.EncodeEnvironmentComposeProjectionStorage(applied)
	if err != nil {
		return workqueue.Change{}, err
	}
	defer clear(appliedBytes)
	runtimeBytes, err := backingpostgresruntime.Encode(runtime)
	if err != nil {
		return workqueue.Change{}, err
	}
	defer clear(runtimeBytes)
	runtimeKey := backingpostgresruntime.Key(runtime.EnvironmentID, runtime.ServiceID)
	appliedKey := environmentprojection.EnvironmentComposeProjectionStorageKey(runtime.EnvironmentID)
	headKey := blueprints.EnvironmentBlueprintHeadKey(runtime.EnvironmentID)
	guards := []keyvalue.Condition{{Key: key}}
	for _, record := range []string{runtimeKey, appliedKey, headKey} {
		matched := false
		for _, guard := range source.Conditions {
			if guard.Key == record && guard.ModRevision > 0 && !guard.Prefix {
				guards = append(guards, guard)
				matched = true
				break
			}
		}
		if !matched {
			return workqueue.Change{}, conflict(
				"PostgreSQL rollback must compare the exact serving generation before publication",
			)
		}
	}
	mutations := []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: runtimeKey, Value: runtimeBytes},
		{
			Type:  keyvalue.MutationPut,
			Key:   appliedKey,
			Value: appliedBytes,
		}, {Type: keyvalue.MutationPut, Key: key, Value: stamp}}
	values, err := repository.readExact(ctx, loaded.view.Work.ReadRevision, key)
	if err != nil {
		return workqueue.Change{}, err
	}
	defer keyvalue.ClearValues(values)
	if values[0] != nil {
		return workqueue.Change{}, conflict("PostgreSQL rollback already has a serving publication")
	}
	return workqueue.Change{Conditions: guards, Mutations: keyvalue.CloneMutations(mutations)}, nil
}
