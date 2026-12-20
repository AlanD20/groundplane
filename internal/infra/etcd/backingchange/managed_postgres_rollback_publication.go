package backingchange

import (
	"bytes"
	"context"
	"slices"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingpostgresruntime"
	backingrecords "github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const managedPostgresRollbackPublicationKind = "backing-change-managed-postgres-rollback-publication"

type managedPostgresRollbackPublication struct {
	postgresRollbackPublication
	EndpointEpoch   uint64 `json:"endpoint_epoch"`
	ServingRevision int64  `json:"serving_revision"`
	AppliedSHA256   string `json:"applied_sha256"`
}

type managedPostgresRollbackSettlement struct {
	bound      managedPostgresRollbackAssignment
	assignment executionplan.ManagedPostgresRollbackAssignment
	guards     []keyvalue.Condition
}

func managedPostgresRollbackPublicationKey(workID string) string {
	return managedPostgresRollbackStateKey(workID) + "/publication"
}

// ReadManagedPostgresRollbackPublicationSource reopens the reviewed original
// and the exact native serving checkpoint before compiling its logical state.
func (repository *Repository) ReadManagedPostgresRollbackPublicationSource(
	ctx context.Context,
	view workqueue.ResumeView,
	proof workexecution.Input,
) (ManagedPostgresRollbackSource, error) {
	loaded, err := repository.readManagedPostgresRollbackSettlement(ctx, view, proof)
	if err != nil {
		return ManagedPostgresRollbackSource{}, err
	}
	return loaded.bound.source, nil
}

func (repository *Repository) readManagedPostgresRollbackSettlement(ctx context.Context, view workqueue.ResumeView,
	proof workexecution.Input,
) (managedPostgresRollbackSettlement, error) {
	var zero managedPostgresRollbackSettlement
	if !view.CanSettleResult() || !view.ActiveAttempt || view.Checkpoint.Record == nil ||
		view.Checkpoint.Record.Sequence != 5 || proof.Validate() != nil || proof != view.Checkpoint.Record.Evidence {
		return zero, conflict(
			"Managed PostgreSQL rollback settlement requires its exact serving checkpoint and current attempt",
		)
	}
	ref, revision := postgresRollbackResultRef(view), view.Work.ReadRevision
	bound, err := repository.readManagedPostgresRollbackAssignmentAt(
		ctx,
		ref,
		revision,
		managedPostgresRollbackSettlementAccess,
	)
	if err != nil {
		return zero, err
	}
	keep := false
	defer func() {
		if !keep {
			clearManagedPostgresRollbackSource(&bound.source)
		}
	}()
	if err := validateBackingSettlementAuthority(view, bound.view); err != nil {
		return zero, err
	}
	switched, authorization, err := repository.readManagedPostgresRollbackServingPhase(ctx, ref, revision, bound)
	if err != nil {
		return zero, err
	}
	key := managedPostgresRollbackServingKey(ref.WorkID)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	serving, exactProof, err := openManagedPostgresRollbackServing(
		rows[0],
		key,
		revision,
		ref,
		bound,
		switched,
		authorization,
	)
	if err != nil || exactProof != proof {
		return zero, conflict("Managed PostgreSQL rollback settlement differs from committed serving evidence")
	}
	guards := authorization.conditions
	if recovery := serving.Observation.Recovery; recovery != (executionplan.ManagedPostgresRollbackServingRecovery{}) {
		leaseGuard, err := repository.verifyManagedPostgresRollbackServingRecovery(
			ctx,
			ref,
			revision,
			switched,
			authorization,
			recovery,
		)
		if err != nil || leaseGuard.ModRevision >= rows[0].ModRevision {
			return zero, conflict(
				"Managed PostgreSQL rollback settlement differs from its replacement serving recovery lease",
			)
		}
		guards = append(guards, leaseGuard)
	}
	assignment := switched.delivery
	assignment.Serving, assignment.ServingProof = &serving.Observation, exactProof
	assignment.ServingRevision, assignment.CheckpointRevision = rows[0].ModRevision, rows[0].ModRevision
	keep = true
	return managedPostgresRollbackSettlement{bound: bound, assignment: assignment, guards: guards}, nil
}

// PublishSuccessfulManagedPostgresRollback commits the runtime, installed
// topology, desired state, retained volume custody, and native completion in
// one transaction under the authenticated session guards.
func (repository *Repository) PublishSuccessfulManagedPostgresRollback(ctx context.Context, view workqueue.ResumeView,
	proof workexecution.Input, compiled environmentprojection.EnvironmentComposeProjection, desired workqueue.Change,
	session []keyvalue.Condition, at time.Time,
) (keyvalue.TransactionResult, error) {
	prepared, err := repository.PrepareSuccessfulManagedPostgresRollback(ctx, view, proof, compiled, desired, at)
	if err != nil {
		return keyvalue.TransactionResult{}, err
	}
	return repository.commitPostgresServingPublication(ctx, prepared, session)
}

func (repository *Repository) PrepareSuccessfulManagedPostgresRollback(
	ctx context.Context,
	view workqueue.ResumeView,
	proof workexecution.Input,
	compiled environmentprojection.EnvironmentComposeProjection,
	desired workqueue.Change,
	at time.Time,
) (workqueue.Change, error) {
	var zero workqueue.Change
	loaded, err := repository.readManagedPostgresRollbackSettlement(ctx, view, proof)
	if err != nil {
		return zero, err
	}
	defer clearManagedPostgresRollbackSource(&loaded.bound.source)
	bound, assignment := loaded.bound, loaded.assignment
	source, ref := bound.source, postgresRollbackResultRef(view)
	if !recordcodec.IsCanonicalUTC(at) || at.Before(view.Checkpoint.Record.RecordedAt) ||
		compiled.BackingRuntime != nil ||
		compiled.EnvironmentID != source.Forward.Environment ||
		compiled.RevisionID != ref.TaskID ||
		compiled.RenderGeneration != source.Current.RenderGeneration+1 ||
		!bytes.Equal(compiled.NormalizedCompose, source.OriginalDesired.Input.NormalizedCompose) ||
		!slices.ContainsFunc(compiled.Volumes, func(volume environmentprojection.EnvironmentVolumeIdentity) bool {
			return volume.ID == source.Original.Primary.DataVolumeID &&
				volume.Key == source.Original.Primary.DataVolumeKey
		}) {
		return zero, conflict(
			"Managed PostgreSQL rollback publication requires the exact restored desired configuration",
		)
	}
	additionalVolumes := len(compiled.Volumes) > 1 || len(source.OriginalApplied.Volumes) > 1
	if additionalVolumes && (!slices.Equal(compiled.Volumes, source.OriginalApplied.Volumes) ||
		!slices.Equal(compiled.VolumeMounts, source.OriginalApplied.VolumeMounts)) {
		return zero, conflict("Managed PostgreSQL rollback changed the reviewed retained Volume declarations or mounts")
	}
	if err := validateInstanceRestoreDesiredVolumePublication(compiled, desired, loaded.guards, additionalVolumes); err != nil {
		return zero, err
	}
	var volumeGuards []keyvalue.Condition
	if additionalVolumes {
		volumeGuards, err = repository.requireHistoricalPostgresVolumeOwnership(
			ctx,
			source.OriginalDesired,
			compiled,
			desired,
			source.Conditions,
			view.Work.ReadRevision,
		)
		if err != nil {
			return zero, err
		}
	}
	completion, err := repository.work.ReadCompletionAt(ctx, view)
	if err != nil {
		return zero, err
	}
	completion.At = at
	completion.Result = workexecution.Completion{
		Outcome:        workexecution.Succeeded,
		Evidence:       proof,
		EffectsSettled: true,
	}
	_, terminal, err := workexecution.Finish(
		bound.view.Work.Item.Item,
		bound.view.Attempt.Attempt,
		completion.Result,
		at,
	)
	if err != nil {
		return zero, err
	}
	settled, err := workqueue.PrepareCompletion(completion)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearMutationValues(settled.Mutations)
	applied := compiled
	applied.ComposeArtifact = source.OriginalPostgres.Artifact
	applied.BackingRuntime, err = environmentprojection.NewBackingManagedPostgresRollbackReceipt(
		applied.ComposeArtifact,
		source.OriginalPostgres.CatalogSHA256,
		terminal,
		*view.Checkpoint.Record,
		environmentprojection.BackingManagedPostgresRollbackRuntimeReceipt{
			TaskCreatedAt: view.Work.Task.Task.CreatedAt, Assignment: assignment,
		},
	)
	if err != nil {
		return zero, err
	}
	runtime, err := backingpostgresruntime.FromManagedRollback(applied)
	if err != nil {
		return zero, err
	}
	defer clear(runtime.Artifact)
	records, err := repository.prepareManagedPostgresRollbackPublicationRecords(
		ctx,
		ref,
		loaded,
		compiled,
		applied,
		runtime,
	)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearMutationValues(records.Mutations)
	store, ok := repository.store.(interface {
		workqueue.Store
		Get(context.Context, string) (*keyvalue.GetResult, error)
	})
	if !ok {
		return zero, errs.New(errs.KindInternal, "Managed PostgreSQL Backing Service owner storage is unavailable")
	}
	owners, err := backingrecords.NewRepository(store)
	if err != nil {
		return zero, err
	}
	owner, err := owners.ReadBackupOwner(ctx, source.Forward.BackingProject, view.Work.ReadRevision)
	if err != nil {
		return zero, err
	}
	installed, err := owners.ReadManagedPostgresInstallation(ctx, owner)
	if err != nil {
		return zero, err
	}
	topology, err := owners.PrepareManagedPostgresRollbackInstallation(
		ctx,
		owner,
		backingrecords.ManagedPostgresRollbackInstallationInput{
			Assignment: assignment, Terminal: terminal, TaskCreatedAt: view.Work.Task.Task.CreatedAt,
			PriorRevision: installed.Revision, PriorReference: installed.Reference,
			AttemptGuard: keyvalue.Condition{
				Key:         workqueue.AttemptKey(ref.AttemptID),
				ModRevision: view.Attempt.Revision,
			},
			CheckpointGuard: keyvalue.Condition{
				Key:         workqueue.CheckpointKey(ref.AttemptID),
				ModRevision: assignment.ServingRevision,
			},
			ServingGuard: keyvalue.Condition{
				Key:         managedPostgresRollbackServingKey(ref.WorkID),
				ModRevision: assignment.ServingRevision,
			},
		},
	)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearMutationValues(topology.Mutations)
	retained, err := repository.prepareManagedPostgresRollbackRetention(
		ctx,
		ref,
		bound,
		assignment,
		terminal,
		owner.Environment.VolumeDir,
	)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearMutationValues(retained.Mutations)
	access, err := repository.preparePostgresLogicalRollbackAccess(ctx, source.Forward, source.ForwardAttempt,
		view.Work.ReadRevision, source.replacementAccessRevision)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearMutationValues(access.Mutations)
	locks, err := repository.prepareOwnedLockRelease(
		ctx,
		snapshot{view: view, state: storedState{Locks: bound.locks, LockRevision: bound.stateRevision}},
		nil,
	)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearMutationValues(locks.Mutations)
	publication, err := workqueue.JoinChanges(settled, records, desired, topology, retained, access, locks,
		workqueue.Change{Conditions: append(slices.Clone(loaded.guards), volumeGuards...)})
	if err != nil {
		return zero, err
	}
	publication.Mutations = keyvalue.CloneMutations(publication.Mutations)
	return publication, nil
}

func (repository *Repository) prepareManagedPostgresRollbackPublicationRecords(
	ctx context.Context,
	ref AttemptRef,
	loaded managedPostgresRollbackSettlement,
	compiled, applied environmentprojection.EnvironmentComposeProjection,
	runtime backingpostgresruntime.Record,
) (workqueue.Change, error) {
	var zero workqueue.Change
	prepared, err := environmentprojection.EncodePreparedEnvironmentComposeProjectionStorage(compiled)
	if err != nil {
		return zero, err
	}
	defer clear(prepared)
	appliedBytes, err := environmentprojection.EncodeEnvironmentComposeProjectionStorage(applied)
	if err != nil {
		return zero, err
	}
	defer clear(appliedBytes)
	runtimeBytes, err := backingpostgresruntime.Encode(runtime)
	if err != nil {
		return zero, err
	}
	defer clear(runtimeBytes)
	assignment := loaded.assignment
	stamp, err := encode(
		managedPostgresRollbackPublicationKind,
		managedPostgresRollbackPublication{postgresRollbackPublication: postgresRollbackPublication{
			Attempt: ref, ServiceID: runtime.ServiceID, Proof: assignment.ServingProof, DesiredSHA256: managedRollbackArtifactSHA(prepared),
			ArtifactSHA256: managedRollbackArtifactSHA(
				runtime.Artifact,
			), OriginalVolumeID: assignment.Original.Primary.DataVolumeID,
		}, EndpointEpoch: assignment.Authority.Reverse.After.Generation, ServingRevision: assignment.ServingRevision,
			AppliedSHA256: managedRollbackArtifactSHA(appliedBytes)},
	)
	if err != nil {
		return zero, err
	}
	defer clear(stamp)
	key := managedPostgresRollbackPublicationKey(ref.WorkID)
	rows, err := repository.readExact(ctx, loaded.bound.view.Work.ReadRevision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	if rows[0] != nil {
		return zero, conflict("Managed PostgreSQL rollback already has a serving publication")
	}
	runtimeKey := backingpostgresruntime.Key(runtime.EnvironmentID, runtime.ServiceID)
	appliedKey := environmentprojection.EnvironmentComposeProjectionStorageKey(runtime.EnvironmentID)
	for _, target := range []string{runtimeKey, appliedKey} {
		if !hasPositiveRollbackPublicationGuard(loaded.guards, target) {
			return zero, conflict(
				"Managed PostgreSQL rollback publication requires CAS protection on the prior runtime and applied state",
			)
		}
	}
	return workqueue.Change{
		Conditions: []keyvalue.Condition{{Key: key}},
		Mutations: keyvalue.CloneMutations([]keyvalue.Mutation{
			{
				Type:  keyvalue.MutationPut,
				Key:   runtimeKey,
				Value: runtimeBytes,
			}, {Type: keyvalue.MutationPut, Key: appliedKey, Value: appliedBytes},
			{Type: keyvalue.MutationPut, Key: key, Value: stamp},
		}),
	}, nil
}

func hasPositiveRollbackPublicationGuard(guards []keyvalue.Condition, key string) bool {
	for _, guard := range guards {
		if guard.Key == key && guard.ModRevision > 0 && !guard.Prefix {
			return true
		}
	}
	return false
}
