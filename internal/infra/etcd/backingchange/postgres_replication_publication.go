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
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingpostgresrelease"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingpostgresruntime"
	backingrecords "github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
	"google.golang.org/protobuf/proto"
)

const postgresReplicationPublicationKind = "postgres-replication-publication"

type postgresReplicationPublication struct {
	Attempt            AttemptRef          `json:"attempt"`
	Proof              workexecution.Input `json:"proof"`
	ArtifactSHA256     string              `json:"artifact_sha256"`
	OriginalApplied    []byte              `json:"original_applied"`
	OriginalPostgres   []byte              `json:"original_postgres"`
	OriginalDesiredID  string              `json:"original_desired_id"`
	OriginalDesiredRev int64               `json:"original_desired_revision"`
}

func postgresReplicationPublicationKey(workID string) string {
	return StateKey(workID) + "/postgres-replication-publication"
}

func (repository *Repository) PublishSuccessfulPostgresReplicationChange(
	ctx context.Context,
	authority workqueue.ResumeView,
	proof workexecution.Input,
	compiled environmentprojection.EnvironmentComposeProjection,
	desired workqueue.Change,
	session []keyvalue.Condition,
	at time.Time,
) (keyvalue.TransactionResult, error) {
	publication, err := repository.prepareSuccessfulPostgresReplicationChange(
		ctx,
		authority,
		proof,
		compiled,
		desired,
		at,
	)
	if err != nil {
		return keyvalue.TransactionResult{}, err
	}
	return repository.commitPostgresServingPublication(ctx, publication, session)
}

// PublishInterruptedPostgresReplicationChange accounts for the complete
// retained result of the replaced Agent. The same transaction releases
// owned claims and publishes the selected runtime, desired state and history.
func (repository *Repository) PublishInterruptedPostgresReplicationChange(
	ctx context.Context,
	authority workqueue.ResumeView,
	replacement workexecution.Identity,
	proof workexecution.Input,
	compiled environmentprojection.EnvironmentComposeProjection,
	desired workqueue.Change,
	session []keyvalue.Condition,
	at time.Time,
) (keyvalue.TransactionResult, error) {
	executor := keyvalue.Condition{Key: workqueue.ExecutorKey(replacement), ModRevision: authority.ExecutorRevision}
	if !slices.Contains(session, executor) {
		return keyvalue.TransactionResult{}, invalidPostgresReplicationPublication()
	}
	selected, err := repository.ReadInterruptedPostgresReplicationSettlementRuntime(
		ctx,
		authority,
		replacement,
		proof,
		at,
	)
	if err != nil {
		return keyvalue.TransactionResult{}, err
	}
	publication, err := repository.preparePostgresReplicationChangePublication(
		ctx,
		authority,
		selected,
		proof,
		compiled,
		desired,
		at,
	)
	if err != nil {
		return keyvalue.TransactionResult{}, err
	}
	return repository.commitPostgresServingPublication(ctx, publication, session)
}

func (repository *Repository) prepareSuccessfulPostgresReplicationChange(
	ctx context.Context,
	authority workqueue.ResumeView,
	proof workexecution.Input,
	compiled environmentprojection.EnvironmentComposeProjection,
	desired workqueue.Change,
	at time.Time,
) (workqueue.Change, error) {
	selected, err := repository.ReadPostgresReplicationSettlementRuntime(ctx, authority, proof, at)
	if err != nil {
		return workqueue.Change{}, err
	}
	return repository.preparePostgresReplicationChangePublication(
		ctx,
		authority,
		selected,
		proof,
		compiled,
		desired,
		at,
	)
}

func (repository *Repository) preparePostgresReplicationChangePublication(
	ctx context.Context,
	authority workqueue.ResumeView,
	selected PostgresReplicationSettlementRuntime,
	proof workexecution.Input,
	compiled environmentprojection.EnvironmentComposeProjection,
	desired workqueue.Change,
	at time.Time,
) (workqueue.Change, error) {
	var zero workqueue.Change
	attempt, revision := authority.Attempt.Attempt, authority.Work.ReadRevision
	ref := AttemptRef{
		TaskID:    attempt.TaskID,
		WorkID:    attempt.WorkItemID,
		AttemptID: attempt.ID,
		Executor:  attempt.Executor,
	}
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	additionalVolumes := len(compiled.Volumes) > 1
	if err := validateInstanceRestoreDesiredVolumePublication(compiled, desired, loaded.state.OwnerConditions, additionalVolumes); err != nil {
		return zero, err
	}
	completion, err := repository.work.ReadCompletionAt(ctx, authority)
	if err != nil {
		return zero, err
	}
	completion.At = at.UTC()
	completion.Result = workexecution.Completion{
		Outcome:        workexecution.Succeeded,
		Evidence:       proof,
		EffectsSettled: true,
	}
	_, terminal, err := workexecution.Finish(
		loaded.view.Work.Item.Item,
		loaded.view.Attempt.Attempt,
		completion.Result,
		completion.At,
	)
	if err != nil {
		return zero, err
	}
	settled, err := workqueue.PrepareCompletion(completion)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearMutationValues(settled.Mutations)
	var locks workqueue.Change
	if authority.CurrentExecutor {
		locks, err = repository.prepareSuccessfulRelease(ctx, ref, loaded)
	} else {
		locks, err = repository.prepareOwnedLockReleaseWithin(
			ctx,
			loaded,
			loaded.guards(ref),
			keyvalue.MaximumDirectPostgresRestoreOperationsPerArm,
		)
	}
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearMutationValues(locks.Mutations)
	promotion, prior, err := repository.preparePostgresReplicationManagedPromotion(ctx, ref, loaded, selected, terminal)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearMutationValues(promotion.Mutations)
	records, err := repository.preparePostgresReplicationRecords(
		ctx,
		ref,
		loaded,
		selected,
		compiled,
		desired,
		terminal,
		prior,
	)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearMutationValues(records.Mutations)
	guards := workqueue.Change{Conditions: append(selected.Conditions, loaded.state.OwnerConditions...)}
	joined, err := workqueue.JoinChanges(settled, locks, desired, promotion, records, guards)
	if err != nil {
		return zero, err
	}
	joined.Mutations = keyvalue.CloneMutations(joined.Mutations)
	return joined, nil
}

func (repository *Repository) preparePostgresReplicationRecords(
	ctx context.Context,
	ref AttemptRef,
	loaded snapshot,
	selected PostgresReplicationSettlementRuntime,
	compiled environmentprojection.EnvironmentComposeProjection,
	desired workqueue.Change,
	terminal workexecution.Attempt,
	prior *change.ManagedPostgresTopology,
) (workqueue.Change, error) {
	var zero workqueue.Change
	plan, revision := loaded.state.Plan, loaded.view.Work.ReadRevision
	runtime := selected.Runtime
	artifact, err := (proto.MarshalOptions{Deterministic: true}).Marshal(runtime.GetCompose())
	if err != nil || !bytes.Equal(artifact, compiled.ComposeArtifact) || compiled.BackingRuntime != nil ||
		compiled.EnvironmentID != plan.Environment || compiled.RevisionID != terminal.TaskID || compiled.RenderGeneration != runtime.GetRenderGeneration() ||
		len(compiled.DesiredServices) != 1 || compiled.DesiredServices[0].Desired.ID != plan.Service ||
		compiled.DesiredServices[0].Desired.Image != runtime.GetImageReference() ||
		compiled.DesiredServices[0].Desired.Restart != selected.Restart.Policy.Name || loaded.view.Checkpoint.Record == nil {
		return zero, invalidPostgresReplicationPublication()
	}
	defer clear(artifact)
	postgresKey := backingpostgresruntime.Key(plan.Environment, plan.Service)
	appliedKey := environmentprojection.EnvironmentComposeProjectionStorageKey(plan.Environment)
	releaseKey := backingpostgresrelease.Key(plan.Environment, plan.Service)
	historyKey := postgresReplicationPublicationKey(ref.WorkID)
	settingsKey := backingpostgresruntime.SettingsKey(plan.Environment, plan.Service)
	rows, err := repository.readExact(ctx, revision, postgresKey, appliedKey, releaseKey, historyKey, settingsKey)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	if rows[0] == nil || rows[1] == nil || rows[2] == nil || rows[3] != nil {
		return zero, invalidPostgresReplicationPublication()
	}
	release, err := backingpostgresrelease.Decode(rows[2].Value)
	if err != nil || release.EnvironmentID != plan.Environment || release.ServiceID != plan.Service ||
		release.Release.Image != runtime.GetCompose().GetServices()[0].GetPostgresToolsImage() {
		return zero, invalidPostgresReplicationPublication()
	}
	releaseHash := sha256.Sum256(rows[2].Value)
	compiled.BackingRuntime, err = environmentprojection.NewBackingPostgresRuntimeChangeReceipt(
		artifact,
		hex.EncodeToString(releaseHash[:]),
		terminal,
		*loaded.view.Checkpoint.Record,
		projectPostgresReplicationRuntimeChange(loaded, selected),
	)
	if err != nil {
		return zero, err
	}
	current, err := backingpostgresruntime.FromRuntimeChange(compiled)
	if err != nil {
		return zero, err
	}
	previous, found, err := blueprints.ReadCurrentDesiredInput(ctx, repository.store, plan.Environment, revision)
	if err != nil {
		return zero, err
	}
	if !found || previous.Record.RevisionID == compiled.RevisionID {
		return zero, invalidPostgresReplicationPublication()
	}
	rootKey := blueprints.EnvironmentBlueprintRootKey(plan.Environment, previous.Record.RevisionID)
	root, err := repository.readExact(ctx, revision, rootKey)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(root)
	if root[0] == nil {
		return zero, invalidPostgresReplicationPublication()
	}
	var volumeGuards []keyvalue.Condition
	target := selected.RestartGrant.OriginalGrant.Basis.Fence.Intent.Original.Target
	priorVolume := change.RetainedPredecessorVolume{ID: target.DataVolumeID, Key: target.DataVolumeKey}
	var physicalID string
	if selected.Managed != nil {
		physicalID = selected.Managed.CandidateServiceID
	}
	volumeGuards, err = repository.validatePostgresRestoreVolumeDeclarations(
		ctx,
		plan,
		priorVolume,
		physicalID,
		runtime.GetCompose(),
		compiled,
		desired,
		previous.Record,
		revision,
	)
	if err != nil {
		return zero, err
	}
	retained, err := preparePostgresReplicationRetention(
		ref,
		loaded,
		selected,
		terminal,
		prior,
		rows[0].Value,
		rows[1].Value,
	)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearMutationValues(retained.Mutations)
	history := postgresReplicationPublication{
		Attempt:            ref,
		Proof:              *terminal.Result,
		ArtifactSHA256:     compiled.BackingRuntime.ArtifactSHA256,
		OriginalApplied:    rows[1].Value,
		OriginalPostgres:   rows[0].Value,
		OriginalDesiredID:  previous.Record.RevisionID,
		OriginalDesiredRev: root[0].ModRevision,
	}
	postgres, err := backingpostgresruntime.Encode(current)
	if err != nil {
		return zero, err
	}
	applied, err := environmentprojection.EncodeEnvironmentComposeProjectionStorage(compiled)
	if err != nil {
		clear(postgres)
		return zero, err
	}
	raw, err := encode(postgresReplicationPublicationKind, history)
	if err != nil {
		clear(postgres)
		clear(applied)
		return zero, err
	}
	result := workqueue.Change{Conditions: []keyvalue.Condition{{Key: rootKey, ModRevision: history.OriginalDesiredRev},
		{Key: postgresKey, ModRevision: rows[0].ModRevision}, {Key: appliedKey, ModRevision: rows[1].ModRevision},
		{Key: releaseKey, ModRevision: rows[2].ModRevision}, {Key: historyKey}},
		Mutations: []keyvalue.Mutation{
			{Type: keyvalue.MutationPut, Key: postgresKey, Value: postgres},
			{
				Type:  keyvalue.MutationPut,
				Key:   appliedKey,
				Value: applied,
			},
			{Type: keyvalue.MutationPut, Key: historyKey, Value: raw},
		}}
	// Admission bound the saved settings to the reviewed input. The backing
	// change lock excludes ordinary edits until this publication settles.
	if rows[4] != nil {
		result.Conditions = append(
			result.Conditions,
			keyvalue.Condition{Key: settingsKey, ModRevision: rows[4].ModRevision},
		)
		result.Mutations = append(result.Mutations, keyvalue.Mutation{Type: keyvalue.MutationDelete, Key: settingsKey})
	}
	result.Conditions = append(result.Conditions, volumeGuards...)
	joined, err := workqueue.JoinChanges(result, retained)
	if err != nil {
		keyvalue.ClearMutationValues(result.Mutations)
		return zero, err
	}
	joined.Mutations = keyvalue.CloneMutations(joined.Mutations)
	keyvalue.ClearMutationValues(result.Mutations)
	return joined, nil
}

func projectPostgresReplicationRuntimeChange(
	loaded snapshot,
	selected PostgresReplicationSettlementRuntime,
) environmentprojection.BackingPostgresRuntimeChangeReceipt {
	return environmentprojection.BackingPostgresRuntimeChangeReceipt{
		Plan:                       loaded.state.Plan,
		Cutover:                    loaded.state.Cutover,
		RestartGrant:               selected.RestartGrant,
		Restarted:                  selected.Restart,
		TaskCreatedAt:              selected.TaskCreatedAt,
		VerifyServingGrantRevision: selected.VerifyServingGrantRevision,
		AccessProofRevision:        selected.AccessProofRevision,
		ImageReference:             selected.Runtime.ImageReference,
		Files:                      selected.Runtime.Files,
		ManagedEndpoint:            selected.Managed,
		OriginalRetirementRecovery: projectPostgresRuntimeChangeRecoveryGrant(selected.originalRetirementRecovery),
		ReplacementRestartRecovery: projectPostgresRuntimeChangeRecoveryGrant(selected.replacementRestartRecovery),
	}
}

func projectPostgresRuntimeChangeRecoveryGrant(
	saved *storedPostgresReplicationRetirementRecovery,
) *environmentprojection.BackingPostgresRuntimeChangeRecoveryGrant {
	if saved == nil {
		return nil
	}
	return &environmentprojection.BackingPostgresRuntimeChangeRecoveryGrant{
		Actor: saved.Actor, ExecutorRevision: saved.ExecutorRevision, ScopeSHA256: saved.ScopeSHA256,
	}
}

func preparePostgresReplicationRetention(
	ref AttemptRef,
	loaded snapshot,
	selected PostgresReplicationSettlementRuntime,
	terminal workexecution.Attempt,
	prior *change.ManagedPostgresTopology,
	oldPostgres, oldApplied []byte,
) (workqueue.Change, error) {
	plan := loaded.state.Plan
	original := selected.RestartGrant.OriginalGrant.Basis.Fence.Intent.Original
	old, err := backingpostgresruntime.Decode(oldPostgres)
	if err != nil || old.EnvironmentID != plan.Environment || old.ServiceID != plan.Service ||
		old.LocalImageID != original.Target.ImageID {
		return workqueue.Change{}, invalidPostgresReplicationPublication()
	}
	applied, err := environmentprojection.DecodeEnvironmentComposeProjectionStorage(oldApplied)
	if err != nil || applied.EnvironmentID != plan.Environment || !bytes.Equal(applied.ComposeArtifact, old.Artifact) {
		return workqueue.Change{}, invalidPostgresReplicationPublication()
	}
	artifact, service, err := backingpostgresruntime.Select(old)
	if err != nil || service.GetServiceId() != original.Target.ServiceID ||
		service.GetComposeName() != original.Target.ComposeName ||
		artifact.GetAuthorizedVolumeDir() != selected.Runtime.GetCompose().GetAuthorizedVolumeDir() {
		return workqueue.Change{}, invalidPostgresReplicationPublication()
	}
	if plan.Mode == change.Managed {
		if err := validateRetainedManagedPostgresVolumes(applied, artifact, original.Target); err != nil {
			return workqueue.Change{}, err
		}
	} else if len(applied.Volumes) > 1 {
		if err := environmentprojection.ValidatePriorDirectPostgresVolumeProjection(applied, artifact, original.Target.DataVolumeID, original.Target.DataVolumeKey); err != nil {
			return workqueue.Change{}, err
		}
	} else if len(applied.Volumes) != 1 || applied.Volumes[0].ID != original.Target.DataVolumeID ||
		applied.Volumes[0].Key != original.Target.DataVolumeKey {
		return workqueue.Change{}, invalidPostgresReplicationPublication()
	}
	stopped := selected.RestartGrant.OriginalRetired
	checksum := sha256.Sum256(old.Artifact)
	return postgresRetainedOwnerPublication(PostgresRetainedPhysical{
		RetiredBy:              ref,
		Action:                 workexecution.ActionUpdate,
		ForwardTaskID:          ref.TaskID,
		ApprovedPlan:           terminal.Input,
		ServingProof:           *terminal.Result,
		FenceProof:             selected.RestartGrant.OriginalRetiredProof,
		PublishedAt:            *terminal.FinishedAt,
		ProjectID:              plan.BackingProject,
		EnvironmentID:          plan.Environment,
		ServiceID:              plan.Service,
		VolumeDirectory:        artifact.GetAuthorizedVolumeDir(),
		ServingVolumeAtCutover: plan.CandidateVolume,
		Volume: change.RetainedPredecessorVolume{
			ID:  original.Target.DataVolumeID,
			Key: original.Target.DataVolumeKey,
		},
		Runtime:            &original.Target,
		ArtifactSHA256:     hex.EncodeToString(checksum[:]),
		ManagedPredecessor: prior,
		Fence: &PostgresFencePresent{ContainerID: stopped.ContainerID, StartedAt: stopped.StartedAt,
			FinishedAt: stopped.FinishedAt, Status: "exited", RestartDisabled: true, Storage: stopped.Storage},
	})
}

func (repository *Repository) preparePostgresReplicationManagedPromotion(
	ctx context.Context,
	ref AttemptRef,
	loaded snapshot,
	selected PostgresReplicationSettlementRuntime,
	terminal workexecution.Attempt,
) (workqueue.Change, *change.ManagedPostgresTopology, error) {
	var zero workqueue.Change
	if selected.Managed == nil {
		return zero, nil, nil
	}
	store, ok := repository.store.(interface {
		workqueue.Store
		Get(context.Context, string) (*keyvalue.GetResult, error)
	})
	if !ok {
		return zero, nil, errs.New(errs.KindInternal, "Managed PostgreSQL Backing Service owner storage is unavailable")
	}
	owners, err := backingrecords.NewRepository(store)
	if err != nil {
		return zero, nil, err
	}
	plan, revision := loaded.state.Plan, loaded.view.Work.ReadRevision
	owner, err := owners.ReadBackupOwner(ctx, plan.BackingProject, revision)
	if err != nil {
		return zero, nil, err
	}
	installed, err := owners.ReadManagedPostgresInstallation(ctx, owner)
	if err != nil {
		return zero, nil, err
	}
	endpoint, err := repository.readManagedPostgresCommittedEndpoint(ctx, ref, revision, loaded)
	if err != nil {
		return zero, nil, err
	}
	raw, err := (proto.MarshalOptions{Deterministic: true}).Marshal(selected.Runtime)
	if err != nil {
		return zero, nil, err
	}
	defer clear(raw)
	artifact, err := (proto.MarshalOptions{Deterministic: true}).Marshal(selected.Runtime.GetCompose())
	if err != nil {
		return zero, nil, err
	}
	defer clear(artifact)
	restartKey := postgresReplicationReplacementRestartedKey(ref.WorkID)
	rows, err := repository.readExact(ctx, revision, restartKey)
	if err != nil {
		return zero, nil, err
	}
	defer keyvalue.ClearValues(rows)
	if rows[0] == nil || rows[0].ModRevision != selected.RestartRev {
		return zero, nil, invalidPostgresReplicationPublication()
	}
	artifactHash, restartHash := sha256.Sum256(artifact), sha256.Sum256(rows[0].Value)
	fragment, err := owners.PrepareManagedPostgresPromotion(ctx, owner, backingrecords.ManagedPostgresPromotionInput{
		PriorReference: installed.Reference,
		PriorRevision:  installed.Revision,
		Plan:           plan,
		Authority:      *selected.Managed,
		Cutover:        loaded.state.Cutover,
		Switch:         endpoint.report,
		Terminal:       terminal,
		RuntimeInput:   raw,
		Serving: backingrecords.ManagedPostgresCommittedServing{
			Witness: environmentprojection.BackingPostgresRestoreWitness{
				AttemptID:     ref.AttemptID,
				GrantRevision: selected.VerifyServingGrantRevision,
				Observation:   selected.RestartGrant.OriginalGrant.Basis.Serving,
			},
			ArtifactSHA256: hex.EncodeToString(artifactHash[:]),
			SwitchProof:    loaded.state.Cutover.Receipts[4].Proof,
			RestartProof:   *terminal.Result,
			RestartPolicy:  selected.Restart.Policy,
			Replication: &backingrecords.ManagedPostgresReplicationRestartEvidence{Grant: selected.RestartGrant,
				Observed: selected.Restart, RecordHash: hex.EncodeToString(restartHash[:])},
		},
		AttemptGuard: keyvalue.Condition{
			Key:         workqueue.AttemptKey(ref.AttemptID),
			ModRevision: loaded.view.Attempt.Revision,
		},
		SwitchGuard: endpoint.guard,
		ServingGuard: keyvalue.Condition{
			Key:         postgresReplicationVerifiedServingKey(ref.WorkID),
			ModRevision: loaded.stateRevision,
		},
		RestartGuard: keyvalue.Condition{Key: restartKey, ModRevision: selected.RestartRev},
	})
	return fragment, &installed.Installation.Topology, err
}

func invalidPostgresReplicationPublication() error {
	return conflict(
		"PostgreSQL runtime change publication differs from its verified replacement or retained predecessor",
	)
}
