package backingchange

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingpostgresrelease"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingpostgresruntime"
	backingrecords "github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

const postgresServingPublicationKind = "backing-change-postgres-serving-publication"

// PostgresServingPublication retains only the original runtime/projection and
// lineage references. The current generation lives in the standard owners.
type PostgresServingPublication struct {
	Attempt                 AttemptRef          `json:"attempt"`
	OriginalPostgres        []byte              `json:"original_postgres,omitempty"`
	OriginalApplied         []byte              `json:"original_applied,omitempty"`
	OriginalRuntime         []byte              `json:"original_runtime,omitempty"`
	OriginalAbsence         []byte              `json:"original_absence,omitempty"`
	ServiceID               string              `json:"service_id"`
	ServingProof            workexecution.Input `json:"serving_proof"`
	OriginalPostgresRev     int64               `json:"original_postgres_revision,omitempty"`
	OriginalAppliedRev      int64               `json:"original_applied_revision,omitempty"`
	OriginalDesiredID       string              `json:"original_desired_id"`
	OriginalDesiredRev      int64               `json:"original_desired_revision"`
	ReplacementAccessSHA256 string              `json:"replacement_access_sha256,omitempty"`
}

func PostgresServingPublicationKey(workID string) string {
	return StateKey(workID) + "/postgres-publication"
}

// PrepareSuccessfulPostgresRestore joins the verified serving proof, terminal
// native settlement, both standard runtime records, and original rollback
// ancestry and the compiled reviewed desired revision. This method never
// mutates the host or store.
func (repository *Repository) PrepareSuccessfulPostgresRestore(ctx context.Context, authority workqueue.ResumeView,
	compiled environmentprojection.EnvironmentComposeProjection, desired workqueue.Change, at time.Time,
) (workqueue.Change, error) {
	attempt, revision := authority.Attempt.Attempt, authority.Work.ReadRevision
	ref := AttemptRef{
		TaskID:    attempt.TaskID,
		WorkID:    attempt.WorkItemID,
		AttemptID: attempt.ID,
		Executor:  attempt.Executor,
	}
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return workqueue.Change{}, err
	}
	if err := validateBackingSettlementAuthority(authority, loaded.view); err != nil {
		return workqueue.Change{}, err
	}
	plan := loaded.state.Plan
	if plan.Operation != change.RestoreInstance && plan.Operation != change.ReplaceWithDatabase ||
		(plan.Mode != change.Direct && plan.Mode != change.Managed) {
		return workqueue.Change{}, conflict("PostgreSQL serving settlement requires the exact instance restore")
	}
	witness, serving, proofGuards, err := repository.readVerifiedPostgresServing(ctx, ref, revision, loaded)
	if err != nil {
		return workqueue.Change{}, err
	}
	locks, err := repository.prepareSuccessfulRelease(ctx, ref, loaded)
	if err != nil {
		return workqueue.Change{}, err
	}
	defer keyvalue.ClearMutationValues(locks.Mutations)
	inputs, inputGuards, managed, err := repository.readPostgresPublicationInputs(ctx, ref, revision, loaded)
	if err != nil {
		return workqueue.Change{}, err
	}
	defer clearInterruptedPostgresServingInputs(inputs)
	accessGuards, err := repository.postgresServingConsumerAccess(ctx, ref, revision, loaded, inputs, witness,
		serving.Effect.After, loaded.stateRevision)
	if err != nil {
		return workqueue.Change{}, err
	}
	additionalVolumes := len(compiled.Volumes) > 1
	if err := validateInstanceRestoreDesiredVolumePublication(compiled, desired, loaded.state.OwnerConditions, additionalVolumes); err != nil {
		return workqueue.Change{}, err
	}
	completion, err := repository.work.ReadCompletionAt(ctx, authority)
	if err != nil {
		return workqueue.Change{}, err
	}
	completion.At = at.UTC()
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
	var replacement workqueue.Change
	var replacementSHA256 string
	if plan.Operation == change.ReplaceWithDatabase {
		replacement, replacementSHA256, err = repository.preparePostgresReplacementAccess(
			ctx,
			ref,
			revision,
			loaded,
			inputs,
		)
		if err != nil {
			return workqueue.Change{}, err
		}
		defer keyvalue.ClearMutationValues(replacement.Mutations)
	}
	records, err := repository.preparePostgresServingRecords(
		ctx,
		ref,
		revision,
		loaded,
		inputs,
		managed,
		compiled,
		desired,
		witness,
		terminal,
		replacementSHA256,
	)
	if err != nil {
		return workqueue.Change{}, err
	}
	defer keyvalue.ClearMutationValues(records.Mutations)
	retained, err := repository.preparePostgresForwardRetentionOwner(ctx, ref, loaded, inputs, managed, terminal)
	if err != nil {
		return workqueue.Change{}, err
	}
	defer keyvalue.ClearMutationValues(retained.Mutations)
	var promotion workqueue.Change
	if managed != nil {
		promotion, err = repository.prepareManagedPostgresServingPromotion(
			ctx,
			ref,
			loaded,
			inputs,
			managed,
			witness,
			terminal,
		)
		if err != nil {
			return workqueue.Change{}, err
		}
		defer keyvalue.ClearMutationValues(promotion.Mutations)
	}
	guards := workqueue.Change{Conditions: append(append(proofGuards, inputGuards...), accessGuards...)}
	joined, err := workqueue.JoinChanges(locks, settled, records, desired, retained, promotion, replacement, guards,
		workqueue.Change{Conditions: loaded.state.OwnerConditions})
	if err != nil {
		return workqueue.Change{}, err
	}
	joined.Mutations = keyvalue.CloneMutations(joined.Mutations)
	return joined, nil
}

type managedPostgresPublicationInputs struct {
	authority change.ManagedEndpointAuthority
	prior     change.ManagedPostgresTopology
	absence   *change.ManagedPostgresPredecessorAbsence
	runtime   *agentpb.BackingInstanceRuntime
}

// ReadManagedPostgresSettlementRuntime opens the immutable runtime only for
// the authenticated result view and its already committed serving receipt.
func (repository *Repository) ReadManagedPostgresSettlementRuntime(ctx context.Context, authority workqueue.ResumeView,
	proof workexecution.Input,
) (*agentpb.BackingInstanceRuntime, *change.ManagedEndpointAuthority, error) {
	attempt := authority.Attempt.Attempt
	ref := AttemptRef{
		TaskID:    attempt.TaskID,
		WorkID:    attempt.WorkItemID,
		AttemptID: attempt.ID,
		Executor:  attempt.Executor,
	}
	loaded, err := repository.load(ctx, ref, authority.Work.ReadRevision)
	if err != nil {
		return nil, nil, err
	}
	if err := validateBackingSettlementAuthority(authority, loaded.view); err != nil {
		return nil, nil, err
	}
	if loaded.state.Plan.Mode != change.Managed {
		return nil, nil, invalidManagedPostgresInstanceInputs()
	}
	_, receipt, _, err := repository.readVerifiedPostgresServing(ctx, ref, authority.Work.ReadRevision, loaded)
	if err != nil {
		return nil, nil, err
	}
	if receipt.Proof != proof {
		return nil, nil, conflict("Managed PostgreSQL settlement differs from its verified serving receipt")
	}
	inputs, _, managed, err := repository.readPostgresPublicationInputs(ctx, ref, authority.Work.ReadRevision, loaded)
	if err != nil {
		return nil, nil, err
	}
	defer clearInterruptedPostgresServingInputs(inputs)
	return managed.runtime, &managed.authority, nil
}

func (repository *Repository) readPostgresPublicationInputs(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	loaded snapshot,
) (
	InstanceInputs, []keyvalue.Condition, *managedPostgresPublicationInputs, error,
) {
	if loaded.state.Plan.Mode == change.Direct {
		inputs, guard, err := repository.readInstanceInputs(ctx, ref, revision, loaded)
		return inputs, []keyvalue.Condition{guard}, nil, err
	}
	inputs, guards, err := repository.readSealedManagedPostgresInstanceInputs(ctx, ref, revision, loaded)
	if err != nil {
		return InstanceInputs{}, nil, nil, err
	}
	authority, approved, _, err := repository.loadManagedEndpointAuthority(ctx, ref, revision, loaded)
	if err == nil {
		plan := loaded.state.Plan
		var managed managedPostgresPublicationInputs
		managed.authority = authority
		managed.runtime, err = executionplan.OpenManagedPostgresPreparation(
			plan,
			authority,
			approved,
			ref.Executor.HostID,
			inputs.Runtime,
		)
		if err == nil {
			var prior executionplan.ManagedPostgresPrior
			prior, err = executionplan.OpenManagedPostgresRestorePrior(
				inputs.PriorRuntime,
				inputs.PriorAbsence,
				plan,
				authority,
				managed.runtime.GetCompose().GetAuthorizedVolumeDir(),
			)
			if err == nil {
				managed.prior, managed.absence = prior.Topology, prior.Absence
				return inputs, guards, &managed, nil
			}
		}
	}
	clearInterruptedPostgresServingInputs(inputs)
	return InstanceInputs{}, nil, nil, err
}

func (repository *Repository) prepareManagedPostgresServingPromotion(
	ctx context.Context,
	ref AttemptRef,
	loaded snapshot,
	inputs InstanceInputs,
	managed *managedPostgresPublicationInputs,
	witness storedPostgresServing,
	terminal workexecution.Attempt,
) (workqueue.Change, error) {
	plan, revision := loaded.state.Plan, loaded.view.Work.ReadRevision
	endpoint, err := repository.readManagedPostgresCommittedEndpoint(ctx, ref, revision, loaded)
	if err != nil {
		return workqueue.Change{}, err
	}
	if endpoint.started != witness.Observation.Candidate {
		return workqueue.Change{}, conflict("Managed PostgreSQL serving observation changed after the endpoint switch")
	}
	restart, err := repository.ReadManagedPostgresRestartPolicy(ctx, ref, revision)
	if err != nil {
		return workqueue.Change{}, err
	}
	if restart.Receipt == nil || restart.ReceiptGuard.Key != ManagedPostgresRestartPolicyReceiptKey(ref.WorkID) ||
		restart.Basis.Serving != witness.Observation || restart.Basis.ServingRevision != loaded.stateRevision ||
		restart.Basis.SwitchProof != loaded.state.Cutover.Receipts[4].Proof || restart.Basis.EndpointEpoch != endpoint.report.Observation.ActiveGeneration ||
		restart.Basis.Policy != managed.prior.Primary.RestartPolicy || restart.Receipt.Observed.Policy != restart.Basis.Policy ||
		terminal.FinishedAt == nil || restart.Receipt.Observed.Serving.ObservedAt.After(*terminal.FinishedAt) {
		return workqueue.Change{}, conflict(
			"Managed PostgreSQL serving publication requires the exact promoted restart policy",
		)
	}
	store, ok := repository.store.(interface {
		workqueue.Store
		Get(context.Context, string) (*keyvalue.GetResult, error)
	})
	if !ok {
		return workqueue.Change{}, errs.New(
			errs.KindInternal,
			"Managed PostgreSQL Backing Service owner storage is unavailable",
		)
	}
	owners, err := backingrecords.NewRepository(store)
	if err != nil {
		return workqueue.Change{}, err
	}
	owner, err := owners.ReadBackupOwner(ctx, plan.BackingProject, revision)
	if err != nil {
		return workqueue.Change{}, err
	}
	installed, err := owners.ReadManagedPostgresInstallation(ctx, owner)
	if err != nil {
		return workqueue.Change{}, err
	}
	if installed.Installation.Topology != managed.prior ||
		managed.absence != nil && managed.absence.Installation != installed.Reference {
		return workqueue.Change{}, conflict(
			"Managed PostgreSQL serving publication changed the reviewed retained primary",
		)
	}
	artifact, err := (proto.MarshalOptions{Deterministic: true}).Marshal(managed.runtime.GetCompose())
	if err != nil {
		return workqueue.Change{}, err
	}
	digest := sha256.Sum256(artifact)
	promotion, err := owners.PrepareManagedPostgresPromotion(ctx, owner, backingrecords.ManagedPostgresPromotionInput{
		PriorReference: installed.Reference, PriorRevision: installed.Revision, Plan: plan, Authority: managed.authority,
		Cutover: loaded.state.Cutover, Switch: endpoint.report, Terminal: terminal, RuntimeInput: inputs.Runtime,
		PriorAbsence: inputs.PriorAbsence,
		Serving: backingrecords.ManagedPostgresCommittedServing{
			Witness:     witness,
			SwitchProof: loaded.state.Cutover.Receipts[4].Proof,
			ArtifactSHA256: hex.EncodeToString(
				digest[:],
			),
			RestartPolicy: restart.Basis.Policy,
			RestartProof:  restart.ReceiptProof,
		},
		AttemptGuard: keyvalue.Condition{
			Key:         workqueue.AttemptKey(ref.AttemptID),
			ModRevision: loaded.view.Attempt.Revision,
		},
		SwitchGuard: endpoint.guard, ServingGuard: keyvalue.Condition{Key: postgresServingKey(ref.WorkID), ModRevision: loaded.stateRevision},
		RestartGuard: restart.ReceiptGuard,
	})
	if err != nil {
		return workqueue.Change{}, err
	}
	promotion.Conditions, err = JoinPostgresCredentialReadConditions(
		promotion.Conditions,
		endpoint.guards,
		restart.Conditions,
	)
	if err != nil {
		keyvalue.ClearMutationValues(promotion.Mutations)
		return workqueue.Change{}, err
	}
	return promotion, nil
}

// Match the authenticated result view to the same fixed native snapshot. A
// retained receipt can settle verified results only. It cannot grant an effect.
func validateBackingSettlementAuthority(authority, saved workqueue.ResumeView) error {
	if !authority.CanSettleResult() || !saved.ActiveAttempt || !authority.ActiveAttempt ||
		saved.ExecutorRevision <= 0 ||
		authority.CurrentExecutor != saved.CurrentExecutor ||
		authority.ExecutorRevision != saved.ExecutorRevision ||
		authority.Work.ReadRevision != saved.Work.ReadRevision ||
		authority.Work.Item.Revision != saved.Work.Item.Revision ||
		authority.Work.Task.Revision != saved.Work.Task.Revision ||
		authority.Attempt.Revision != saved.Attempt.Revision ||
		authority.Checkpoint.Revision != saved.Checkpoint.Revision ||
		!workexecution.SameAssignment(authority.Attempt.Attempt, saved.Attempt.Attempt) ||
		saved.Work.Item.Item.Phase != workexecution.Running ||
		saved.Work.Task.Task.Stop != nil ||
		saved.Attempt.Attempt.FinishedAt != nil {
		return conflict("Backing Service settlement no longer owns the exact active attempt")
	}
	return nil
}

func (repository *Repository) preparePostgresServingRecords(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	loaded snapshot,
	inputs InstanceInputs,
	managed *managedPostgresPublicationInputs,
	compiled environmentprojection.EnvironmentComposeProjection,
	desired workqueue.Change,
	witness storedPostgresServing,
	terminal workexecution.Attempt,
	replacementSHA256 string,
) (workqueue.Change, error) {
	plan := loaded.state.Plan
	var runtime *agentpb.BackingInstanceRuntime
	if managed != nil {
		runtime = managed.runtime
	} else {
		var err error
		runtime, err = executionplan.OpenBackingInstanceRuntime(inputs.Runtime, plan)
		if err != nil {
			return workqueue.Change{}, err
		}
	}
	artifact := runtime.GetCompose()
	artifactBytes, err := (proto.MarshalOptions{Deterministic: true}).Marshal(artifact)
	if err != nil || !bytes.Equal(artifactBytes, compiled.ComposeArtifact) || compiled.BackingRuntime != nil ||
		compiled.EnvironmentID != plan.Environment || compiled.RevisionID != terminal.TaskID || compiled.RenderGeneration != runtime.GetRenderGeneration() ||
		len(compiled.DesiredServices) != 1 || compiled.DesiredServices[0].Desired.ID != plan.Service ||
		compiled.DesiredServices[0].Desired.Image != runtime.GetImageReference() || loaded.view.Checkpoint.Record == nil {
		return workqueue.Change{}, conflict(
			"PostgreSQL serving publication differs from the compiled reviewed projection",
		)
	}
	postgresKey := backingpostgresruntime.Key(plan.Environment, plan.Service)
	appliedKey := environmentprojection.EnvironmentComposeProjectionStorageKey(plan.Environment)
	releaseKey := backingpostgresrelease.Key(plan.Environment, plan.Service)
	publicationKey := PostgresServingPublicationKey(ref.WorkID)
	values, err := repository.readExact(ctx, revision, postgresKey, appliedKey, releaseKey, publicationKey)
	if err != nil {
		return workqueue.Change{}, err
	}
	defer keyvalue.ClearValues(values)
	if values[2] == nil || values[3] != nil {
		return workqueue.Change{}, conflict(
			"PostgreSQL serving publication lacks its managed tool release or already exists",
		)
	}
	workload := artifact.GetServices()[0]
	release, err := backingpostgresrelease.Decode(values[2].Value)
	if err != nil || release.EnvironmentID != plan.Environment || release.ServiceID != plan.Service ||
		release.Release.Image != workload.GetPostgresToolsImage() {
		return workqueue.Change{}, conflict("PostgreSQL serving publication changed its managed tool release")
	}
	var rollback PostgresServingPublication
	if managed == nil {
		rollback, err = postgresPublicationRollback(
			ref,
			loaded,
			inputs,
			compiled,
			values[0],
			values[1],
			runtime.GetCompose().GetAuthorizedVolumeDir(),
		)
	} else {
		rollback, err = managedPostgresPublicationRollback(ref, loaded, inputs, compiled, managed.prior, values[0], values[1])
	}
	if err != nil {
		return workqueue.Change{}, err
	}
	previousDesired, found, err := blueprints.ReadCurrentDesiredInput(ctx, repository.store, plan.Environment, revision)
	if err != nil {
		return workqueue.Change{}, err
	}
	if !found || previousDesired.Record.RevisionID == compiled.RevisionID {
		return workqueue.Change{}, conflict("PostgreSQL serving publication lost the predecessor Blueprint")
	}
	previousRoot := blueprints.EnvironmentBlueprintRootKey(plan.Environment, previousDesired.Record.RevisionID)
	root, err := repository.readExact(ctx, revision, previousRoot)
	if err != nil {
		return workqueue.Change{}, err
	}
	defer keyvalue.ClearValues(root)
	if root[0] == nil {
		return workqueue.Change{}, conflict("PostgreSQL serving publication lost the predecessor Blueprint revision")
	}
	var volumeGuards []keyvalue.Condition
	if plan.Mode == change.Direct && plan.Operation.ReplacesFromRecoveryPoint() {
		prior, priorErr := executionplan.OpenBackingInstancePriorForRuntime(
			inputs.PriorRuntime,
			inputs.PriorAbsence,
			plan,
			ref.Executor.HostID,
			artifact,
		)
		if priorErr != nil {
			return workqueue.Change{}, priorErr
		}
		var priorVolume change.RetainedPredecessorVolume
		switch {
		case prior.Runtime != nil:
			priorVolume = change.RetainedPredecessorVolume{
				ID:  prior.Runtime.Target.DataVolumeID,
				Key: prior.Runtime.Target.DataVolumeKey,
			}
		case prior.Absence != nil && prior.Absence.RetainedVolume != nil:
			priorVolume = *prior.Absence.RetainedVolume
		}
		volumeGuards, err = repository.validatePostgresRestoreVolumeDeclarations(
			ctx,
			plan,
			priorVolume,
			"",
			artifact,
			compiled,
			desired,
			previousDesired.Record,
			revision,
		)
		if err != nil {
			return workqueue.Change{}, err
		}
	} else if plan.Mode == change.Managed {
		primary := managed.prior.Primary
		priorVolume := change.RetainedPredecessorVolume{ID: primary.DataVolumeID, Key: primary.DataVolumeKey}
		volumeGuards, err = repository.validatePostgresRestoreVolumeDeclarations(ctx, plan, priorVolume, managed.authority.CandidateServiceID,
			artifact, compiled, desired, previousDesired.Record, revision)
		if err != nil {
			return workqueue.Change{}, err
		}
	}
	if plan.Operation == change.ReplaceWithDatabase {
		if err := validateLogicalPostgresReplacementVolumes(plan, compiled, values[1]); err != nil {
			return workqueue.Change{}, err
		}
	}
	rollback.OriginalDesiredID, rollback.OriginalDesiredRev = previousDesired.Record.RevisionID, root[0].ModRevision
	rollback.ReplacementAccessSHA256 = replacementSHA256
	artifactDigest, releaseDigest := sha256.Sum256(artifactBytes), sha256.Sum256(values[2].Value)
	compiled.BackingRuntime = &environmentprojection.BackingRuntimeReceipt{
		ServiceID: plan.Service, Adapter: "postgres", ArtifactSHA256: hex.EncodeToString(artifactDigest[:]),
		LocalImageID: witness.Observation.Candidate.Prepared.LocalImageID, ManagedReleaseSHA256: hex.EncodeToString(releaseDigest[:]),
		Attempt: terminal, Checkpoint: *loaded.view.Checkpoint.Record, RenderGeneration: runtime.GetRenderGeneration(),
		AcknowledgedAt: *terminal.FinishedAt, Restore: &environmentprojection.BackingRestoreRuntimeReceipt{
			Plan: plan, Cutover: loaded.state.Cutover, Witness: witness, ImageReference: runtime.ImageReference, Files: runtime.Files},
	}
	if managed != nil {
		compiled.BackingRuntime.Restore.ManagedEndpoint = &managed.authority
	}
	current, err := backingpostgresruntime.FromRestore(compiled)
	if err != nil {
		return workqueue.Change{}, err
	}
	postgres, err := backingpostgresruntime.Encode(current)
	if err != nil {
		return workqueue.Change{}, err
	}
	applied, err := environmentprojection.EncodeEnvironmentComposeProjectionStorage(compiled)
	if err != nil {
		clear(postgres)
		return workqueue.Change{}, err
	}
	history, err := encode(postgresServingPublicationKind, rollback)
	if err != nil {
		clear(postgres)
		clear(applied)
		return workqueue.Change{}, err
	}
	return workqueue.Change{
		Conditions: append(
			volumeGuards,
			keyvalue.Condition{Key: previousRoot, ModRevision: rollback.OriginalDesiredRev},
			keyvalue.Condition{Key: postgresKey, ModRevision: rollback.OriginalPostgresRev},
			keyvalue.Condition{Key: appliedKey, ModRevision: rollback.OriginalAppliedRev},
			keyvalue.Condition{
				Key:         releaseKey,
				ModRevision: values[2].ModRevision,
			},
			keyvalue.Condition{Key: publicationKey},
		),
		Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: postgresKey, Value: postgres},
			{
				Type:  keyvalue.MutationPut,
				Key:   appliedKey,
				Value: applied,
			}, {Type: keyvalue.MutationPut, Key: publicationKey, Value: history}},
	}, nil
}
