package backingchange

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

const mysqlServingPublicationKind = "backing-change-mysql-serving-publication"

type mysqlServingPublication struct {
	Attempt                 AttemptRef          `json:"attempt"`
	ServingProof            workexecution.Input `json:"serving_proof"`
	FenceProof              workexecution.Input `json:"fence_proof"`
	OriginalApplied         []byte              `json:"original_applied,omitempty"`
	OriginalAppliedRevision int64               `json:"original_applied_revision,omitempty"`
	OriginalRuntime         []byte              `json:"original_runtime,omitempty"`
	OriginalAbsence         []byte              `json:"original_absence,omitempty"`
	OriginalDesiredID       string              `json:"original_desired_id"`
	OriginalDesiredRevision int64               `json:"original_desired_revision"`
}

func mysqlServingPublicationKey(workID string) string { return StateKey(workID) + "/mysql-publication" }

// ReadMySQLCommittedServingAssignment permits terminal publication after a
// reconnect without querying the database or granting another host effect.
func (repository *Repository) ReadMySQLCommittedServingAssignment(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	at time.Time,
) (*agentpb.BackingChangeMySQLCommittedServing, error) {
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return nil, err
	}
	if err := loaded.validateRunning(at); err != nil {
		return nil, err
	}
	proof, inputs, _, err := repository.readMySQLServingPublicationInputs(ctx, ref, revision, loaded)
	if err != nil {
		return nil, err
	}
	defer clearInterruptedPostgresServingInputs(inputs)
	report, err := executionplan.EncodeMySQLServingReport(loaded.view.Attempt.Attempt,
		executionplan.MySQLServingWireObservation(proof.Witness.Request))
	if err != nil {
		return nil, err
	}
	ack, err := executionplan.EncodeMySQLServingAck(report, proof.Cutover.Receipts[5], loaded.stateRevision)
	if err != nil {
		return nil, err
	}
	return &agentpb.BackingChangeMySQLCommittedServing{Report: report, Ack: ack}, nil
}

// PublishSuccessfulMySQLRestore atomically publishes the exact verified
// replacement and its Blueprint, finishes native work and releases its locks.
func (repository *Repository) PublishSuccessfulMySQLRestore(
	ctx context.Context,
	authority workqueue.ResumeView,
	compiled environmentprojection.EnvironmentComposeProjection,
	desired workqueue.Change,
	session []keyvalue.Condition,
	at time.Time,
) (keyvalue.TransactionResult, error) {
	publication, err := repository.prepareSuccessfulMySQLRestore(ctx, authority, compiled, desired, at)
	if err != nil {
		return keyvalue.TransactionResult{}, err
	}
	defer keyvalue.ClearMutationValues(publication.Mutations)
	publication.Conditions, err = keyvalue.MergeExactGuards(publication.Conditions, session)
	if err != nil {
		return keyvalue.TransactionResult{}, err
	}
	return repository.work.Commit(ctx, publication)
}

func (repository *Repository) prepareSuccessfulMySQLRestore(ctx context.Context, authority workqueue.ResumeView,
	compiled environmentprojection.EnvironmentComposeProjection, desired workqueue.Change, at time.Time,
) (workqueue.Change, error) {
	if !authority.CurrentExecutor {
		return workqueue.Change{}, conflict(
			"MySQL restore publication after Agent replacement requires fresh serving readback",
		)
	}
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
	proof, inputs, proofGuards, err := repository.readMySQLServingPublicationInputs(ctx, ref, revision, loaded)
	if err != nil {
		return workqueue.Change{}, err
	}
	defer clearInterruptedPostgresServingInputs(inputs)
	return repository.prepareMySQLRestorePublication(
		ctx,
		authority,
		loaded,
		ref,
		compiled,
		desired,
		proof,
		inputs,
		proofGuards,
		at,
	)
}

func (repository *Repository) prepareMySQLRestorePublication(
	ctx context.Context,
	authority workqueue.ResumeView,
	loaded snapshot,
	ref AttemptRef,
	compiled environmentprojection.EnvironmentComposeProjection,
	desired workqueue.Change,
	proof environmentprojection.BackingMySQLRestoreRuntimeReceipt,
	inputs InstanceInputs,
	proofGuards []keyvalue.Condition,
	at time.Time,
) (workqueue.Change, error) {
	if err := validateInstanceRestoreDesiredPublication(compiled, desired, loaded.state.OwnerConditions); err != nil {
		return workqueue.Change{}, err
	}
	locks, err := repository.prepareSuccessfulRelease(ctx, ref, loaded)
	if err != nil {
		return workqueue.Change{}, err
	}
	defer keyvalue.ClearMutationValues(locks.Mutations)
	completion, err := repository.work.ReadCompletionAt(ctx, authority)
	if err != nil {
		return workqueue.Change{}, err
	}
	completion.At = at.UTC()
	completion.Result = workexecution.Completion{
		Outcome:        workexecution.Succeeded,
		EffectsSettled: true,
		Evidence:       proof.Cutover.Receipts[5].Proof,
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
	records, err := repository.prepareMySQLServingRecords(ctx, ref, loaded, inputs, compiled, proof, terminal)
	if err != nil {
		return workqueue.Change{}, err
	}
	defer keyvalue.ClearMutationValues(records.Mutations)
	joined, err := workqueue.JoinChanges(locks, settled, records, desired, workqueue.Change{Conditions: proofGuards},
		workqueue.Change{Conditions: loaded.state.OwnerConditions})
	if err != nil {
		return workqueue.Change{}, err
	}
	joined.Mutations = keyvalue.CloneMutations(joined.Mutations)
	return joined, nil
}

func (repository *Repository) readMySQLServingPublicationInputs(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	loaded snapshot,
) (environmentprojection.BackingMySQLRestoreRuntimeReceipt, InstanceInputs, []keyvalue.Condition, error) {
	var zero environmentprojection.BackingMySQLRestoreRuntimeReceipt
	progress, plan := loaded.state.Cutover, loaded.state.Plan
	if plan.Mode != change.Direct || plan.Operation != change.RestoreInstance || progress.Pending != nil ||
		len(progress.Receipts) != 6 {
		return zero, InstanceInputs{}, nil, invalidMySQLVerifyServing()
	}
	endpoint, err := repository.readMySQLDirectEndpoint(ctx, ref, revision, loaded)
	if err != nil {
		return zero, InstanceInputs{}, nil, err
	}
	serving := progress.Receipts[5]
	witness, sequenceRevision, guards, err := readMySQLCommittedReceipt[storedMySQLVerifyServing](
		ctx,
		repository,
		ref,
		revision,
		serving,
		mysqlVerifyServingKey(ref.WorkID),
		mysqlVerifyServingKind,
	)
	if err != nil {
		return zero, InstanceInputs{}, nil, err
	}
	request := witness.Request
	if AttemptRef(witness.Attempt) != ref || sequenceRevision != loaded.stateRevision ||
		request.GrantRevision != guards[2].ModRevision ||
		request.Grant != serving.Effect ||
		!matchesMySQLVerifyServingEffect(request.Grant, endpoint.Receipt) ||
		request.GrantRevision <= endpoint.Revision ||
		request.ServerUUID != endpoint.Request.Started.Started.Prepared.Storage.ServerUUID ||
		request.ObservedAt.Before(endpoint.Request.ObservedAt) {
		return zero, InstanceInputs{}, nil, invalidMySQLVerifyServing()
	}
	inputs, inputGuard, err := repository.readInstanceInputs(ctx, ref, revision, loaded)
	if err != nil {
		return zero, InstanceInputs{}, nil, err
	}
	checkpoint := loaded.view.Checkpoint.Record
	if checkpoint == nil {
		clearInterruptedPostgresServingInputs(inputs)
		return zero, InstanceInputs{}, nil, invalidMySQLVerifyServing()
	}
	access, err := repository.readMySQLServingAccess(
		ctx,
		ref,
		revision,
		loaded,
		endpoint,
		inputs,
		request,
		checkpoint.RecordedAt,
	)
	if err != nil {
		clearInterruptedPostgresServingInputs(inputs)
		return zero, InstanceInputs{}, nil, err
	}
	defer access.Clear()
	if access.ProofRevision != request.AccessProofRevision ||
		(access.ProofRevision == 0) != (len(inputs.Access) == 0) ||
		access.ProofRevision >= sequenceRevision ||
		access.ProofRevision > 0 && request.ObservedAt.Before(access.VerifiedAt) {
		clearInterruptedPostgresServingInputs(inputs)
		return zero, InstanceInputs{}, nil, invalidMySQLVerifyServing()
	}
	guards, err = keyvalue.MergeExactGuards(append(guards, inputGuard), access.Conditions)
	if err != nil {
		clearInterruptedPostgresServingInputs(inputs)
		return zero, InstanceInputs{}, nil, err
	}
	return environmentprojection.BackingMySQLRestoreRuntimeReceipt{
		Plan: plan, Cutover: progress, Witness: witness, Runtime: inputs.Runtime,
		Candidate: endpoint.Request.Started.Started.Prepared.Candidate,
	}, inputs, guards, nil
}

func (repository *Repository) prepareMySQLServingRecords(
	ctx context.Context,
	ref AttemptRef,
	loaded snapshot,
	inputs InstanceInputs,
	compiled environmentprojection.EnvironmentComposeProjection,
	proof environmentprojection.BackingMySQLRestoreRuntimeReceipt,
	terminal workexecution.Attempt,
) (workqueue.Change, error) {
	plan, revision := proof.Plan, loaded.view.Work.ReadRevision
	runtime, prior, err := inputs.validate(plan, ref.Executor.HostID)
	if err != nil {
		return workqueue.Change{}, err
	}
	if compiled.BackingRuntime != nil || compiled.EnvironmentID != plan.Environment ||
		compiled.RevisionID != terminal.TaskID ||
		compiled.RenderGeneration != runtime.GetRenderGeneration() ||
		len(compiled.DesiredServices) != 1 ||
		compiled.DesiredServices[0].Desired.ID != plan.Service ||
		compiled.DesiredServices[0].Desired.Image != runtime.GetImageReference() {
		return workqueue.Change{}, invalidMySQLVerifyServing()
	}
	appliedKey, historyKey := environmentprojection.EnvironmentComposeProjectionStorageKey(
		plan.Environment,
	), mysqlServingPublicationKey(
		ref.WorkID,
	)
	values, err := repository.readExact(ctx, revision, appliedKey, historyKey)
	if err != nil {
		return workqueue.Change{}, err
	}
	defer keyvalue.ClearValues(values)
	if values[1] != nil {
		return workqueue.Change{}, invalidMySQLVerifyServing()
	}
	baseline, found, err := blueprints.ReadCurrentDesiredInput(ctx, repository.store, plan.Environment, revision)
	if err != nil {
		return workqueue.Change{}, err
	}
	if !found || baseline.Record.RevisionID == compiled.RevisionID {
		return workqueue.Change{}, invalidMySQLVerifyServing()
	}
	priorRootKey := blueprints.EnvironmentBlueprintRootKey(plan.Environment, baseline.Record.RevisionID)
	priorRoot, err := repository.readExact(ctx, revision, priorRootKey)
	if err != nil {
		return workqueue.Change{}, err
	}
	defer keyvalue.ClearValues(priorRoot)
	if priorRoot[0] == nil {
		return workqueue.Change{}, invalidMySQLVerifyServing()
	}
	history := mysqlServingPublication{
		Attempt:                 ref,
		ServingProof:            *terminal.Result,
		FenceProof:              proof.Cutover.Receipts[1].Proof,
		OriginalRuntime:         inputs.PriorRuntime,
		OriginalAbsence:         inputs.PriorAbsence,
		OriginalDesiredID:       baseline.Record.RevisionID,
		OriginalDesiredRevision: priorRoot[0].ModRevision,
	}
	if applied := values[0]; applied != nil {
		previous, err := environmentprojection.DecodeEnvironmentComposeProjectionStorage(applied.Value)
		if err != nil || previous.EnvironmentID != plan.Environment || len(previous.DesiredServices) != 1 ||
			previous.DesiredServices[0].Desired.ID != plan.Service || previous.DesiredServices[0].Desired.Adapter != string(change.MySQL) ||
			previous.DesiredServices[0].Desired.Name != compiled.DesiredServices[0].Desired.Name {
			return workqueue.Change{}, invalidMySQLVerifyServing()
		}
		digest := sha256.Sum256(previous.ComposeArtifact)
		if prior.Runtime != nil && (applied.ModRevision != prior.Runtime.ServingRevision ||
			hex.EncodeToString(digest[:]) != prior.Runtime.AppliedArtifactSHA256) {
			return workqueue.Change{}, invalidMySQLVerifyServing()
		}
		history.OriginalAppliedRevision, history.OriginalApplied = applied.ModRevision, applied.Value
	} else if prior.Runtime != nil {
		return workqueue.Change{}, invalidMySQLVerifyServing()
	}
	artifactDigest := sha256.Sum256(compiled.ComposeArtifact)
	compiled.BackingRuntime = &environmentprojection.BackingRuntimeReceipt{
		ServiceID: plan.Service, Adapter: string(change.MySQL), ArtifactSHA256: hex.EncodeToString(artifactDigest[:]),
		LocalImageID: "sha256:" + hex.EncodeToString(runtime.GetLocalImageIdSha256()), Attempt: terminal,
		Checkpoint: *loaded.view.Checkpoint.Record, RenderGeneration: runtime.GetRenderGeneration(),
		AcknowledgedAt: *terminal.FinishedAt, MySQLRestore: &proof,
	}
	applied, err := environmentprojection.EncodeEnvironmentComposeProjectionStorage(compiled)
	if err != nil {
		return workqueue.Change{}, err
	}
	retained, err := encode(mysqlServingPublicationKind, history)
	if err != nil {
		clear(applied)
		return workqueue.Change{}, err
	}
	return workqueue.Change{
		Conditions: []keyvalue.Condition{{Key: appliedKey, ModRevision: history.OriginalAppliedRevision},
			{Key: historyKey}, {Key: priorRootKey, ModRevision: history.OriginalDesiredRevision}},
		Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: appliedKey, Value: applied},
			{Type: keyvalue.MutationPut, Key: historyKey, Value: retained}},
	}, nil
}
