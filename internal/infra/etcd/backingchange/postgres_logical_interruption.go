package backingchange

import (
	"bytes"
	"context"
	"strconv"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// InterruptedPostgresLogicalCandidate is read-only inspection authority for the
// original private launch. The predecessor proof is available after observation
// for checking the cleanup boundary, without granting an incumbent effect.
type InterruptedPostgresLogicalCandidate struct {
	Change                 workqueue.Change
	Forward                workexecution.Attempt
	Replacement            workexecution.Identity
	Plan                   change.Plan
	CandidateGrant         change.Effect
	CandidateGrantRevision int64
	Launch                 *agentpb.BackingChangeCandidateLaunch
	LaunchRevision         int64
	RestoreArtifact        []byte
	RuntimeInput           []byte
	PriorRuntime           []byte
	ManagedEndpoint        *change.ManagedEndpointAuthority
	ManagedEndpointInput   workexecution.Input
	Import                 *executionplan.PostgresRecoveryObservation
	ImportRevision         int64
	Observation            executionplan.InterruptedPostgresLogicalCandidateObservation
	ObservationRevision    int64
	ObservationEvidence    workexecution.Input
	binding                postgresLogicalInterruptionBinding
}

type postgresLogicalInterruptionBinding struct {
	Attempt                AttemptRef             `json:"attempt"`
	Replacement            workexecution.Identity `json:"replacement"`
	ReplacementProcess     [16]byte               `json:"replacement_process"`
	ExecutorRevision       int64                  `json:"executor_revision"`
	Plan                   workexecution.Input    `json:"plan"`
	CandidateGrantRevision int64                  `json:"candidate_grant_revision"`
	LaunchRevision         int64                  `json:"launch_revision"`
	ImportRevision         int64                  `json:"import_revision"`
	ManagedEndpointInput   workexecution.Input    `json:"managed_endpoint_input,omitzero"`
}

func postgresLogicalInterruptionObservationKey(ref AttemptRef, actor workexecution.Identity) string {
	return StateKey(ref.WorkID) + "/interrupted-postgres-logical/" + ref.AttemptID + "/observation/" +
		strconv.FormatUint(actor.Generation, 10)
}

func (repository *Repository) ReadInterruptedPostgresLogicalCandidate(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	replacement workexecution.Identity,
	at time.Time,
) (InterruptedPostgresLogicalCandidate, error) {
	var zero InterruptedPostgresLogicalCandidate
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	view, plan, cutover := loaded.view, loaded.state.Plan, loaded.state.Cutover
	attempt := view.Attempt.Attempt
	if view.CurrentExecutor || !view.ActiveAttempt || view.ExecutorRevision <= 0 ||
		replacement.Validate() != nil || replacement.Executor != workexecution.Agent || replacement.HostID != ref.Executor.HostID ||
		replacement.Generation <= ref.Executor.Generation || view.Work.Item.Item.Phase != workexecution.Running ||
		attempt.StartedAt == nil || attempt.FinishedAt != nil || view.Work.Task.Task.Action != workexecution.ActionRestore ||
		plan.Operation != change.ReplaceWithDatabase || (plan.Mode != change.Direct && plan.Mode != change.Managed) ||
		plan.PriorRuntime == nil || len(cutover.Receipts) != 0 || cutover.Pending == nil || cutover.Pending.Step != change.VerifyCandidate ||
		cutover.Pending.Sequence != 1 || view.Checkpoint.Record == nil ||
		!recordcodec.IsCanonicalUTC(at) || at.Before(attempt.Deadline) || at.Before(view.Checkpoint.Record.RecordedAt) {
		return zero, invalidPostgresLogicalInterruption()
	}
	inputs, inputGuards, endpoint, endpointInput, err := repository.readPostgresInterruptedCleanupInputs(
		ctx,
		ref,
		revision,
		loaded,
	)
	if err != nil {
		return zero, err
	}
	defer clearInterruptedPostgresServingInputs(inputs)
	history, err := repository.readPostgresLogicalInterruptionHistory(
		ctx,
		ref,
		loaded,
		inputs,
		endpoint,
		endpointInput,
		at,
	)
	if err != nil {
		return zero, err
	}
	executorKey := workqueue.ExecutorKey(replacement)
	rows, err := repository.readExact(ctx, revision, executorKey)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	executor, err := openPostgresCleanupExecutor(rows[0], executorKey, view.ExecutorRevision, replacement)
	if err != nil {
		return zero, err
	}
	if !executor.BackingPostgresLogicalInterruption {
		return zero, invalidPostgresLogicalInterruption()
	}
	guards := append(loaded.guards(ref), inputGuards...)
	guards = append(
		append(guards, history.guards...),
		keyvalue.Condition{Key: executorKey, ModRevision: view.ExecutorRevision},
	)
	guards, err = repository.readPostgresLogicalInterruptionOwnership(ctx, loaded, guards)
	if err != nil {
		return zero, err
	}
	scope := InterruptedPostgresLogicalCandidate{
		Change: workqueue.Change{Conditions: guards}, Forward: attempt, Replacement: replacement, Plan: plan,
		CandidateGrant: *cutover.Pending, CandidateGrantRevision: loaded.stateRevision,
		Launch: history.launch, LaunchRevision: history.launchRevision,
		ManagedEndpoint: endpoint, ManagedEndpointInput: endpointInput,
		Import: history.imported, ImportRevision: history.importRevision,
		binding: postgresLogicalInterruptionBinding{
			Attempt: ref, Replacement: replacement, ReplacementProcess: executor.ProcessGeneration,
			ExecutorRevision: view.ExecutorRevision, Plan: cutover.Plan, CandidateGrantRevision: loaded.stateRevision,
			LaunchRevision: history.launchRevision, ImportRevision: history.importRevision, ManagedEndpointInput: endpointInput,
		},
	}
	if err := repository.readPostgresLogicalInterruptionObservation(ctx, revision, &scope, at); err != nil {
		return zero, err
	}
	scope.RestoreArtifact, scope.RuntimeInput = bytes.Clone(inputs.Artifact), bytes.Clone(inputs.Runtime)
	if scope.ObservationRevision > 0 {
		scope.PriorRuntime = bytes.Clone(inputs.PriorRuntime)
	}
	return scope, nil
}

func (repository *Repository) readPostgresLogicalInterruptionOwnership(ctx context.Context, loaded snapshot,
	guards []keyvalue.Condition,
) ([]keyvalue.Condition, error) {
	if loaded.state.Plan.Mode == change.Direct {
		return repository.readPostgresRetirementOwnership(ctx, loaded, guards)
	}
	claims, err := repository.readPostgresCleanupResourceClaims(ctx, loaded.view.Work)
	if err != nil {
		return nil, err
	}
	return repository.readInstanceOwnerGuards(ctx, loaded, append(guards, claims...))
}

func invalidPostgresLogicalInterruption() error {
	return conflict(
		"interrupted PostgreSQL database restore requires its exact private launch before shutdown, placement or incumbent fencing",
	)
}
