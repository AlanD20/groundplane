package backingchange

import (
	"bytes"
	"context"
	"slices"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingpostgresruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/idempotency"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

type publishedPostgresReplicationRollback struct {
	History    postgresReplicationPublication
	Runtime    environmentprojection.BackingRuntimeReceipt
	Current    backingpostgresruntime.Record
	Applied    environmentprojection.EnvironmentComposeProjection
	Cleanup    *change.PostgresRollbackReplicationCleanup
	Conditions []keyvalue.Condition
}

func (repository *Repository) readPostgresReplicationRollbackPublication(
	ctx context.Context,
	ref AttemptRef,
	loaded snapshot,
) (publishedPostgresReplicationRollback, error) {
	var zero publishedPostgresReplicationRollback
	view, plan, cutover := loaded.view, loaded.state.Plan, loaded.state.Cutover
	terminal, task, item := view.Attempt.Attempt, view.Work.Task.Task, view.Work.Item.Item
	revision, publishedAt := view.Work.ReadRevision, view.Attempt.Revision
	if plan.Operation != change.ChangeRuntime || plan.PriorRuntime == nil || cutover.Pending != nil ||
		len(cutover.Receipts) != 6 ||
		task.Action != workexecution.ActionUpdate ||
		task.Outcome != workexecution.Succeeded ||
		task.Scope != (workexecution.Scope{ProjectID: plan.BackingProject, EnvironmentID: plan.Environment}) ||
		item.Phase != workexecution.Settled ||
		item.Outcome != workexecution.Succeeded ||
		terminal.Outcome != workexecution.Succeeded ||
		terminal.FinishedAt == nil ||
		terminal.Result == nil ||
		item.Result == nil ||
		*item.Result != *terminal.Result ||
		view.Checkpoint.Record == nil ||
		publishedAt <= loaded.stateRevision {
		return zero, invalidPostgresReplicationRollbackPublication()
	}
	keys := []string{
		postgresReplicationPublicationKey(ref.WorkID),
		backingpostgresruntime.Key(plan.Environment, plan.Service),
		environmentprojection.EnvironmentComposeProjectionStorageKey(
			plan.Environment,
		),
		blueprints.EnvironmentBlueprintHeadKey(plan.Environment),
	}
	rows, err := repository.readExact(ctx, revision, keys...)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	conditions := make([]keyvalue.Condition, len(keys))
	for index, row := range rows {
		if row == nil || row.Key != keys[index] || row.ModRevision != publishedAt {
			return zero, invalidPostgresReplicationRollbackPublication()
		}
		conditions[index] = keyvalue.Condition{Key: row.Key, ModRevision: publishedAt}
	}
	history, err := decode[postgresReplicationPublication](
		postgresReplicationPublicationKind,
		rows[0],
		keys[0],
		revision,
	)
	if err != nil || rows[0].Version != 1 || history.Attempt != ref || history.Proof != *terminal.Result ||
		ids.Validate(ids.KindTask, history.OriginalDesiredID) != nil || history.OriginalDesiredRev <= 0 ||
		history.OriginalDesiredRev >= publishedAt || history.OriginalDesiredID == ref.TaskID {
		return zero, invalidPostgresReplicationRollbackPublication()
	}
	result, err := openPostgresReplicationRollbackRuntime(history, rows[1].Value, rows[2].Value, rows[3].Value, loaded)
	if err != nil {
		return zero, err
	}
	var settlement PostgresReplicationInterruption
	historyGuards, err := repository.readPostgresReplicationSettlementHistory(
		ctx,
		ref,
		loaded,
		*terminal.FinishedAt,
		&settlement,
		publishedAt,
	)
	if err != nil {
		return zero, err
	}
	proof, settled := result.Runtime.RuntimeChange, settlement.settled
	if settlement.Phase != PostgresReplicationInterruptedPublication || settlement.ReceiptProof != *terminal.Result ||
		proof.RestartGrant != settled.RestartGrant || proof.Restarted != settled.Restart ||
		proof.VerifyServingGrantRevision != settled.VerifyServingGrantRevision ||
		proof.AccessProofRevision != settled.AccessProofRevision ||
		!samePostgresReplicationRollbackRecovery(
			proof.OriginalRetirementRecovery,
			settled.originalRetirementRecovery,
		) ||
		!samePostgresReplicationRollbackRecovery(proof.ReplacementRestartRecovery, settled.replacementRestartRecovery) {
		return zero, invalidPostgresReplicationRollbackPublication()
	}
	cleanup, cleanupGuards, err := repository.readPostgresReplicationRollbackCleanup(
		ctx, ref, loaded, proof.RestartGrant.OriginalGrant.Basis.Fence, *terminal.FinishedAt,
	)
	if err != nil {
		return zero, err
	}
	result.Cleanup = &cleanup
	result.Conditions, err = JoinPostgresCredentialReadConditions(
		loaded.guards(ref),
		conditions,
		historyGuards,
		cleanupGuards,
	)
	return result, err
}

func openPostgresReplicationRollbackRuntime(
	history postgresReplicationPublication,
	currentValue, appliedValue, headValue []byte,
	loaded snapshot,
) (publishedPostgresReplicationRollback, error) {
	var zero publishedPostgresReplicationRollback
	current, err := backingpostgresruntime.Decode(currentValue)
	if err != nil || current.RuntimeChange == nil || current.RuntimeChange.RuntimeChange == nil {
		return zero, invalidPostgresReplicationRollbackPublication()
	}
	runtime, plan, terminal := current.RuntimeChange, loaded.state.Plan, loaded.view.Attempt.Attempt
	proof := runtime.RuntimeChange
	approved, err := plan.Reference()
	projected, projectedErr := proof.Plan.Reference()
	if err != nil || projectedErr != nil || projected != approved || proof.Cutover.Plan != loaded.state.Cutover.Plan ||
		!slices.Equal(proof.Cutover.Receipts, loaded.state.Cutover.Receipts) ||
		current.EnvironmentID != plan.Environment || current.ServiceID != plan.Service ||
		runtime.ArtifactSHA256 != history.ArtifactSHA256 || !workexecution.SameAssignment(runtime.Attempt, terminal) ||
		runtime.Attempt.Result == nil || *runtime.Attempt.Result != history.Proof || !runtime.Attempt.FinishedAt.Equal(*terminal.FinishedAt) ||
		runtime.Checkpoint != *loaded.view.Checkpoint.Record || !proof.TaskCreatedAt.Equal(loaded.view.Work.Task.Task.CreatedAt) {
		return zero, invalidPostgresReplicationRollbackPublication()
	}
	applied, err := environmentprojection.DecodeEnvironmentComposeProjectionStorage(appliedValue)
	if err != nil || applied.RevisionID != terminal.TaskID || applied.EnvironmentID != plan.Environment ||
		!bytes.Equal(applied.ComposeArtifact, current.Artifact) {
		return zero, invalidPostgresReplicationRollbackPublication()
	}
	projection, err := backingpostgresruntime.FromRuntimeChange(applied)
	if err != nil {
		return zero, err
	}
	encoded, err := backingpostgresruntime.Encode(projection)
	defer clear(encoded)
	head, headErr := idempotency.DecodeTaskReference(headValue)
	if err != nil || !bytes.Equal(encoded, currentValue) || headErr != nil || head != applied.RevisionID {
		return zero, invalidPostgresReplicationRollbackPublication()
	}
	return publishedPostgresReplicationRollback{
		History: history,
		Runtime: *runtime,
		Current: current,
		Applied: applied,
	}, nil
}

func samePostgresReplicationRollbackRecovery(projected *environmentprojection.BackingPostgresRuntimeChangeRecoveryGrant,
	native *storedPostgresReplicationRetirementRecovery,
) bool {
	if projected == nil || native == nil {
		return projected == nil && native == nil
	}
	return *projected == *projectPostgresRuntimeChangeRecoveryGrant(native)
}

func invalidPostgresReplicationRollbackPublication() error {
	return conflict(
		"PostgreSQL rollback requires its still-current runtime change publication and retained predecessor",
	)
}
