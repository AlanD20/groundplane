package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

type PostgresFenceAction string

const (
	PostgresFenceDisableRestart  PostgresFenceAction = "disable_restart"
	PostgresFenceRequestShutdown PostgresFenceAction = "request_shutdown"
	postgresFenceActionKind                          = "backing-change-postgres-fence-action"
)

type PostgresFenceActionRequest struct {
	GrantRevision   int64                          `json:"grant_revision"`
	Action          PostgresFenceAction            `json:"action"`
	Target          change.FenceTarget             `json:"target"`
	RestartDisabled bool                           `json:"restart_disabled"`
	Storage         change.PostgresStorageIdentity `json:"storage"`
}

type PreparedPostgresFenceAction struct {
	Change         workqueue.Change
	ReplayRevision int64
	AdmittedAt     time.Time
}

type storedPostgresFenceAction struct {
	Attempt    AttemptRef                 `json:"attempt"`
	Request    PostgresFenceActionRequest `json:"request"`
	AdmittedAt time.Time                  `json:"admitted_at,omitzero"`
}

func postgresFenceActionKey(workID string, action PostgresFenceAction) string {
	return StateKey(workID) + "/postgres-fence/" + string(action)
}

// PreparePostgresFenceAction admits one Docker call against an exact, present
// PostgreSQL predecessor. The caller must join the authenticated session
// guards and commit Change before dispatching. A replay never dispatches, even
// when the prior response was lost. Resolve its outcome by inspecting the
// original container under the original admission.
func (repository *Repository) PreparePostgresFenceAction(ctx context.Context, ref AttemptRef, revision int64,
	request PostgresFenceActionRequest, at time.Time,
) (PreparedPostgresFenceAction, error) {
	var zero PreparedPostgresFenceAction
	if request.GrantRevision <= 0 || !request.Storage.Valid() ||
		!(request.Action == PostgresFenceDisableRestart && !request.RestartDisabled ||
			request.Action == PostgresFenceRequestShutdown && request.RestartDisabled) {
		return zero, conflict("PostgreSQL predecessor action requires its exact grant and restart observation")
	}
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	plan, cutover := loaded.state.Plan, loaded.state.Cutover
	if (plan.Mode != change.Direct && plan.Mode != change.Managed) || !plan.Operation.ReplacesFromRecoveryPoint() ||
		plan.PriorRuntime == nil ||
		cutover.Pending == nil ||
		cutover.Pending.Step != change.FenceOriginal ||
		len(cutover.Receipts) != 1 ||
		cutover.Receipts[0].Effect.Step != change.VerifyCandidate ||
		loaded.stateRevision != request.GrantRevision ||
		loaded.view.Checkpoint.Record == nil ||
		at.Before(loaded.view.Checkpoint.Record.RecordedAt) ||
		!at.Before(loaded.view.Attempt.Attempt.Deadline) {
		return zero, conflict("PostgreSQL predecessor action requires its pending restore fence")
	}
	grant, err := repository.PrepareInstanceGrant(ctx, ref, revision, cutover.Pending.Sequence, at)
	if err != nil {
		return zero, err
	}
	defer clearInterruptedPostgresServingInputs(grant.Inputs)
	if grant.ReplayRevision != request.GrantRevision || grant.Effect != *cutover.Pending {
		keyvalue.ClearMutationValues(grant.Change.Mutations)
		return zero, conflict("PostgreSQL predecessor action requires a committed fence at its original revision")
	}
	target, reviewedStorage, err := repository.openPostgresPresentFenceTarget(ctx, ref, revision, loaded, grant.Inputs)
	if err != nil {
		return zero, err
	}
	request.Target.StartedAt = request.Target.StartedAt.UTC()
	if request.Target != target || (reviewedStorage.Valid() && request.Storage != reviewedStorage) {
		return zero, conflict("PostgreSQL predecessor action differs from the sealed prior runtime")
	}
	candidate, conditions, err := repository.postgresFenceCandidate(ctx, ref, revision, loaded, target.ContainerID)
	if err != nil {
		return zero, err
	}
	if request.Storage.Device == candidate.DataDevice && request.Storage.Inode == candidate.DataInode {
		return zero, conflict("PostgreSQL predecessor and candidate share the same data directory")
	}
	prepared, err := repository.preparePostgresFenceActionRecord(ctx, ref, revision, request,
		loaded.view.Checkpoint.Record.RecordedAt, at)
	if err != nil {
		return zero, err
	}
	if plan.Operation == change.ReplaceWithDatabase && request.Action == PostgresFenceDisableRestart &&
		prepared.ReplayRevision == 0 {
		if err := repository.checkPostgresReplacementFenceBudget(ctx, ref, revision, loaded, grant.Inputs); err != nil {
			keyvalue.ClearMutationValues(prepared.Change.Mutations)
			return zero, err
		}
	}
	conditions, err = keyvalue.MergeExactGuards(grant.Change.Conditions, conditions)
	if err == nil {
		prepared.Change.Conditions, err = keyvalue.MergeExactGuards(conditions, prepared.Change.Conditions)
	}
	if err != nil {
		keyvalue.ClearMutationValues(prepared.Change.Mutations)
		return zero, err
	}
	return prepared, nil
}

func (repository *Repository) postgresFenceCandidate(ctx context.Context, ref AttemptRef, revision int64,
	loaded snapshot, predecessorContainerID string,
) (executionplan.DormantBackingCandidate, []keyvalue.Condition, error) {
	var zero executionplan.DormantBackingCandidate
	if loaded.state.Plan.Mode == change.Managed {
		verified, receipt, err := repository.readManagedPostgresVerifiedCandidate(ctx, ref, revision, loaded)
		if err != nil {
			return zero, nil, err
		}
		if verified.Observed.ContainerID == predecessorContainerID {
			return zero, nil, conflict("PostgreSQL predecessor fence differs from the verified dormant candidate")
		}
		return verified.Observed, receipt.Change.Conditions, nil
	}
	candidate := loaded.state.Cutover.Receipts[0]
	grantKey, receiptKey := GrantKey(
		ref.WorkID,
		candidate.Effect.Sequence,
	), ReceiptKey(
		ref.WorkID,
		candidate.Effect.Sequence,
	)
	values, err := repository.readExact(ctx, revision, grantKey, receiptKey)
	if err != nil {
		return zero, nil, err
	}
	defer keyvalue.ClearValues(values)
	grant, err := decode[storedGrant](grantKind, values[0], grantKey, revision)
	if err != nil || values[0].Version != 1 || grant.Attempt != ref || grant.Effect != candidate.Effect {
		return zero, nil, conflict("PostgreSQL predecessor fence has no exact candidate grant")
	}
	grantRevision := values[0].ModRevision
	receipt, err := decode[storedReceipt](receiptKind, values[1], receiptKey, revision)
	if err != nil || values[1].Version != 1 || receipt.Attempt != ref ||
		receipt.Report.GrantRevision != grantRevision ||
		receipt.Report.Receipt != candidate ||
		values[1].ModRevision <= grantRevision ||
		values[1].ModRevision > loaded.stateRevision {
		return zero, nil, conflict("PostgreSQL predecessor fence has no exact verified candidate receipt")
	}
	recorded, err := repository.readRecordedPostgresDormant(ctx, ref, revision, grantRevision, values[1].ModRevision)
	if err != nil {
		return zero, nil, err
	}
	generation, err := recorded.Observation.Generation()
	if err != nil || generation != candidate.Observed || generation.Runtime != candidate.Proof ||
		recorded.Observation.ContainerID == predecessorContainerID {
		return zero, nil, conflict("PostgreSQL predecessor fence differs from the verified dormant candidate")
	}
	return *recorded.Observation, append(
		recorded.Change.Conditions,
		keyvalue.Condition{Key: grantKey, ModRevision: grantRevision},
		keyvalue.Condition{Key: receiptKey, ModRevision: values[1].ModRevision},
	), nil
}

func (repository *Repository) preparePostgresFenceActionRecord(ctx context.Context, ref AttemptRef, revision int64,
	request PostgresFenceActionRequest, grantedAt, at time.Time,
) (PreparedPostgresFenceAction, error) {
	var zero PreparedPostgresFenceAction
	guards, err := repository.readPostgresFenceActions(
		ctx,
		ref,
		revision,
		request.GrantRevision,
		request.Target,
		request.Storage,
	)
	if err != nil {
		return zero, err
	}
	if !guards.validAdmissionWindow(grantedAt, at) {
		return zero, conflict("PostgreSQL predecessor action has an invalid recorded admission time")
	}
	if postgresRestartOriginallyDisabled(request.Target) && request.Action == PostgresFenceDisableRestart ||
		!postgresRestartOriginallyDisabled(request.Target) && request.Action == PostgresFenceRequestShutdown &&
			guards.DisabledRevision == 0 {
		return zero, conflict("PostgreSQL predecessor shutdown requires its earlier restart-disable admission")
	}
	prepared := PreparedPostgresFenceAction{Change: workqueue.Change{Conditions: guards.Conditions},
		ReplayRevision: guards.DisabledRevision, AdmittedAt: guards.DisabledAt}
	if request.Action == PostgresFenceRequestShutdown {
		prepared.ReplayRevision, prepared.AdmittedAt = guards.ShutdownRevision, guards.ShutdownAt
	}
	if prepared.ReplayRevision != 0 {
		return prepared, nil
	}
	prepared.AdmittedAt = at.UTC()
	raw, err := encode(
		postgresFenceActionKind,
		storedPostgresFenceAction{Attempt: ref, Request: request, AdmittedAt: prepared.AdmittedAt},
	)
	if err != nil {
		return zero, err
	}
	prepared.Change.Mutations = []keyvalue.Mutation{{
		Type: keyvalue.MutationPut, Key: postgresFenceActionKey(ref.WorkID, request.Action), Value: raw,
	}}
	return prepared, nil
}

type postgresFenceActions struct {
	Conditions       []keyvalue.Condition
	DisabledRevision int64
	ShutdownRevision int64
	DisabledAt       time.Time
	ShutdownAt       time.Time
	ShutdownTakeover *executionplan.ManagedPostgresRollbackShutdownTakeoverScope
}

// A zero target requires both action rows to be absent on the census path.
func (repository *Repository) readPostgresFenceActions(
	ctx context.Context,
	ref AttemptRef,
	revision, grantRevision int64,
	target change.FenceTarget,
	storage change.PostgresStorageIdentity,
) (postgresFenceActions, error) {
	var retained postgresFenceActions
	actions := [...]PostgresFenceAction{PostgresFenceDisableRestart, PostgresFenceRequestShutdown}
	keys := []string{postgresFenceActionKey(ref.WorkID, actions[0]), postgresFenceActionKey(ref.WorkID, actions[1])}
	values, err := repository.readExact(ctx, revision, keys...)
	if err != nil {
		return retained, err
	}
	defer keyvalue.ClearValues(values)
	for index, action := range actions {
		condition := keyvalue.Condition{Key: keys[index]}
		if value := values[index]; value != nil {
			saved, err := decode[storedPostgresFenceAction](postgresFenceActionKind, value, keys[index], revision)
			expected := PostgresFenceActionRequest{GrantRevision: grantRevision, Target: target, Action: action,
				RestartDisabled: action == PostgresFenceRequestShutdown, Storage: storage}
			if err != nil || target.ContainerID == "" || value.Version != 1 || value.ModRevision <= grantRevision ||
				saved.Attempt != ref || saved.Request != expected ||
				!saved.AdmittedAt.IsZero() &&
					(saved.AdmittedAt.Location() != time.UTC || saved.AdmittedAt.Before(target.StartedAt)) {
				return postgresFenceActions{}, conflict(
					"PostgreSQL predecessor action differs from its first durable admission",
				)
			}
			condition.ModRevision = value.ModRevision
			if action == PostgresFenceDisableRestart {
				retained.DisabledRevision, retained.DisabledAt = value.ModRevision, saved.AdmittedAt
			} else {
				retained.ShutdownRevision, retained.ShutdownAt = value.ModRevision, saved.AdmittedAt
			}
		}
		retained.Conditions = append(retained.Conditions, condition)
	}
	if postgresRestartOriginallyDisabled(target) && retained.DisabledRevision != 0 ||
		!postgresRestartOriginallyDisabled(target) && retained.ShutdownRevision != 0 &&
			(retained.DisabledRevision == 0 || retained.DisabledRevision >= retained.ShutdownRevision) ||
		!retained.DisabledAt.IsZero() && !retained.ShutdownAt.IsZero() &&
			retained.ShutdownAt.Before(retained.DisabledAt) {
		return postgresFenceActions{}, conflict(
			"PostgreSQL predecessor shutdown has no earlier restart-disable admission",
		)
	}
	return retained, nil
}

// Zero times belong to admissions written before timestamps were persisted.
// Ordinary continuation can reopen them with its original revision guards.
func (actions postgresFenceActions) validAdmissionWindow(grantedAt, at time.Time) bool {
	return (actions.DisabledAt.IsZero() || !actions.DisabledAt.Before(grantedAt) && !actions.DisabledAt.After(at)) &&
		(actions.ShutdownAt.IsZero() || !actions.ShutdownAt.Before(grantedAt) && !actions.ShutdownAt.After(at))
}

func postgresRestartOriginallyDisabled(target change.FenceTarget) bool {
	return target.RestartPolicy.Name == "" || target.RestartPolicy.Name == "no"
}
