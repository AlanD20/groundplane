package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const postgresReplicationSlotActionKind = "backing-change-postgres-replication-slot-action"
const postgresReplicationSlotObservationAge = 30 * time.Second

type storedPostgresReplicationSlotAction struct {
	Attempt                 AttemptRef                              `json:"attempt"`
	VerifyCandidateRevision int64                                   `json:"verify_candidate_revision"`
	ReviewRevision          int64                                   `json:"review_revision"`
	AttachedRevision        int64                                   `json:"attached_revision"`
	Preflight               change.PostgresReplicationSlotPreflight `json:"preflight"`
	RecordedAt              time.Time                               `json:"recorded_at"`
}

type PreparedPostgresReplicationSlotAdmission struct {
	Change         workqueue.Change
	Preflight      change.PostgresReplicationSlotPreflight
	Review         PostgresReplicationSlotReview
	RecordedAt     time.Time
	ReplayRevision int64
}

func postgresReplicationSlotActionKey(workID string) string {
	return StateKey(workID) + "/postgres-replication-slot-action"
}

// PreparePostgresReplicationSlotAdmission prepares one SQL dispatch only
// after its returned mutation commits. A nil request can reopen an existing
// admission for inspection only. All replays carry exact live compare guards.
func (repository *Repository) PreparePostgresReplicationSlotAdmission(
	ctx context.Context,
	ref AttemptRef,
	revision, verifyCandidateRevision int64,
	request *change.PostgresReplicationSlotPreflight,
	at time.Time,
) (PreparedPostgresReplicationSlotAdmission, error) {
	var zero PreparedPostgresReplicationSlotAdmission
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	plan, pending := loaded.state.Plan, loaded.state.Cutover.Pending
	if plan.Operation != change.ChangeRuntime || pending == nil || pending.Step != change.VerifyCandidate ||
		verifyCandidateRevision != loaded.stateRevision || loaded.view.Checkpoint.Record == nil ||
		!backupruntime.ValidBackupRuntimeInstant(at) {
		return zero, invalidPostgresReplicationSlot()
	}
	parent, err := repository.PrepareGrant(ctx, ref, revision, pending.Sequence, at)
	if err != nil {
		return zero, err
	}
	if parent.ReplayRevision != verifyCandidateRevision || parent.Effect != *pending ||
		len(parent.Change.Mutations) != 0 {
		keyvalue.ClearMutationValues(parent.Change.Mutations)
		return zero, invalidPostgresReplicationSlot()
	}
	reviewKey, actionKey := postgresReplicationSlotReviewKey(ref.WorkID), postgresReplicationSlotActionKey(ref.WorkID)
	values, err := repository.readExact(ctx, revision, reviewKey, actionKey)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(values)
	review, err := decode[storedPostgresReplicationSlotReview](
		postgresReplicationSlotReviewKind,
		values[0],
		reviewKey,
		revision,
	)
	if err != nil || values[0].Version != 1 || values[0].ModRevision >= verifyCandidateRevision ||
		review.TaskID != ref.TaskID || review.WorkID != ref.WorkID || review.HostID != ref.Executor.HostID ||
		review.Plan != loaded.state.Cutover.Plan {
		return zero, invalidPostgresReplicationSlot()
	}
	source, err := validatePostgresReplicationSlotReview(plan, review.Review)
	if err != nil {
		return zero, err
	}
	attempt := loaded.view.Attempt.Attempt
	intent, err := change.NewPostgresReplicationSlotIntent(attempt, *pending, source, review.Review.AllocationNonce,
		review.Review.MaximumRetainedWALBytes)
	if err != nil {
		return zero, err
	}
	bridge, err := repository.loadPostgresReplicationBridgeProgress(ctx, ref, revision, verifyCandidateRevision, at)
	if err != nil {
		return zero, err
	}
	if bridge.AttachedRevision <= verifyCandidateRevision || bridge.Attached.SourceEndpointID == "" {
		return zero, invalidPostgresReplicationSlot()
	}
	prepared, err := preparePostgresReplicationSlotAction(loaded, ref, parent, bridge, values, intent, request, at)
	if err != nil {
		return zero, err
	}
	prepared.Review = review.Review
	return prepared, nil
}

func preparePostgresReplicationSlotAction(
	loaded snapshot,
	ref AttemptRef,
	parent PreparedGrant,
	bridge postgresReplicationBridgeProgress,
	values []*keyvalue.KeyValue,
	intent change.PostgresReplicationSlotIntent,
	request *change.PostgresReplicationSlotPreflight,
	at time.Time,
) (PreparedPostgresReplicationSlotAdmission, error) {
	var zero PreparedPostgresReplicationSlotAdmission
	review, action := values[0], values[1]
	actionKey := postgresReplicationSlotActionKey(ref.WorkID)
	guards := []keyvalue.Condition{{Key: review.Key, ModRevision: review.ModRevision}, {Key: actionKey}}
	if action != nil {
		guards[1].ModRevision = action.ModRevision
	}
	conditions, err := JoinPostgresCredentialReadConditions(parent.Change.Conditions, bridge.Scope.Guards, guards)
	if err != nil || len(conditions)+1 > keyvalue.MaximumOperations {
		return zero, invalidPostgresReplicationSlot()
	}
	after := bridge.AttachedRecordedAt
	if action != nil {
		saved, err := decode[storedPostgresReplicationSlotAction](
			postgresReplicationSlotActionKind,
			action,
			actionKey,
			loaded.view.Work.ReadRevision,
		)
		if err != nil || action.Version != 1 || action.ModRevision <= bridge.AttachedRevision || saved.Attempt != ref ||
			saved.VerifyCandidateRevision != parent.ReplayRevision || saved.ReviewRevision != review.ModRevision ||
			saved.AttachedRevision != bridge.AttachedRevision ||
			saved.RecordedAt.After(
				at,
			) || !validPostgresReplicationSlotPreflight(loaded, intent, saved.Preflight, after, saved.RecordedAt) ||
			request != nil && *request != saved.Preflight {
			return zero, invalidPostgresReplicationSlot()
		}
		return PreparedPostgresReplicationSlotAdmission{Change: workqueue.Change{Conditions: conditions},
			Preflight: saved.Preflight, RecordedAt: saved.RecordedAt, ReplayRevision: action.ModRevision}, nil
	}
	if request == nil || !validPostgresReplicationSlotPreflight(loaded, intent, *request, after, at) {
		return zero, invalidPostgresReplicationSlot()
	}
	raw, err := encode(postgresReplicationSlotActionKind, storedPostgresReplicationSlotAction{Attempt: ref,
		VerifyCandidateRevision: parent.ReplayRevision, ReviewRevision: review.ModRevision, AttachedRevision: bridge.AttachedRevision,
		Preflight: *request, RecordedAt: at})
	if err != nil {
		return zero, err
	}
	return PreparedPostgresReplicationSlotAdmission{Preflight: *request, RecordedAt: at,
		Change: workqueue.Change{
			Conditions: conditions,
			Mutations:  []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: actionKey, Value: raw}},
		}}, nil
}

func validPostgresReplicationSlotPreflight(loaded snapshot, intent change.PostgresReplicationSlotIntent,
	preflight change.PostgresReplicationSlotPreflight, after, at time.Time,
) bool {
	attempt, task := loaded.view.Attempt.Attempt, loaded.view.Work.Task.Task
	return loaded.view.Work.Item.Item.Phase == workexecution.Running &&
		validHistoricalPostgresReplicationSlotPreflight(
			attempt,
			minPostgresReplicationBridgeDeadline(attempt.Deadline, task.Deadline),
			intent,
			preflight,
			after,
			at,
		)
}

func validHistoricalPostgresReplicationSlotPreflight(
	attempt workexecution.Attempt,
	deadline time.Time,
	intent change.PostgresReplicationSlotIntent,
	preflight change.PostgresReplicationSlotPreflight,
	after, at time.Time,
) bool {
	return attempt.StartedAt != nil && preflight.Intent == intent && preflight.SlotAbsent &&
		preflight.Source.Validate() == nil &&
		preflight.WALKeepLimit > 0 &&
		preflight.WALKeepLimit <= intent.MaximumRetainedWALBytes &&
		backupruntime.ValidBackupRuntimeInstant(at) &&
		backupruntime.ValidBackupRuntimeInstant(preflight.ObservedAt) &&
		!preflight.ObservedAt.Before(*attempt.StartedAt) &&
		!preflight.ObservedAt.Before(after) &&
		!preflight.ObservedAt.After(at) &&
		at.Sub(preflight.ObservedAt) <= postgresReplicationSlotObservationAge &&
		at.Before(deadline)
}
