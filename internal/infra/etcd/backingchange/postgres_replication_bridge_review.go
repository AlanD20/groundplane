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

const postgresReplicationBridgeReviewKind = "backing-change-postgres-replication-bridge-review"

type storedPostgresReplicationBridgeReview struct {
	TaskID   string                                   `json:"task_id"`
	WorkID   string                                   `json:"work_id"`
	HostID   string                                   `json:"host_id"`
	Plan     workexecution.Input                      `json:"plan"`
	Topology change.PostgresReplicationBridgeTopology `json:"topology"`
}

func postgresReplicationBridgeReviewKey(workID string) string {
	return StateKey(workID) + "/postgres-replication-bridge-review"
}

// PreparePostgresReplicationBridgeReview is co-published with the reviewed
// PostgreSQL slot, Task, and Work. The address allocator owns ensuring this
// private subnet conflicts with neither managed nor operator networks.
func PreparePostgresReplicationBridgeReview(task workexecution.Task, item workexecution.Item, plan change.Plan,
	topology change.PostgresReplicationBridgeTopology,
) (workqueue.Change, error) {
	approved, err := plan.Reference()
	if err != nil {
		return workqueue.Change{}, err
	}
	if plan.Operation != change.ChangeRuntime || plan.PriorRuntime == nil || task.Validate() != nil ||
		item.Validate() != nil ||
		validateWork(plan, approved, task, item) != nil ||
		task.Intent != approved ||
		task.PublicationComplete ||
		task.Stop != nil ||
		task.FinishedAt != nil ||
		item.AttemptNumber != 0 ||
		item.Phase != workexecution.Waiting && item.Phase != workexecution.Ready ||
		topology.Validate() != nil {
		return workqueue.Change{}, invalidPostgresReplicationBridge()
	}
	key := postgresReplicationBridgeReviewKey(item.ID)
	raw, err := encode(postgresReplicationBridgeReviewKind, storedPostgresReplicationBridgeReview{
		TaskID: task.ID, WorkID: item.ID, HostID: item.Placement.HostID, Plan: approved, Topology: topology,
	})
	if err != nil {
		return workqueue.Change{}, err
	}
	return workqueue.Change{Conditions: []keyvalue.Condition{{Key: StateKey(item.ID)}, {Key: key}},
		Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: raw}}}, nil
}

type postgresReplicationBridgeScope struct {
	Attempt                 AttemptRef
	Forward                 workexecution.Attempt
	SlotIntent              change.PostgresReplicationSlotIntent
	VerifyCandidateRevision int64
	ReviewRevision          int64
	Source                  change.RuntimeGeneration
	Topology                change.PostgresReplicationBridgeTopology
	Ref                     workexecution.Input
	VerifiedAt              time.Time
	WALInstalledAt          time.Time
	Deadline                time.Time
	Guards                  []keyvalue.Condition
}

func (repository *Repository) loadPostgresReplicationBridgeScope(
	ctx context.Context,
	ref AttemptRef,
	revision, verifyCandidateRevision int64,
	at time.Time,
) (postgresReplicationBridgeScope, error) {
	var zero postgresReplicationBridgeScope
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	plan, pending := loaded.state.Plan, loaded.state.Cutover.Pending
	if plan.Operation != change.ChangeRuntime || pending == nil || pending.Step != change.VerifyCandidate ||
		pending.Sequence != 1 ||
		verifyCandidateRevision != loaded.stateRevision ||
		loaded.view.Checkpoint.Record == nil ||
		!backupruntime.ValidBackupRuntimeInstant(at) {
		return zero, invalidPostgresReplicationBridge()
	}
	parent, err := repository.PrepareGrant(ctx, ref, revision, pending.Sequence, at)
	if err != nil {
		return zero, err
	}
	if parent.ReplayRevision != verifyCandidateRevision || parent.Effect != *pending ||
		len(parent.Change.Mutations) != 0 {
		keyvalue.ClearMutationValues(parent.Change.Mutations)
		return zero, invalidPostgresReplicationBridge()
	}
	bridgeKey, slotKey := postgresReplicationBridgeReviewKey(ref.WorkID), postgresReplicationSlotReviewKey(ref.WorkID)
	rows, err := repository.readExact(ctx, revision, bridgeKey, slotKey)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	bridge, err := decode[storedPostgresReplicationBridgeReview](
		postgresReplicationBridgeReviewKind,
		rows[0],
		bridgeKey,
		revision,
	)
	slot, slotErr := decode[storedPostgresReplicationSlotReview](
		postgresReplicationSlotReviewKind,
		rows[1],
		slotKey,
		revision,
	)
	if err != nil || slotErr != nil || rows[0].Version != 1 || rows[1].Version != 1 ||
		rows[0].ModRevision != rows[1].ModRevision ||
		rows[0].ModRevision >= verifyCandidateRevision ||
		bridge.TaskID != ref.TaskID ||
		bridge.WorkID != ref.WorkID ||
		bridge.HostID != ref.Executor.HostID ||
		bridge.Plan != pending.Plan ||
		slot.TaskID != bridge.TaskID ||
		slot.WorkID != bridge.WorkID ||
		slot.HostID != bridge.HostID ||
		slot.Plan != bridge.Plan {
		return zero, invalidPostgresReplicationBridge()
	}
	source, err := validatePostgresReplicationSlotReview(plan, slot.Review)
	if err != nil {
		return zero, err
	}
	attempt := loaded.view.Attempt.Attempt
	intent, err := change.NewPostgresReplicationSlotIntent(attempt, *pending, source, slot.Review.AllocationNonce,
		slot.Review.MaximumRetainedWALBytes)
	if err != nil {
		return zero, err
	}
	deadline := attempt.Deadline
	if loaded.view.Work.Task.Task.Deadline.Before(deadline) {
		deadline = loaded.view.Work.Task.Task.Deadline
	}
	scope, err := bridge.Topology.Reference(attempt, source)
	if err != nil {
		return zero, err
	}
	guards, err := keyvalue.MergeExactGuards(parent.Change.Conditions, []keyvalue.Condition{
		{Key: bridgeKey, ModRevision: rows[0].ModRevision}, {Key: slotKey, ModRevision: rows[1].ModRevision},
	})
	if err != nil {
		return zero, err
	}
	return postgresReplicationBridgeScope{Attempt: ref, Forward: attempt, SlotIntent: intent,
		VerifyCandidateRevision: verifyCandidateRevision, ReviewRevision: rows[0].ModRevision,
		Source: source, Topology: bridge.Topology, Ref: scope, VerifiedAt: loaded.view.Checkpoint.Record.RecordedAt, Deadline: deadline, Guards: guards}, nil
}

func invalidPostgresReplicationBridge() error {
	return conflict(
		"PostgreSQL private replication bridge progress differs from its reviewed topology or active attempt",
	)
}
