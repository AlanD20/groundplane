package backingchange

import (
	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const postgresReplicationSlotReviewKind = "backing-change-postgres-replication-slot-review"

// PostgresReplicationSlotReview is published with the native planned runtime
// change. The Controller must supply a new allocation nonce and the reviewed
// WAL retention budget and the authenticated native toolbox selected for the
// target Host. None is chosen by the observing Agent.
type PostgresReplicationSlotReview struct {
	Source                  change.PostgresReplicationRuntimePin   `json:"source"`
	AllocationNonce         [16]byte                               `json:"allocation_nonce"`
	MaximumRetainedWALBytes int64                                  `json:"maximum_retained_wal_bytes"`
	SeedTools               postgres16protocol.ManagedReleaseImage `json:"seed_tools"`
}

type storedPostgresReplicationSlotReview struct {
	TaskID string                        `json:"task_id"`
	WorkID string                        `json:"work_id"`
	HostID string                        `json:"host_id"`
	Plan   workexecution.Input           `json:"plan"`
	Review PostgresReplicationSlotReview `json:"review"`
}

func postgresReplicationSlotReviewKey(workID string) string {
	return StateKey(workID) + "/postgres-replication-slot-review"
}

// PreparePostgresReplicationSlotReview joins the reviewed ownership and budget
// to Task publication. It grants no database operation.
func PreparePostgresReplicationSlotReview(task workexecution.Task, item workexecution.Item, plan change.Plan,
	review PostgresReplicationSlotReview,
) (workqueue.Change, error) {
	approved, err := plan.Reference()
	if err != nil {
		return workqueue.Change{}, err
	}
	if task.Validate() != nil || item.Validate() != nil || validateWork(plan, approved, task, item) != nil ||
		task.Intent != approved || task.PublicationComplete || task.Stop != nil || task.FinishedAt != nil ||
		item.AttemptNumber != 0 || item.Phase != workexecution.Waiting && item.Phase != workexecution.Ready {
		return workqueue.Change{}, invalidPostgresReplicationSlot()
	}
	if _, err := validatePostgresReplicationSlotReview(plan, review); err != nil {
		return workqueue.Change{}, err
	}
	key := postgresReplicationSlotReviewKey(item.ID)
	raw, err := encode(postgresReplicationSlotReviewKind, storedPostgresReplicationSlotReview{
		TaskID: task.ID, WorkID: item.ID, HostID: item.Placement.HostID, Plan: approved, Review: review,
	})
	if err != nil {
		return workqueue.Change{}, err
	}
	return workqueue.Change{Conditions: []keyvalue.Condition{{Key: StateKey(item.ID)}, {Key: key}},
		Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: raw}}}, nil
}

func validatePostgresReplicationSlotReview(
	plan change.Plan,
	review PostgresReplicationSlotReview,
) (change.RuntimeGeneration, error) {
	target := review.Source.Target
	// A Managed primary has a physical Service identity in its sealed runtime.
	// Direct mode uses the logical Backing Service identity on the container.
	if plan.Operation != change.ChangeRuntime || plan.PriorRuntime == nil || review.AllocationNonce == ([16]byte{}) ||
		review.MaximumRetainedWALBytes <= 0 || review.SeedTools.Validate() != nil ||
		target.ProjectID != plan.BackingProject || target.EnvironmentID != plan.Environment ||
		plan.Mode == change.Direct && target.ServiceID != plan.Service || target.DataVolumeID != plan.PriorVolume {
		return change.RuntimeGeneration{}, invalidPostgresReplicationSlot()
	}
	sealed, err := review.Source.Reference(plan.PriorRuntime.ID)
	if err != nil || sealed.Runtime != *plan.PriorRuntime || sealed.VolumeID != plan.PriorVolume {
		return change.RuntimeGeneration{}, invalidPostgresReplicationSlot()
	}
	return sealed, nil
}

func invalidPostgresReplicationSlot() error {
	return conflict("PostgreSQL replication slot does not match the reviewed source and live preparation authority")
}
