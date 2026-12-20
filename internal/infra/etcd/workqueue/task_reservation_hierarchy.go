package workqueue

import (
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/deletions"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

// AncestorReservationPrefix lets destructive hierarchy admission check for
// descendant reservations in one compare, regardless of the hierarchy's size.
func AncestorReservationPrefix(ancestorID string) string {
	return root + "task-reservation-ancestors/" + ancestorID + "/"
}

func reservationAncestorKeys(task workexecution.Task) []string {
	return reservationScopeAncestorKeys(task.ID, task.Scope)
}

func reservationScopeAncestorKeys(taskID string, scope workexecution.Scope) []string {
	keys := []string{AncestorReservationPrefix(scope.ProjectID) + taskID}
	if scope.TenantID != "" {
		keys = append(keys, AncestorReservationPrefix(scope.TenantID)+taskID)
	}
	return keys
}

func reservationTombstones(scope workexecution.Scope) []keyvalue.Condition {
	conditions := []keyvalue.Condition{
		{
			Key: deletions.TombstoneKey(
				string(deletions.DeletionTargetEnvironment),
				scope.EnvironmentID,
			),
		},
		{
			Key: deletions.TombstoneKey(
				string(deletions.DeletionTargetProject),
				scope.ProjectID,
			),
		},
	}
	if scope.TenantID != "" {
		return append(
			conditions,
			keyvalue.Condition{Key: deletions.TombstoneKey(string(deletions.DeletionTargetTenant), scope.TenantID)},
		)
	}
	return append(
		conditions,
		keyvalue.Condition{Key: deletions.TombstoneKey(deletions.BackingServiceTombstoneKind, scope.ProjectID)},
	)
}

func reserveHierarchy(change *Change, task workexecution.Task) {
	change.Conditions = append(change.Conditions, reservationTombstones(task.Scope)...)
	for _, key := range reservationAncestorKeys(task) {
		change.Mutations = append(
			change.Mutations,
			keyvalue.Mutation{
				Type:  keyvalue.MutationPut,
				Key:   key,
				Value: []byte(task.Scope.EnvironmentID),
			},
		)
	}
}
