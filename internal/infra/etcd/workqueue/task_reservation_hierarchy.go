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
	keys := []string{AncestorReservationPrefix(task.Scope.ProjectID) + task.ID}
	if task.Scope.TenantID != "" {
		keys = append(keys, AncestorReservationPrefix(task.Scope.TenantID)+task.ID)
	}
	return keys
}

func reserveHierarchy(change *Change, task workexecution.Task) {
	change.Conditions = append(
		change.Conditions,
		keyvalue.Condition{
			Key: deletions.TombstoneKey(
				string(deletions.DeletionTargetEnvironment),
				task.Scope.EnvironmentID,
			),
		},
		keyvalue.Condition{
			Key: deletions.TombstoneKey(
				string(deletions.DeletionTargetProject),
				task.Scope.ProjectID,
			),
		},
	)
	if task.Scope.TenantID != "" {
		change.Conditions = append(
			change.Conditions,
			keyvalue.Condition{
				Key: deletions.TombstoneKey(
					string(deletions.DeletionTargetTenant),
					task.Scope.TenantID,
				),
			},
		)
	} else {
		change.Conditions = append(change.Conditions,
			keyvalue.Condition{Key: deletions.TombstoneKey(deletions.BackingServiceTombstoneKind, task.Scope.ProjectID)},
		)
	}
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
