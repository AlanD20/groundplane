package etcd

import (
	"github.com/AlanD20/groundplane/internal/infra/etcd/gitgroupauthority"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

// Deferred captures outlive local staging buffers until their Task promotion.
func ownedRunnerCapture(change workqueue.Change, tenantID string) (workqueue.Change, error) {
	change, err := runnerAuthorityChange(change, tenantID)
	if err != nil {
		return workqueue.Change{}, err
	}
	result := workqueue.Change{Conditions: append(change.Conditions[:0:0], change.Conditions...),
		Mutations: append(change.Mutations[:0:0], change.Mutations...)}
	for index := range result.Mutations {
		result.Mutations[index].Value = append([]byte(nil), result.Mutations[index].Value...)
	}
	return result, nil
}

// runnerAuthorityChange joins the Tenant epoch to captured Runner mutations.
func runnerAuthorityChange(change workqueue.Change, tenantID string) (workqueue.Change, error) {
	mutations, err := gitgroupauthority.AppendMutations(change.Mutations, gitgroupauthority.Tenant(tenantID))
	if err != nil {
		return workqueue.Change{}, err
	}
	change.Mutations = mutations
	return change, nil
}
