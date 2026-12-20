package backingprovisionwork

import (
	"context"

	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	"github.com/AlanD20/groundplane/internal/infra/etcd/deletions"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/idempotency"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/services"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// ReadAdmission returns source/resource comparisons for admission and later
// forward grants. The initial epoch and this input are published in the SAME
// facade transaction; its actual revision is the captured desired-state fence.
// Updating runtime observations alone does not advance that desired epoch.
func (repository *Repository) ReadAdmission(
	ctx context.Context,
	view workqueue.View,
) (Input, workqueue.Change, bool, error) {
	input, guard, err := repository.Load(ctx, view)
	if err != nil {
		return Input{}, workqueue.Change{}, false, err
	}
	keep := false
	defer func() {
		if !keep {
			clear(input.Wire)
		}
	}()
	var projectID, environmentID, serviceID, taskID, networkID, upstreamID string
	if input.Managed != nil {
		plan, _, err := input.ManagedPostgresProcedure()
		if err != nil {
			return Input{}, workqueue.Change{}, false, err
		}
		projectID, environmentID, serviceID, taskID, networkID, upstreamID = plan.ProjectID, plan.EnvironmentID, plan.ServiceID, plan.TaskID, plan.ConsumerID, plan.UpstreamID
	} else {
		procedure, err := input.Procedure()
		if err != nil {
			return Input{}, workqueue.Change{}, false, err
		}
		projectID, environmentID, serviceID, taskID, networkID = procedure.ProjectId, procedure.EnvironmentId, procedure.ServiceId, procedure.TaskId, procedure.Runtime.Networks[0].NetworkId
	}
	keys := []string{hierarchy.ProjectKey(projectID), hierarchy.EnvironmentKey(environmentID),
		services.ServiceRuntimeKey(serviceID), hierarchy.EnvironmentMutationEpochKey(environmentID),
		blueprints.EnvironmentBlueprintHeadKey(environmentID), hierarchy.EnvironmentOperationLockKey(environmentID),
		deletions.TombstoneKey("project", projectID), deletions.TombstoneKey("environment", environmentID),
		deletions.TombstoneKey("service", serviceID), deletions.TombstoneKey("zone", networkID)}
	if upstreamID != "" {
		keys = append(keys, deletions.TombstoneKey("zone", upstreamID))
	}
	read, err := repository.store.GetMany(ctx, keyvalue.GetManyRequest{Keys: keys, Revision: view.ReadRevision})
	if err != nil {
		return Input{}, workqueue.Change{}, false, err
	}
	if read == nil || read.ReadRevision != view.ReadRevision || len(read.Values) != len(keys) {
		return Input{}, workqueue.Change{}, false, invalid("backing creation resource read is incomplete")
	}
	defer keyvalue.ClearValues(read.Values)
	change := workqueue.Change{Conditions: []keyvalue.Condition{guard}}
	current := true
	for index, key := range keys {
		value := read.Values[index]
		condition := keyvalue.Condition{Key: key}
		if value != nil {
			if value.Key != key || value.ModRevision <= 0 || value.ModRevision > view.ReadRevision {
				return Input{}, workqueue.Change{}, false, invalid("backing creation resource revision is invalid")
			}
			condition.ModRevision = value.ModRevision
		}
		if index < 5 && value == nil {
			current = false
		}
		if index == 5 && value != nil {
			return Input{}, workqueue.Change{}, false, errs.New(
				errs.KindResourceInUse,
				"backing creation is blocked by another Environment operation",
			)
		}
		if index >= 6 && value != nil {
			current = false
		}
		change.Conditions = append(change.Conditions, condition)
	}
	if !current {
		keep = true
		return input, change, false, nil
	}
	project, err := hierarchy.DecodeProject(read.Values[0].Value)
	if err != nil {
		return Input{}, workqueue.Change{}, false, err
	}
	environment, err := hierarchy.DecodeEnvironment(read.Values[1].Value)
	if err != nil {
		return Input{}, workqueue.Change{}, false, err
	}
	service, err := services.DecodeServiceRuntimeRecord(read.Values[2].Value)
	if err != nil {
		return Input{}, workqueue.Change{}, false, err
	}
	epoch, err := backupruntime.DecodeEnvironmentMutationEpochRecord(read.Values[3].Value)
	if err != nil {
		return Input{}, workqueue.Change{}, false, err
	}
	head, err := idempotency.DecodeTaskReference(read.Values[4].Value)
	if err != nil {
		return Input{}, workqueue.Change{}, false, err
	}
	if project.ID != projectID || project.Kind != hierarchy.ProjectKindBacking || project.TenantID != "" ||
		project.DeletionTaskID != "" ||
		environment.ID != environmentID ||
		environment.ProjectID != project.ID ||
		environment.CreateTaskID != taskID ||
		environment.VolumeDir != input.Environment.VolumeDir ||
		environment.NetworkPool != input.Environment.NetworkPool ||
		environment.DeletionTaskID != "" ||
		service.ServiceID != serviceID ||
		service.EnvironmentID != environmentID ||
		service.BackingNetworkID != networkID ||
		epoch.EnvironmentID != environmentID ||
		read.Values[3].ModRevision != guard.ModRevision ||
		head != taskID {
		keep = true
		return input, change, false, nil
	}
	if input.Managed != nil {
		publication := Publication{Input: input, store: repository.store}
		guards, err := publication.ConfigurationConditions(ctx, view.ReadRevision)
		if err != nil {
			return Input{}, workqueue.Change{}, false, err
		}
		change.Conditions = append(change.Conditions, guards...)
	}
	keep = true
	return input, change, true, nil
}
