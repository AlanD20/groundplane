package blueprintunits

import (
	"context"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const selectedServiceRecord = "blueprint-selected-service"

func selectedServiceKey(task workexecution.Task) string {
	return recordPrefix + task.Scope.EnvironmentID + "/selected-service/" + task.ID
}

// PrepareAuthoredGraphScope checks that Work realizes the accepted desired plan.
// A selected Apply can omit already applied units at the predecessor ledger
// revision, which normal desired publication fences using the resource epoch.
func PrepareAuthoredGraphScope(ctx context.Context, store Reader, task workexecution.Task, graph CapturedGraph,
	plan DesiredPlan, baseline Snapshot, selectedServiceID string,
) (workqueue.Change, error) {
	if plan.ParentTaskID != task.ID || plan.EnvironmentID != task.Scope.EnvironmentID ||
		!plan.Complete || graph.TaskID != task.ID || graph.EnvironmentID != plan.EnvironmentID {
		return workqueue.Change{}, invalidRecord()
	}
	graphUnits := make(map[ResourceKey]Unit, len(graph.Units))
	serviceCount := 0
	for _, unit := range graph.Units {
		if _, found := graphUnits[unit.Target]; found {
			return workqueue.Change{}, invalidRecord()
		}
		graphUnits[unit.Target] = unit
		if selectedServiceID == "" {
			continue
		}
		switch {
		case !unit.Removal && unit.Target.Kind == ids.KindService && unit.Target.ID == selectedServiceID:
			serviceCount++
		case !unit.Removal && unit.Target.Kind == ids.KindEnvEntry:
		default:
			return workqueue.Change{}, invalidRecord()
		}
	}
	applied := make(map[ResourceKey]AppliedRecord)
	if selectedServiceID != "" {
		if ids.Validate(ids.KindService, selectedServiceID) != nil || serviceCount != 1 ||
			baseline.HeadRevision <= 0 || len(baseline.Executions) != 0 {
			return workqueue.Change{}, invalidRecord()
		}
		for _, versioned := range baseline.Applied {
			if versioned.Revision > 0 && versioned.Revision <= baseline.ReadRevision {
				applied[versioned.Record.Target] = versioned.Record
			}
		}
	}
	for _, unit := range plan.Units {
		if member, found := graphUnits[unit.Target]; found {
			if unit.Removal != member.Removal || unit.Fingerprint != member.Fingerprint ||
				!slices.Equal(unit.Reads, member.Reads) || !slices.Equal(unit.Writes, member.Writes) ||
				!slices.Equal(unit.After, member.After) {
				return workqueue.Change{}, invalidRecord()
			}
			delete(graphUnits, unit.Target)
			continue
		}
		receipt := applied[unit.Target]
		if selectedServiceID == "" || unit.Removal || receipt.State != Applied ||
			receipt.Fingerprint != unit.Fingerprint {
			return workqueue.Change{}, invalidRecord()
		}
	}
	if len(graphUnits) != 0 {
		return workqueue.Change{}, invalidRecord()
	}
	if selectedServiceID == "" {
		return workqueue.Change{}, nil
	}
	guard, err := selectedPredecessorCondition(ctx, store, task, baseline)
	if err != nil {
		return workqueue.Change{}, err
	}
	value, err := recordcodec.Encode(selectedServiceRecord, selectedServiceID)
	if err != nil {
		return workqueue.Change{}, err
	}
	key := selectedServiceKey(task)
	return workqueue.Change{
		Conditions: []keyvalue.Condition{guard, {Key: key}},
		Mutations:  []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: value}},
	}, nil
}

func selectedPredecessorCondition(ctx context.Context, store Reader, task workexecution.Task,
	baseline Snapshot,
) (keyvalue.Condition, error) {
	key := workqueue.TaskKey(baseline.HeadTaskID)
	read, err := store.GetMany(ctx, keyvalue.GetManyRequest{Keys: []string{key}, Revision: baseline.ReadRevision})
	if err != nil {
		return keyvalue.Condition{}, err
	}
	if read == nil || read.ReadRevision != baseline.ReadRevision || len(read.Values) != 1 {
		return keyvalue.Condition{}, corruptRecord()
	}
	defer keyvalue.ClearValues(read.Values)
	value := read.Values[0]
	if value == nil {
		// A collected predecessor is safe only with the exact retained Applied
		// evidence for the preserved resources, checked by the caller.
		return keyvalue.Condition{Key: key}, nil
	}
	prior, err := workqueue.DecodeTask(value.Value)
	if err != nil || value.Key != key || value.ModRevision <= 0 || value.ModRevision > read.ReadRevision ||
		prior.ID != baseline.HeadTaskID || prior.Scope != task.Scope {
		return keyvalue.Condition{}, corruptRecord()
	}
	if prior.FinishedAt == nil {
		return keyvalue.Condition{}, errs.New(errs.KindResourceInUse,
			"Finish the current Blueprint Apply before applying one Service")
	}
	return keyvalue.Condition{Key: key, ModRevision: value.ModRevision}, nil
}

// ReadSelectedService returns the exact captured scope of an accepted Apply.
// The key is immutable from admission through Task collection.
func (repository *Repository) ReadSelectedService(ctx context.Context, task workexecution.Task,
	revision int64,
) (string, error) {
	if task.Validate() != nil || task.Action != workexecution.ActionApply ||
		task.TargetID != task.Scope.EnvironmentID || !task.PublicationComplete || revision <= 0 {
		return "", invalidRecord()
	}
	key := selectedServiceKey(task)
	read, err := repository.store.GetMany(ctx, keyvalue.GetManyRequest{Keys: []string{key}, Revision: revision})
	if err != nil {
		return "", err
	}
	if read == nil || read.ReadRevision != revision || len(read.Values) != 1 {
		return "", corruptRecord()
	}
	defer keyvalue.ClearValues(read.Values)
	value := read.Values[0]
	if value == nil {
		return "", nil
	}
	serviceID, err := recordcodec.Decode[string](value.Value, selectedServiceRecord)
	if err != nil || ids.Validate(ids.KindService, serviceID) != nil || value.Key != key ||
		value.ModRevision <= 0 || value.ModRevision > revision {
		return "", corruptRecord()
	}
	return serviceID, nil
}
