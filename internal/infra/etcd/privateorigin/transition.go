package privateorigin

import (
	"slices"

	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

// PrepareBegin reserves exactly one publication for this Host and writes the
// immutable plan. The caller commits both alongside its accepted Work.
func PrepareBegin(plan Plan, prior keyvalue.Versioned[State], placement []keyvalue.Condition,
) (workqueue.Change, error) {
	if !plan.valid() || !prior.Record.valid() || prior.ReadRevision <= 0 ||
		prior.Revision < 0 || prior.Revision > prior.ReadRevision || prior.Record.PendingTaskID != "" ||
		!matchesPredecessor(prior.Record, plan.Capture) {
		return workqueue.Change{}, conflict()
	}
	change, err := put(planKey(plan), planKind, plan, 0)
	if err != nil {
		return workqueue.Change{}, err
	}
	next := prior.Record
	next.PendingTaskID, next.PendingWorkItemID = plan.Capture.TaskID, plan.WorkItemID
	reservation, err := writeState(prior, next)
	if err != nil {
		keyvalue.ClearMutationValues(change.Mutations)
		return workqueue.Change{}, err
	}
	return join(change, reservation, workqueue.Change{Conditions: slices.Concat(plan.Guards, placement)})
}

func PrepareAuthorize(plan keyvalue.Versioned[Plan], state keyvalue.Versioned[State],
	executor workexecution.Identity, process [16]byte, placement []keyvalue.Condition,
) (workqueue.Change, error) {
	if !current(plan, state) || state.Record.Authorized || executor != plan.Record.Executor ||
		process != plan.Record.ProcessGeneration {
		return workqueue.Change{}, conflict()
	}
	next := state.Record
	next.Authorized = true
	change, err := writeState(state, next)
	if err != nil {
		return workqueue.Change{}, err
	}
	return join(PlanGuard(plan), change, workqueue.Change{Conditions: slices.Concat(plan.Record.Guards, placement)})
}

func PrepareSettle(plan keyvalue.Versioned[Plan], state keyvalue.Versioned[State],
	report ingressexecution.PrivateOriginReport, executor workexecution.Identity,
) (workqueue.Change, error) {
	capture := plan.Record.Capture
	if !current(plan, state) || !state.Record.Authorized || executor.HostID != capture.HostID ||
		executor.Executor != workexecution.Agent || executor.Validate() != nil ||
		report.Result == ingressexecution.Uncertain || report.ValidateFor(capture) != nil {
		return workqueue.Change{}, conflict()
	}
	next := state.Record
	next.PendingTaskID, next.PendingWorkItemID, next.Authorized = "", "", false
	if report.Result == ingressexecution.Applied {
		next.Applied = &Publication{
			Manifest: ingressexecution.PrivateOriginManifest{
				Generation: capture.Manifest.Generation, Routes: slices.Clone(capture.Manifest.Routes),
			},
			Observation: *report.Observation, RuntimeID: report.RuntimeID, Executor: executor,
			OriginAddress: capture.OriginAddress, OriginName: capture.OriginName, OriginSPKI: capture.OriginSPKI,
		}
	}
	change, err := writeState(state, next)
	if err != nil {
		return workqueue.Change{}, err
	}
	return join(PlanGuard(plan), change)
}

func PrepareCancel(plan keyvalue.Versioned[Plan], state keyvalue.Versioned[State]) (workqueue.Change, error) {
	if !current(plan, state) || state.Record.Authorized {
		return workqueue.Change{}, conflict()
	}
	next := state.Record
	next.PendingTaskID, next.PendingWorkItemID = "", ""
	change, err := writeState(state, next)
	if err != nil {
		return workqueue.Change{}, err
	}
	return join(PlanGuard(plan), change)
}

func current(plan keyvalue.Versioned[Plan], state keyvalue.Versioned[State]) bool {
	return plan.Revision > 0 && state.Revision > 0 && plan.ReadRevision > 0 &&
		plan.ReadRevision == state.ReadRevision && plan.Record.valid() && state.Record.valid() &&
		state.Record.OwnsPending(plan.Record.Capture.TaskID, plan.Record.WorkItemID) &&
		matchesPredecessor(state.Record, plan.Record.Capture)
}

func writeState(prior keyvalue.Versioned[State], next State) (workqueue.Change, error) {
	if prior.Record.HostID != next.HostID || !next.valid() {
		return workqueue.Change{}, conflict()
	}
	return put(StateKey(next.HostID), stateKind, next, prior.Revision)
}

func put(key, kind string, record any, revision int64) (workqueue.Change, error) {
	value, err := recordcodec.Encode(kind, record)
	if err != nil {
		return workqueue.Change{}, err
	}
	change := guard(key, revision)
	change.Mutations = []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: value}}
	return change, nil
}

func join(changes ...workqueue.Change) (workqueue.Change, error) {
	change, err := workqueue.JoinChanges(changes...)
	if err != nil {
		for _, source := range changes {
			keyvalue.ClearMutationValues(source.Mutations)
		}
	}
	return change, err
}
