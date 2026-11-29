// Package privateorigin stores native private-origin plans and observations.
package privateorigin

import (
	"context"
	"net/netip"
	"slices"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/dnsname"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hostbindings"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const planKind = "private-origin-plan"
const stateKind = "private-origin-state"
const MaximumCaptureGuards = 32

type Plan struct {
	Capture           ingressexecution.PrivateOriginPlan `json:"capture"`
	WorkItemID        string                             `json:"work_item_id,omitempty"`
	Executor          workexecution.Identity             `json:"executor"`
	ProcessGeneration [16]byte                           `json:"process_generation"`
	Guards            []keyvalue.Condition               `json:"guards"`
}

type State struct {
	HostID            string       `json:"host_id"`
	PendingTaskID     string       `json:"pending_task_id,omitempty"`
	PendingWorkItemID string       `json:"pending_work_item_id,omitempty"`
	Authorized        bool         `json:"authorized,omitempty"`
	Applied           *Publication `json:"applied,omitempty"`
}

type Publication struct {
	Manifest      ingressexecution.PrivateOriginManifest  `json:"manifest"`
	Observation   ingressexecution.PrivateEdgeObservation `json:"observation"`
	RuntimeID     string                                  `json:"runtime_id"`
	Executor      workexecution.Identity                  `json:"executor"`
	OriginAddress netip.AddrPort                          `json:"origin_address"`
	OriginName    string                                  `json:"origin_name"`
	OriginSPKI    [32]byte                                `json:"origin_spki"`
}

func PlanKey(taskID string) string     { return "/v1/private-origins/plans/" + taskID }
func StateKey(hostID string) string    { return "/v1/private-origins/hosts/" + hostID }
func WorkPlanKey(workID string) string { return "/v1/private-origins/work-plans/" + workID }

func ReadPlan(ctx context.Context, reader hostbindings.Reader, taskID string, revision int64,
) (keyvalue.Versioned[Plan], error) {
	if ids.Validate(ids.KindTask, taskID) != nil {
		return keyvalue.Versioned[Plan]{}, recordcodec.CorruptRecord()
	}
	plan, err := read[Plan](ctx, reader, PlanKey(taskID), planKind, revision)
	if err == nil && plan.Revision != 0 && (!plan.Record.valid() || plan.Record.Capture.TaskID != taskID ||
		plan.Record.WorkItemID != "") {
		return keyvalue.Versioned[Plan]{}, recordcodec.CorruptRecord()
	}
	return plan, err
}

func ReadWorkPlan(ctx context.Context, reader hostbindings.Reader, workID string, revision int64,
) (keyvalue.Versioned[Plan], error) {
	if ids.Validate(ids.KindWorkItem, workID) != nil {
		return keyvalue.Versioned[Plan]{}, recordcodec.CorruptRecord()
	}
	plan, err := read[Plan](ctx, reader, WorkPlanKey(workID), planKind, revision)
	if err == nil && plan.Revision != 0 && (!plan.Record.valid() || plan.Record.WorkItemID != workID) {
		return keyvalue.Versioned[Plan]{}, recordcodec.CorruptRecord()
	}
	return plan, err
}

func ReadState(ctx context.Context, reader hostbindings.Reader, hostID string, revision int64,
) (keyvalue.Versioned[State], error) {
	if ids.Validate(ids.KindHost, hostID) != nil {
		return keyvalue.Versioned[State]{}, recordcodec.CorruptRecord()
	}
	state, err := read[State](ctx, reader, StateKey(hostID), stateKind, revision)
	if err != nil {
		return state, err
	}
	if state.Revision == 0 {
		state.Record.HostID = hostID
	}
	if state.Record.HostID != hostID || !state.Record.valid() {
		return keyvalue.Versioned[State]{}, recordcodec.CorruptRecord()
	}
	return state, nil
}

func PlanGuard(plan keyvalue.Versioned[Plan]) workqueue.Change {
	return guard(planKey(plan.Record), plan.Revision)
}

func planKey(plan Plan) string {
	if plan.WorkItemID != "" {
		return WorkPlanKey(plan.WorkItemID)
	}
	return PlanKey(plan.Capture.TaskID)
}

// OwnsPending identifies one reservation even when its parent Task owns several work items.
func (state State) OwnsPending(taskID, workID string) bool {
	return taskID != "" && state.PendingTaskID == taskID && state.PendingWorkItemID == workID
}

func StateGuard(state keyvalue.Versioned[State]) workqueue.Change {
	return guard(StateKey(state.Record.HostID), state.Revision)
}

func guard(key string, revision int64) workqueue.Change {
	return workqueue.Change{Conditions: []keyvalue.Condition{{Key: key, ModRevision: revision}}}
}

func (plan Plan) valid() bool {
	if plan.WorkItemID != "" && ids.Validate(ids.KindWorkItem, plan.WorkItemID) != nil ||
		plan.Capture.Validate() != nil || plan.Executor.Validate() != nil || plan.Executor.Executor != workexecution.Agent ||
		plan.Executor.HostID != plan.Capture.HostID ||
		plan.ProcessGeneration == [16]byte{} ||
		len(plan.Guards) == 0 ||
		len(plan.Guards) > MaximumCaptureGuards {
		return false
	}
	var present bool
	for index, condition := range plan.Guards {
		if condition.Key == "" || condition.Prefix || condition.ModRevision < 0 ||
			index > 0 && plan.Guards[index-1].Key >= condition.Key ||
			strings.HasPrefix(condition.Key, "/v1/private-origins/") {
			return false
		}
		present = present || condition.ModRevision > 0
	}
	return present
}

func (state State) valid() bool {
	if ids.Validate(ids.KindHost, state.HostID) != nil || state.Authorized && state.PendingTaskID == "" ||
		state.PendingTaskID != "" && ids.Validate(ids.KindTask, state.PendingTaskID) != nil ||
		state.PendingWorkItemID != "" && (state.PendingTaskID == "" ||
			ids.Validate(ids.KindWorkItem, state.PendingWorkItemID) != nil) {
		return false
	}
	applied := state.Applied
	if applied == nil {
		return true
	}
	expected, err := applied.Manifest.Observation()
	proof := ingressexecution.PrivateOriginReport{Result: ingressexecution.Applied, Observation: &applied.Observation,
		RuntimeID: applied.RuntimeID}
	return err == nil && expected == applied.Observation && proof.Validate() == nil &&
		applied.Executor.Validate() == nil && applied.Executor.Executor == workexecution.Agent &&
		applied.Executor.HostID == state.HostID && applied.OriginAddress.Addr().Is4() &&
		applied.OriginAddress.Addr().IsPrivate() && applied.OriginAddress.Port() == ingressexecution.PrivateRelayPort &&
		dnsname.Valid(applied.OriginName) && applied.OriginSPKI != [32]byte{}
}

func matchesPredecessor(state State, plan ingressexecution.PrivateOriginPlan) bool {
	if state.HostID != plan.HostID {
		return false
	}
	applied := state.Applied
	if applied == nil {
		return plan.Previous.Generation == 0 && len(plan.Manifest.Routes) == 1
	}
	if applied.Observation != plan.Previous || applied.RuntimeID != plan.PreviousRuntimeID ||
		applied.OriginAddress != plan.OriginAddress || applied.OriginName != plan.OriginName ||
		applied.OriginSPKI != plan.OriginSPKI || slices.Contains(applied.Manifest.Routes, plan.Added) ||
		len(applied.Manifest.Routes)+1 != len(plan.Manifest.Routes) {
		return false
	}
	proposed := make(map[ingressexecution.PrivateOriginRoute]struct{}, len(plan.Manifest.Routes))
	for _, route := range plan.Manifest.Routes {
		proposed[route] = struct{}{}
	}
	for _, route := range applied.Manifest.Routes {
		if _, ok := proposed[route]; !ok {
			return false
		}
	}
	return true
}

func read[T any](ctx context.Context, reader hostbindings.Reader, key, kind string, revision int64,
) (keyvalue.Versioned[T], error) {
	if err := keyvalue.ValidateContext(ctx); err != nil {
		return keyvalue.Versioned[T]{}, err
	}
	if reader == nil || revision < 0 {
		return keyvalue.Versioned[T]{}, recordcodec.CorruptRecord()
	}
	result, err := reader.GetMany(ctx, keyvalue.GetManyRequest{Keys: []string{key}, Revision: revision})
	if err != nil {
		return keyvalue.Versioned[T]{}, err
	}
	if result == nil || result.ReadRevision <= 0 || len(result.Values) != 1 ||
		revision > 0 && result.ReadRevision != revision {
		return keyvalue.Versioned[T]{}, recordcodec.CorruptRecord()
	}
	defer keyvalue.ClearValues(result.Values)
	value := result.Values[0]
	if value == nil {
		return keyvalue.Versioned[T]{ReadRevision: result.ReadRevision}, nil
	}
	if value.Key != key || value.ModRevision <= 0 || value.ModRevision > result.ReadRevision {
		return keyvalue.Versioned[T]{}, recordcodec.CorruptRecord()
	}
	record, err := recordcodec.Decode[T](value.Value, kind)
	if err != nil {
		return keyvalue.Versioned[T]{}, err
	}
	return keyvalue.Versioned[T]{ReadRevision: result.ReadRevision, Revision: value.ModRevision, Record: record}, nil
}

func conflict() error {
	return errs.New(errs.KindStateConflict, "private origin publication authority changed")
}
