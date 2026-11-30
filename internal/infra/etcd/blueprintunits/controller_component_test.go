package blueprintunits

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/core/blueprintreconcile"
	etcdstore "github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

// BP-05: an unchanged disabled Component is already Satisfied, but its current
// Controller decision must still settle the exact metadata receipt without
// inventing runtime work or rejecting the no-op Apply forever.
func TestPrepareControllerDisabledComponentSettlementAcceptsSatisfiedUnit(t *testing.T) {
	at := time.Date(2026, time.November, 30, 12, 0, 0, 0, time.UTC)
	environmentID := ids.NewAt(ids.KindEnvironment, at, 1)
	previousTaskID := ids.NewAt(ids.KindTask, at, 2)
	headTaskID := ids.NewAt(ids.KindTask, at, 3)
	componentID := ids.NewAt(ids.KindComponent, at, 4)
	previousOperationID := ids.NewAt(ids.KindOperation, at, 5)
	operationID := ids.NewAt(ids.KindOperation, at, 6)
	target := ResourceKey{Kind: ids.KindComponent, ID: componentID}
	unit := Unit{
		Target: target, Fingerprint: strings.Repeat("a", 64), Writes: []ResourceKey{target},
	}
	snapshot := Snapshot{
		EnvironmentID: environmentID, HeadTaskID: headTaskID, HeadRevision: 17,
		Epoch: EpochRecord{EnvironmentID: environmentID, Sequence: 2}, EpochRevision: 19,
		Desired: &etcdstore.Versioned[DesiredPlan]{
			Record: DesiredPlan{
				EnvironmentID: environmentID, ParentTaskID: headTaskID, Complete: true, Units: []Unit{unit},
			},
			Revision: 18, ReadRevision: 23,
		},
		Applied: []etcdstore.Versioned[AppliedRecord]{{
			Record: AppliedRecord{
				EnvironmentID: environmentID, Target: target, State: Applied, Fingerprint: unit.Fingerprint,
				ParentTaskID: previousTaskID, ControllerOperationID: previousOperationID,
				ControllerComponentRecordRevision: 11, ControllerComponentRuntimeRevision: 12,
			},
			Revision: 16, ReadRevision: 23,
		}},
		ReadRevision: 23,
	}
	selection, err := Select(snapshot)
	selectedTarget := blueprintreconcile.ResourceKey{Kind: target.Kind, ID: target.ID}
	if err != nil || !slices.Contains(selection.Satisfied, selectedTarget) ||
		slices.Contains(selection.Ready, selectedTarget) {
		t.Fatalf("unchanged Component selection = %#v, %v", selection, err)
	}
	plan, err := PrepareControllerDisabledComponentSettlement(snapshot, unit, operationID, 21, 22, true)
	if err != nil {
		t.Fatal(err)
	}
	defer plan.Clear()
	var settled *AppliedRecord
	for _, mutation := range plan.Mutations() {
		if mutation.Key != AppliedKey(environmentID, target) {
			continue
		}
		record, decodeErr := DecodeApplied(mutation.Value)
		if decodeErr != nil {
			t.Fatal(decodeErr)
		}
		settled = &record
	}
	if settled == nil || settled.Target != target || settled.State != Applied ||
		settled.Fingerprint != unit.Fingerprint || settled.ParentTaskID != headTaskID ||
		settled.ControllerOperationID != operationID || settled.ControllerComponentRecordRevision != 21 ||
		settled.ControllerComponentRuntimeRevision != 22 || !settled.ControllerProxySelection ||
		settled.Execution != nil {
		t.Fatalf("settled disabled Component = %#v", settled)
	}
}
