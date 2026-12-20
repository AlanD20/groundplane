package backingfence

import (
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func TestInterruptedMySQLFinalDataReopensOnlyExactLateFence(t *testing.T) {
	input, _ := mySQLFinalDataFixture(t)
	old := input.Fence.Attempt
	replacement := old.Executor
	replacement.Generation++
	late := old.Deadline.Add(time.Minute)
	recovery := MySQLInterruptedEndpointRecovery{Replacement: replacement, Revision: input.FinalDataRevision + 1,
		AdmittedAt: late, ExpiresAt: late.Add(time.Minute)}
	original, err := executionplan.DecodeMySQLFenceReport(input.FenceReport)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := openInterruptedMySQLFinalDataFence(input, recovery, late); err != nil {
		t.Fatalf("the original timely fence cannot be reopened: %v", err)
	}
	receipt, err := executionplan.DecodeMySQLFenceReceiptAck(input.FenceAck, input.FenceReport)
	if err != nil {
		t.Fatal(err)
	}
	fenceLease := input.Fence.GrantRevision + 1
	scope := &agentpb.BackingChangeMySQLFenceReadbackScope{
		Original: input.FenceReport.GetScope(), ForwardStartedAtUnixNano: old.StartedAt.UnixNano(),
		OriginalGrantedAtUnixNano: input.FenceGrantedAt.UnixNano(), ReplacementHostId: replacement.HostID,
		ReplacementAgentId: replacement.AgentID, ReplacementGeneration: replacement.Generation,
		LeaseRevision: fenceLease, AdmittedAtUnixNano: late.UnixNano(),
		ExpiresAtUnixNano: late.Add(executionplan.MySQLReplacementReadbackTTL).UnixNano(),
	}
	original.ObservedAt = late.Add(time.Second)
	recovered, err := executionplan.EncodeMySQLFenceReadbackReport(scope, original)
	if err != nil {
		t.Fatal(err)
	}
	input.FenceReport = recovered.GetObserved()
	input.FenceAck, err = executionplan.EncodeMySQLFenceReceiptAck(input.FenceReport, receipt, fenceLease+1)
	if err != nil {
		t.Fatal(err)
	}
	input.FinalDataRevision = fenceLease + 2
	recovery.Revision = input.FinalDataRevision + 1
	recovery.AdmittedAt = late.Add(2 * time.Second)
	at := late.Add(3 * time.Second)
	proof, err := openInterruptedMySQLFinalDataFence(input, recovery, at)
	if err != nil || proof.Absence == nil || !proof.ObservedAt.Equal(original.ObservedAt) {
		t.Fatalf("authenticated late fence was not reopened: %v", err)
	}
	if _, err := openMySQLFinalDataFence(input, at); err == nil {
		t.Fatal("late recovery authority leaked into the ordinary final-data path")
	}
	for _, trial := range []struct {
		name string
		edit func(*MySQLFinalDataInput, *MySQLInterruptedEndpointRecovery)
	}{
		{"substituted historical grant", func(input *MySQLFinalDataInput, _ *MySQLInterruptedEndpointRecovery) {
			input.FenceGrantedAt = input.FenceGrantedAt.Add(-time.Second)
		}},
		{"before fence observation", func(_ *MySQLFinalDataInput, recovery *MySQLInterruptedEndpointRecovery) { recovery.AdmittedAt = late }},
		{"different Agent at same generation", func(_ *MySQLFinalDataInput, recovery *MySQLInterruptedEndpointRecovery) {
			recovery.Replacement.AgentID = ids.New(ids.KindAgent)
		}},
		{"stale final-data lease", func(input *MySQLFinalDataInput, recovery *MySQLInterruptedEndpointRecovery) {
			recovery.Revision = input.FinalDataRevision
		}},
	} {
		t.Run(trial.name, func(t *testing.T) {
			changed, lease := input, recovery
			trial.edit(&changed, &lease)
			if _, err := openInterruptedMySQLFinalDataFence(changed, lease, at); err == nil {
				t.Fatal("changed fence or lease authorized readback")
			}
		})
	}
	input.FenceReport, err = executionplan.EncodeMySQLFenceReport(scope.GetOriginal(), original)
	if err != nil {
		t.Fatal(err)
	}
	input.FenceAck, err = executionplan.EncodeMySQLFenceReceiptAck(input.FenceReport, receipt, fenceLease+1)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := openInterruptedMySQLFinalDataFence(input, recovery, at); err == nil {
		t.Fatal("an ordinary fence recorded after the original deadline authorized readback")
	}
}
