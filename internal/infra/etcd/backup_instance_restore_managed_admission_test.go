package etcd

import (
	"strings"
	"testing"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

func TestInstanceRestoreSubmissionRequiresOneReviewedRuntimeSource(t *testing.T) {
	newInput := func() workexecution.Input {
		return workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: testBackupDigest}
	}
	artifact, prior, endpoint := newInput(), newInput(), newInput()
	plan := change.Plan{
		ID:             ids.New(ids.KindPlan),
		BackingProject: ids.New(ids.KindProject),
		Environment:    ids.New(ids.KindEnvironment),
		Service:        ids.New(ids.KindService),
		Operation:      change.RestoreInstance,
		Mode:           change.Managed,
		EndpointEpoch:  1,
		RecoveryPoint: ids.New(
			ids.KindRecoveryPoint,
		),
		RestoreArtifact: &artifact,
		PriorRuntime:    &prior,
		PriorVolume:     ids.New(ids.KindVolume),
		CandidateInput:  newInput(),
		CandidateVolume: ids.New(ids.KindVolume),
		Consumers:       newInput(),
	}
	approval, err := plan.Reference()
	if err != nil {
		t.Fatal(err)
	}
	// Content and installed topology are checked by the ledger when the mode
	// selection has accepted this unambiguous preparation source.
	managed := BackingInstanceRestoreWorkInput{Plan: plan, Approval: approval, ManagedEndpointApproval: endpoint,
		ManagedPreparation: &executionplan.ManagedPostgresPreparation{Plan: plan, AuthorityInput: endpoint}}
	if err := validateInstanceRestoreInputMode(managed); err != nil {
		t.Fatalf("valid Managed preparation routing failed: %v", err)
	}
	for _, scenario := range []struct {
		name   string
		mutate func(*BackingInstanceRestoreWorkInput)
	}{
		{"missing Managed preparation", func(input *BackingInstanceRestoreWorkInput) { input.ManagedPreparation = nil }},
		{"foreign endpoint approval", func(input *BackingInstanceRestoreWorkInput) {
			input.ManagedEndpointApproval.SHA256 = strings.Repeat("d", 64)
		}},
		{"foreign prepared plan", func(input *BackingInstanceRestoreWorkInput) {
			input.ManagedPreparation.Plan.CandidateInput = newInput()
		}},
		{"extra Direct candidate", func(input *BackingInstanceRestoreWorkInput) { input.Runtime = []byte{1} }},
		{"extra Direct predecessor", func(input *BackingInstanceRestoreWorkInput) { input.PriorRuntime = []byte{1} }},
		{"extra Direct absence", func(input *BackingInstanceRestoreWorkInput) { input.PriorAbsence = []byte{1} }},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			input := managed
			prepared := *managed.ManagedPreparation
			input.ManagedPreparation = &prepared
			scenario.mutate(&input)
			if err := validateInstanceRestoreInputMode(input); err == nil {
				t.Fatal("submission accepted ambiguous or unapproved runtime input")
			}
		})
	}
	direct := BackingInstanceRestoreWorkInput{Plan: plan, Runtime: []byte{1}, PriorRuntime: []byte{2}}
	direct.Plan.Mode, direct.Plan.EndpointEpoch, direct.Plan.Maintenance = change.Direct, 0, true
	if err := validateInstanceRestoreInputMode(direct); err != nil {
		t.Fatalf("Direct restore no longer accepts its ordinary inputs: %v", err)
	}
	direct.ManagedEndpointApproval = endpoint
	if err := validateInstanceRestoreInputMode(direct); err == nil {
		t.Fatal("Direct restore accepted an unrelated Managed endpoint approval")
	}
}
