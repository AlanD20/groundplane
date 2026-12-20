package backingchange

import (
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

func TestPlanApprovalBindsRecoveryPointConfigurationAndConsumers(t *testing.T) {
	artifact := workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("e", 64)}
	absence := workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("f", 64)}
	plan := Plan{
		ID: ids.New(ids.KindPlan), BackingProject: ids.New(ids.KindProject),
		Environment: ids.New(ids.KindEnvironment), Service: ids.New(ids.KindService),
		Operation: RestoreInstance, Mode: Managed, EndpointEpoch: 1,
		RecoveryPoint: ids.New(
			ids.KindRecoveryPoint,
		), RestoreArtifact: &artifact, PriorVolume: ids.New(ids.KindVolume), PriorAbsence: &absence,
		CandidateVolume: ids.New(ids.KindVolume),
		CandidateInput:  workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("a", 64)},
		Consumers:       workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("b", 64)},
	}
	// The prior container is missing, but its original volume still exists.
	approval, err := plan.Reference()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := plan.NewCutover(approval); err != nil {
		t.Fatal(err)
	}
	changes := []struct {
		name  string
		apply func(*Plan)
	}{
		{"recovery point", func(p *Plan) { p.RecoveryPoint = ids.New(ids.KindRecoveryPoint) }},
		{"candidate config", func(p *Plan) { p.CandidateInput.SHA256 = strings.Repeat("c", 64) }},
		{"artifact authority", func(p *Plan) {
			changed := *p.RestoreArtifact
			changed.SHA256 = strings.Repeat("f", 64)
			p.RestoreArtifact = &changed
		}},
		{"consumer set", func(p *Plan) { p.Consumers.SHA256 = strings.Repeat("d", 64) }},
		{"endpoint generation", func(p *Plan) { p.EndpointEpoch++ }},
		{"endpoint generation without exact successor", func(p *Plan) { p.EndpointEpoch = maxExactEndpointEpoch }},
		{"same volume", func(p *Plan) { p.CandidateVolume = p.PriorVolume }},
		{"missing absence evidence", func(p *Plan) { p.PriorAbsence = nil }},
		{"direct without maintenance", func(p *Plan) { p.Mode, p.EndpointEpoch = Direct, 0 }},
	}
	for _, change := range changes {
		t.Run(change.name, func(t *testing.T) {
			changed := plan
			change.apply(&changed)
			if _, err := changed.NewCutover(approval); err == nil {
				t.Fatal("original approval authorized the changed plan")
			}
		})
	}
}
