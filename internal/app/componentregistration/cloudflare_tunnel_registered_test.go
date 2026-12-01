package componentregistration

import (
	"testing"

	componentsdk "github.com/AlanD20/groundplane-component-sdk/component"
	"github.com/AlanD20/groundplane/internal/core"
)

// Rationale: the production registration must preserve either reviewed
// credential reference when it delegates to the Tunnel planner.
func TestRegisteredCloudflareTunnelPlansBothCredentialSources(t *testing.T) {
	t.Parallel()
	const (
		environmentID = "env_01ARZ3NDEKTSV4RRFFQ69G5FAV"
		tunnelID      = "cmp_01ARZ3NDEKTSV4RRFFQ69G5FAW"
		tunnelService = "svc_01ARZ3NDEKTSV4RRFFQ69G5FAW"
		secretID      = "sec_01ARZ3NDEKTSV4RRFFQ69G5FAV"
		privateID     = "net_01ARZ3NDEKTSV4RRFFQ69G5FAV"
		frontendID    = "net_01ARZ3NDEKTSV4RRFFQ69G5FAW"
	)
	environment := core.Environment{ID: environmentID, Zones: map[string]core.Zone{
		"private": {
			ID: privateID, Name: "private", Internal: true,
			OwnerKind: core.ZoneOwnerEnvironment, OwnerID: environmentID,
		},
		"frontend": {
			ID: frontendID, Name: "frontend",
			OwnerKind: core.ZoneOwnerEnvironment, OwnerID: environmentID,
		},
	}}
	tunnel := core.Component{
		ID: tunnelID, Owner: core.ComponentOwnerEnvironment, OwnerID: environmentID,
		Kind: core.ComponentKindEdgeCloudflare, Enabled: true,
		Config: core.ComponentConfig{
			CloudflareTunnel: &core.CloudflareTunnelComponentConfig{
				ZoneIDs: []string{privateID, frontendID}, SecretID: secretID,
			},
		},
		GeneratedServices: []string{tunnelService},
	}
	catalog, err := NewCatalog()
	if err != nil {
		t.Fatal(err)
	}
	registration, err := registeredCloudflareTunnelEnvironmentComponent(catalog)
	if err != nil {
		t.Fatal(err)
	}
	plan, err := registration.Plan(environment, tunnel)
	if err != nil {
		t.Fatalf("PlanCloudflareTunnel() error = %v", err)
	}
	if len(plan.Services) != 1 || len(plan.Services[0].SecretEnvironment) != 1 {
		t.Fatal("planner did not emit exactly one Project Secret binding")
	}
	secretBinding := plan.Services[0].SecretEnvironment[0]
	if secretBinding.SecretID != secretID || secretBinding.EntryID != "" {
		t.Fatal("planner changed the Project Secret reference")
	}
	// Switching the same Component to its Environment Entry must select only
	// that opaque Entry, without retaining the former Project Secret.
	environment.Entries = []core.EnvEntry{
		{
			ID:       "ev_01ARZ3NDEKTSV4RRFFQ69G5FAV",
			Kind:     core.EntryKindEnv,
			Key:      "TOKEN",
			Secret:   true,
			Source:   core.EntrySource{Kind: core.SourceLiteral},
			Exposure: []string{core.EntryExposureEdgeTunnel},
		},
	}
	tunnel.Config.CloudflareTunnel.SecretID = ""
	tunnel.Config.CloudflareTunnel.TokenEntry = "TOKEN"
	entryPlan, err := registration.Plan(environment, tunnel)
	if err != nil {
		t.Fatalf("plan with Environment Entry: %v", err)
	}
	if len(entryPlan.Services) != 1 || len(entryPlan.Services[0].SecretEnvironment) != 1 {
		t.Fatal("planner did not emit exactly one Environment Entry binding")
	}
	binding := entryPlan.Services[0].SecretEnvironment[0]
	if binding.EntryID != environment.Entries[0].ID || binding.SecretID != "" {
		t.Fatal("planner retained another credential source")
	}
	if componentsdk.DigestEnvironmentPlan(entryPlan) == componentsdk.DigestEnvironmentPlan(plan) {
		t.Fatal("credential switch did not change the plan digest")
	}
}
