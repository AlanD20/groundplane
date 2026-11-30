package operations

import (
	"reflect"
	"testing"

	testcomposeidentity "github.com/AlanD20/groundplane/internal/controller/composeidentity"
	"github.com/AlanD20/groundplane/internal/controller/desiredrevision"
	requestidempotency "github.com/AlanD20/groundplane/internal/controller/idempotency"
	"github.com/AlanD20/groundplane/internal/core"
	infraetcd "github.com/AlanD20/groundplane/internal/infra/etcd"
	testenvironmentprojection "github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	testservices "github.com/AlanD20/groundplane/internal/infra/etcd/services"
	apiTypes "github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// Rationale: the public create boundary must retain a secret literal only as
// transient generation input while producing a valid redacted durable shape.
func TestPrepareEntryCreationAcceptsTransientSecretLiteral(t *testing.T) {
	t.Parallel()
	input := apiTypes.EntryCreateRequest{
		EnvironmentID: "env_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		Type:          "env",
		Key:           "TOKEN",
		Source:        apiTypes.EntrySource{Kind: "literal", Literal: "private"},
		Exposure:      []string{"worker", "api"},
		Secret:        true,
		Encryption:    "none",
	}
	entry, err := prepareEntryCreation(input)
	if err != nil {
		t.Fatalf("prepareEntryCreation() error = %v", err)
	}
	if entry.Source.Literal != "private" ||
		entry.Encrypted() ||
		!entry.ValueMetadataProtected() ||
		len(entry.Exposure) != 2 ||
		entry.Exposure[0] != "api" ||
		entry.Exposure[1] != "worker" {
		t.Fatalf("prepareEntryCreation() = %#v", entry)
	}
	persisted := entry
	persisted.Source.Literal = ""
	if err := persisted.Validate(); err != nil {
		t.Fatalf("redacted Entry validation error = %v", err)
	}
}

func TestExpectedServiceEntryRejectsSameNameReplacement(t *testing.T) {
	t.Parallel()
	const service = "svc_01ARZ3NDEKTSV4RRFFQ69G5FAV"
	const replacement = "svc_01ARZ3NDEKTSV4RRFFQ69G5FAW"
	bound := infraetcd.EntryMutationBindings{ServiceIDs: []string{service}}
	if err := requireExpectedServiceExposure(service, bound); err != nil {
		t.Fatal(err)
	}
	if kind, _ := errs.KindOf(requireExpectedServiceExposure(replacement, bound)); kind != errs.KindStateConflict {
		t.Fatalf("same-name replacement accepted, error Kind = %v", kind)
	}
	if err := requireExpectedServiceExposure("", bound); err != nil {
		t.Fatalf("existing named Entry rejected: %v", err)
	}
	owned := testenvironmentprojection.EnvironmentOwnedIdentities{
		Services: []testenvironmentprojection.OwnedIdentity{{ID: service, Name: "api"}},
	}
	if names, err := infraetcd.ResolveEntryMutationExposureFrom(owned, bound); err != nil ||
		!reflect.DeepEqual(names, []string{"api"}) {
		t.Fatalf("stable Service did not resolve within its publication snapshot: %v %v", names, err)
	}
	owned.Services[0].ID = replacement
	_, err := infraetcd.ResolveEntryMutationExposureFrom(owned, bound)
	if kind, _ := errs.KindOf(err); kind != errs.KindServiceNotFound {
		t.Fatalf("publication admitted a same-name replacement, error = %v", err)
	}
}

func TestGuardedSecretEntryReplayAndRedaction(t *testing.T) {
	t.Parallel()
	const environment = "env_01ARZ3NDEKTSV4RRFFQ69G5FAV"
	const service = "svc_01ARZ3NDEKTSV4RRFFQ69G5FAV"
	const replacement = "svc_01ARZ3NDEKTSV4RRFFQ69G5FAW"
	const task = "task_01ARZ3NDEKTSV4RRFFQ69G5FAV"
	input := apiTypes.EntryCreateRequest{EnvironmentID: environment, Type: "env", Key: "TOKEN",
		Source: apiTypes.EntrySource{Kind: "literal", Literal: "fixture-secret"}, Exposure: []string{"api"},
		Secret: true, Encryption: "age", ExpectedExposureServiceID: service}
	entry, err := prepareEntryCreation(input)
	if err != nil || !entry.Encrypted() || entry.Source.Literal != "fixture-secret" {
		t.Fatalf("encrypted literal was not retained for its generation: %v", err)
	}
	record, _, err := entryDesiredCandidateRecord(environment, nil,
		entryDesiredMutationRequest{action: entryDesiredMutationCreate, desired: entry}, task)
	if err != nil || record.Entry.Source.Literal != "" || !record.Entry.Encrypted() ||
		!reflect.DeepEqual(record.Entry.Exposure, []string{"api"}) {
		t.Fatalf("protected Entry metadata did not preserve only the scoped declaration: %v", err)
	}
	coordinator, err := requestidempotency.NewCoordinator(secretReadTestProtector(t))
	if err != nil {
		t.Fatal(err)
	}
	replay := durableEntryCreationIdempotency{coordinator: coordinator}
	captured, err := replay.Prepare(t.Context(), environment, entry, nil, service)
	if err != nil {
		t.Fatal(err)
	}
	defer captured.candidate.Destroy()
	defer clear(captured.durable.Ciphertext)
	for _, expected := range []string{service, replacement, ""} {
		attempt, err := replay.Prepare(t.Context(), environment, entry, nil, expected)
		if err != nil {
			t.Fatal(err)
		}
		matches, err := replay.MatchesStaged(t.Context(), attempt, captured.durable)
		attempt.candidate.Destroy()
		clear(attempt.durable.Ciphertext)
		if err != nil || matches != (expected == service) {
			t.Fatalf("protected replay selection for %q = %v, %v", expected, matches, err)
		}
	}
}

func TestEntryDesiredProjectionUsesAuthoritativeServiceIdentities(t *testing.T) {
	t.Parallel()
	const (
		environmentID = "env_01ARZ3NDEKTSV4RRFFQ69G5FAV"
		serviceID     = "svc_01ARZ3NDEKTSV4RRFFQ69G5FAV"
		zoneID        = "net_01ARZ3NDEKTSV4RRFFQ69G5FAV"
	)
	candidate := desiredrevision.CloneProjection(testenvironmentprojection.EnvironmentComposeProjection{
		EnvironmentID: environmentID,
		DesiredZones: []testenvironmentprojection.EnvironmentZoneProjection{{
			EnvironmentID: environmentID,
			Desired: core.Zone{
				ID: zoneID, Name: "private", Subnet: "10.40.0.0/24",
				OwnerKind: core.ZoneOwnerEnvironment, OwnerID: environmentID,
			},
		}},
		DesiredServices: []testservices.EnvironmentServiceProjection{{
			EnvironmentID: environmentID,
			Desired:       core.Service{ID: serviceID, Name: "api", Image: "example/api:1"},
		}},
		DesiredRoutes: []testenvironmentprojection.EnvironmentRouteProjection{{
			EnvironmentID: environmentID,
			Desired: core.Route{
				ID: "rte_01ARZ3NDEKTSV4RRFFQ69G5FAV", Host: "api.example.test", Path: "/",
				TargetServiceID: serviceID, TargetPort: 8080, Exposure: "public",
			},
			DesiredGeneration: 1,
		}},
	})
	identities, err := entryDesiredServiceIdentities(candidate)
	if err != nil {
		t.Fatal(err)
	}
	want := []testcomposeidentity.Resource{{ID: serviceID, Name: "api"}}
	if !reflect.DeepEqual(identities, want) || len(candidate.DesiredZones) != 1 ||
		len(candidate.DesiredServices) != 1 || len(candidate.DesiredRoutes) != 1 {
		t.Fatalf("Entry candidate identities = %#v, candidate = %#v", identities, candidate)
	}
}

// Rationale: file ownership is explicit even at zero, and the all-ones uid
// sentinel rejected by the Agent must be rejected before mutation.
func TestPrepareEntryCreationValidatesFileOwnershipRange(t *testing.T) {
	t.Parallel()
	zero := int64(0)
	invalid := int64(1<<32 - 1)
	base := apiTypes.EntryCreateRequest{
		EnvironmentID: "env_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		Type:          "file", Path: "config/app.ini", UID: &zero, GID: &zero,
		Source:   apiTypes.EntrySource{Kind: "literal", Literal: "enabled=true"},
		Exposure: []string{"all"},
	}
	if _, err := prepareEntryCreation(base); err != nil {
		t.Fatalf("prepareEntryCreation(explicit zero) error = %v", err)
	}
	base.UID = &invalid
	_, err := prepareEntryCreation(base)
	kind, _ := errs.KindOf(err)
	if kind != errs.KindValidationFailed {
		t.Fatalf("prepareEntryCreation(invalid uid) error = %v", err)
	}
}
