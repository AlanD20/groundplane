package postgrescandidateaccess

import (
	"context"
	"encoding/base64"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

func TestReconcileUsesOneCredentialPerOwnerAndOnlyMissingApprovedGrant(t *testing.T) {
	plan, catalog := candidateFixture(t)
	backend := &candidateStub{catalog: catalog}
	var used []Generation
	proof, err := plan.Reconcile(
		t.Context(),
		backend,
		func(_ context.Context, generation Generation, consume func([]byte) error) error {
			used = append(used, generation)
			return consume(fixturePassword())
		},
	)
	if err != nil || proof.Scope != catalog.Scope || proof.ConsumerCount != 3 || proof.CredentialsVerified != 2 ||
		proof.CatalogSHA256 == "" {
		t.Fatalf("approved access could not be reconciled: %v", err)
	}
	first, second := plan.review.Credentials[0], plan.review.Credentials[1]
	if !slices.Equal(used, []Generation{first.Generation, second.Generation}) ||
		!slices.Equal(
			backend.installed,
			[]string{first.Role, second.Role},
		) || !slices.Equal(backend.verified, backend.installed) ||
		!slices.Equal(
			backend.grants,
			[]Grant{{Role: first.Role, Database: second.Database, DatabaseOwner: second.Role}},
		) {
		t.Fatal("inherited consumer or historical ACL added operations outside the approved closure")
	}
}

func TestReconcileRejectsUnknownHistoricalAccessBeforeObtainingAnyCredential(t *testing.T) {
	for _, test := range []struct {
		name string
		edit func(*Catalog)
	}{
		{"foreign candidate", func(c *Catalog) { c.Scope.VolumeID = ids.New(ids.KindVolume) }},
		{"unexpected login", func(c *Catalog) { c.Roles = append(c.Roles, Role{Name: "retired", Login: true}) }},
		{"elevated consumer", func(c *Catalog) { c.Roles[1].Elevated = true }},
		{"implicit membership", func(c *Catalog) { c.Memberships = []Membership{{Member: c.Roles[1].Name, Role: "postgres"}} }},
		{"missing database", func(c *Catalog) { c.Databases = c.Databases[:1]; c.Access = c.Access[:2] }},
		{"foreign database owner", func(c *Catalog) { c.Databases[1].Owner = "postgres" }},
		{"unapproved historic grant", func(c *Catalog) { c.Access[2].Profile = ManagedGrant }},
		{"unknown inherited access", func(c *Catalog) { c.Access[2].Profile = Unclassified }},
		{"incomplete projection", func(c *Catalog) { c.Access = c.Access[:3] }},
	} {
		t.Run(test.name, func(t *testing.T) {
			plan, catalog := candidateFixture(t)
			test.edit(&catalog)
			backend := &candidateStub{catalog: catalog}
			proof, err := plan.Reconcile(
				t.Context(),
				backend,
				func(context.Context, Generation, func([]byte) error) error {
					t.Fatal("invalid candidate inventory obtained a password")
					return nil
				},
			)
			if err == nil || proof != (Proof{}) || len(backend.grants)+len(backend.installed) != 0 {
				t.Fatal("invalid catalog obtained reconciliation proof or reached a mutation")
			}
		})
	}
}

func TestReconcileRequiresPostMutationAccessEvidenceAndEachCredentialCheck(t *testing.T) {
	for _, test := range []struct {
		name string
		edit func(*candidateStub)
	}{
		{"unobserved grant", func(backend *candidateStub) { backend.skipGrant = true }},
		{"credential diagnostic redaction", func(backend *candidateStub) { backend.returnPrivateError = true }},
	} {
		t.Run(test.name, func(t *testing.T) {
			plan, catalog := candidateFixture(t)
			backend := &candidateStub{catalog: catalog}
			test.edit(backend)
			proof, err := plan.Reconcile(
				t.Context(),
				backend,
				func(_ context.Context, _ Generation, consume func([]byte) error) error {
					return consume(fixturePassword())
				},
			)
			if err == nil || proof != (Proof{}) || strings.Contains(err.Error(), "private test value") {
				t.Fatalf("unverified access obtained promotion proof or leaked a private diagnostic: %v", err)
			}
		})
	}
}

func TestReviewRejectsInheritedCredentialOutsideOwnerClosure(t *testing.T) {
	plan, _ := candidateFixture(t)
	review := plan.review
	review.Consumers[2].CredentialAttachID = ids.New(ids.KindAttach)
	if _, err := CaptureReview(ids.New(ids.KindPlan), review); err == nil {
		t.Fatal("review accepted alias borrowing an unapproved password")
	}
}

func candidateFixture(t *testing.T) (Plan, Catalog) {
	t.Helper()
	input := func(fill string) workexecution.Input {
		return workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat(fill, 64)}
	}
	artifact, absence := input("a"), input("b")
	plan := backingchange.Plan{ID: ids.New(ids.KindPlan), BackingProject: ids.New(ids.KindProject),
		Environment: ids.New(
			ids.KindEnvironment,
		), Service: ids.New(ids.KindService), Operation: backingchange.RestoreInstance,
		Mode: backingchange.Direct, Maintenance: true, RecoveryPoint: ids.New(ids.KindRecoveryPoint),
		PriorAbsence: &absence, RestoreArtifact: &artifact, CandidateVolume: ids.New(ids.KindVolume),
		CandidateInput: input("c"), Consumers: input("d")}
	planRef, err := plan.Reference()
	if err != nil {
		t.Fatal(err)
	}
	cutover, err := (backingchange.Cutover{Plan: planRef}).Begin(plan)
	if err != nil {
		t.Fatal(err)
	}
	startedAt := time.Now().UTC()
	attempt := workexecution.Attempt{
		ID:         ids.New(ids.KindAttempt),
		TaskID:     ids.New(ids.KindTask),
		WorkItemID: ids.New(ids.KindWorkItem),
		Number:     1,
		Executor: workexecution.Identity{Executor: workexecution.Agent, HostID: ids.New(ids.KindHost),
			AgentID: ids.New(ids.KindAgent), Generation: 1},
		Direction:  workexecution.Forward,
		Input:      planRef,
		AssignedAt: startedAt,
		StartedAt:  &startedAt,
		Deadline:   startedAt.Add(time.Minute),
	}
	credential := func(service string) Credential {
		id := ids.New(ids.KindAttach)
		body := strings.TrimPrefix(id, "att_")
		role := service + "_" + strings.ToLower(body[10:16])
		return Credential{
			Generation: Generation{AttachID: id, Revision: 12, CiphertextSHA256: strings.Repeat("a", 64)},
			Role:       role,
			Database:   role,
		}
	}
	first, second := credential("api"), credential("worker")
	first.GrantAttachIDs = []string{second.Generation.AttachID}
	review := Review{Closure: plan.Consumers, Credentials: []Credential{first, second}, Consumers: []Consumer{
		{AttachID: first.Generation.AttachID, CredentialAttachID: first.Generation.AttachID},
		{AttachID: second.Generation.AttachID, CredentialAttachID: second.Generation.AttachID},
		{AttachID: ids.New(ids.KindAttach), CredentialAttachID: first.Generation.AttachID},
	}}
	reviewRef, err := CaptureReview(ids.New(ids.KindPlan), review)
	if err != nil {
		t.Fatal(err)
	}
	scope := Scope{
		TaskID:                     attempt.TaskID,
		AttemptID:                  attempt.ID,
		HostID:                     attempt.Executor.HostID,
		PointID:                    plan.RecoveryPoint,
		VolumeID:                   plan.CandidateVolume,
		ContainerID:                strings.Repeat("e", 64),
		ContainerStartedAtUnixNano: startedAt.UnixNano(),
		GrantRevision:              17,
		Plan:                       planRef,
		Review:                     reviewRef,
	}
	bound, err := Open(plan, attempt, *cutover.Pending, scope, review)
	if err != nil {
		t.Fatal(err)
	}
	catalog := Catalog{Scope: scope, Roles: []Role{{Name: "postgres", Elevated: true, Login: true},
		{Name: first.Role}, {Name: second.Role, Login: true}}, Databases: []Database{
		{
			Name:             first.Database,
			Owner:            first.Role,
			AllowConnections: true,
		}, {Name: second.Database, Owner: second.Role, AllowConnections: true},
	}, Access: []EffectiveAccess{
		{
			Role:     first.Role,
			Database: first.Database,
			Profile:  OwnDatabase,
		}, {Role: first.Role, Database: second.Database, Profile: NoAccess},
		{
			Role:     second.Role,
			Database: first.Database,
			Profile:  NoAccess,
		}, {Role: second.Role, Database: second.Database, Profile: OwnDatabase},
	}}
	return bound, catalog
}

type candidateStub struct {
	catalog             Catalog
	installed, verified []string
	grants              []Grant
	skipGrant           bool
	returnPrivateError  bool
}

func (backend *candidateStub) Observe(context.Context, Scope) (Catalog, error) {
	return backend.catalog, nil
}

func (backend *candidateStub) InstallCredential(_ context.Context, _ Scope, role string, _ []byte) error {
	backend.installed = append(backend.installed, role)
	for index := range backend.catalog.Roles {
		if backend.catalog.Roles[index].Name == role {
			backend.catalog.Roles[index].Login = true
		}
	}
	return nil
}

func (backend *candidateStub) VerifyCredential(_ context.Context, _ Scope, role string, _ []byte) error {
	if backend.returnPrivateError {
		return conflict("private test value")
	}
	backend.verified = append(backend.verified, role)
	return nil
}

func (backend *candidateStub) Grant(_ context.Context, _ Scope, grant Grant) error {
	backend.grants = append(backend.grants, grant)
	if !backend.skipGrant {
		for index, row := range backend.catalog.Access {
			if row.Role == grant.Role && row.Database == grant.Database {
				backend.catalog.Access[index].Profile = ManagedGrant
			}
		}
	}
	return nil
}

func fixturePassword() []byte {
	fixture := make([]byte, base64.RawURLEncoding.EncodedLen(32))
	base64.RawURLEncoding.Encode(fixture, make([]byte, 32))
	return fixture
}
