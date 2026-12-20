package backupplanning

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"slices"
	"strings"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/jcs"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

func TestDatabaseReplacementPostgresUsesObservedRoleLinksAndUnboundDatabases(t *testing.T) {
	root, request, target, catalog := postgresReplacementFixture(t)
	reader := func(_ context.Context, input PostgresDatabaseReplacementCatalogRequest) (executionplan.PostgresRecoveryCatalogObservation, error) {
		if input.Target != target || input.Authority != request.Authority ||
			input.ReadRevision != request.ReadRevision {
			t.Fatalf("catalog observer received changed runtime authority: %+v", input)
		}
		return executionplan.PostgresRecoveryCatalogObservation{
			Target:  target,
			Storage: change.PostgresStorageIdentity{Device: 1, Inode: 2},
			Catalog: catalog,
		}, nil
	}
	selectRuntime := func(_ context.Context, revision int64, authority DatabaseReplacementInventoryAuthority) (executionplan.PostgresRecoveryCatalogTarget, error) {
		if revision != request.ReadRevision || authority != request.Authority {
			t.Fatalf("runtime selected outside fixed revision: %d %+v", revision, authority)
		}
		return target, nil
	}
	resolver, err := NewPostgresDatabaseReplacementInventoryResolver(root, selectRuntime, reader)
	if err != nil {
		t.Fatal(err)
	}
	got, err := resolver(context.Background(), request)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"postgres", "app_abcdef", "reports_abcdeg", "Outside assets"}
	if len(got.Databases) != len(want) || got.Primary.ContainerID != target.Predecessor.Target.ContainerID {
		t.Fatalf("unbound catalog rows or primary authority lost: %+v", got)
	}
	for index, db := range got.Databases {
		if db.Name != want[index] ||
			slices.Contains(db.ConsumerAttachIDs, request.Access[0].AttachID) != (index == 1 || index == 2) {
			t.Fatalf("unexpected database association: %+v", db)
		}
	}
	pre, err := got.Postgres.referenceDigest(got.Authority, got.Primary)
	if err != nil {
		t.Fatal(err)
	}
	catalog.Roles[2].Name = "Outside account"
	got, err = resolver(context.Background(), request)
	if err != nil {
		t.Fatal(err)
	}
	post, err := got.Postgres.referenceDigest(got.Authority, got.Primary)
	if err != nil || pre == post {
		t.Fatalf("role catalog change did not invalidate review: %v", err)
	}
	catalog.Memberships[0].Inherit = true
	got, err = resolver(context.Background(), request)
	if err != nil || len(got.Databases) != len(want) ||
		!slices.Contains(got.Databases[3].ConsumerAttachIDs, request.Access[0].AttachID) {
		t.Fatalf("actual inherited CONNECT access was lost: %+v %v", got, err)
	}
}

func TestDatabaseReplacementPostgresRejectsForeignRuntimeAndUnprovedGrant(t *testing.T) {
	for _, mode := range []string{"runtime", "observer", "grant", "owner"} {
		t.Run(mode, func(t *testing.T) {
			root, request, target, catalog := postgresReplacementFixture(t)
			expected := target
			switch mode {
			case "runtime":
				request.Authority.AppliedArtifactSHA256 = strings.Repeat("b", 64)
			case "observer":
				expected.Predecessor.Target.ContainerID = strings.Repeat("b", 64)
			case "grant":
				catalog.Databases[3].ACL[0].Grantee = 0
			case "owner":
				catalog.Databases[2].Owner = 20
			}
			selectRuntime := func(context.Context, int64, DatabaseReplacementInventoryAuthority) (executionplan.PostgresRecoveryCatalogTarget, error) {
				return target, nil
			}
			reader := func(context.Context, PostgresDatabaseReplacementCatalogRequest) (executionplan.PostgresRecoveryCatalogObservation, error) {
				if mode == "runtime" {
					t.Fatal("foreign runtime was sent to observer")
				}
				return executionplan.PostgresRecoveryCatalogObservation{Target: expected,
					Storage: change.PostgresStorageIdentity{Device: 1, Inode: 2}, Catalog: catalog}, nil
			}
			resolver, err := NewPostgresDatabaseReplacementInventoryResolver(root, selectRuntime, reader)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := resolver(context.Background(), request); err == nil {
				t.Fatal("unproved catalog linkage was accepted")
			}
		})
	}
}

func postgresReplacementFixture(
	t *testing.T,
) (string, DatabaseReplacementInventoryRequest, executionplan.PostgresRecoveryCatalogTarget,
	postgres16protocol.RecoveryCatalog,
) {
	t.Helper()
	const root = "/var/lib/groundplane/volumes"
	digest := strings.Repeat("a", 64)
	authority := DatabaseReplacementInventoryAuthority{
		ProjectID:     ids.New(ids.KindProject),
		EnvironmentID: ids.New(ids.KindEnvironment),
		ServiceID: ids.New(
			ids.KindService,
		),
		Adapter:               "postgres",
		AdapterVersion:        "16",
		RuntimeRevision:       10,
		IntentRevision:        8,
		RuntimeSHA256:         digest,
		IntentSHA256:          digest,
		AppliedArtifactID:     ids.New(ids.KindConfig),
		AppliedArtifactSHA256: digest,
		LocalImageID:          "sha256:" + digest,
		NetworkID:             ids.New(ids.KindNetwork),
	}
	dir, err := environmentpath.Derive(root, environmentpath.Scope{ProjectKind: environmentpath.ProjectKindBacking,
		ProjectID: authority.ProjectID, EnvironmentID: authority.EnvironmentID})
	if err != nil {
		t.Fatal(err)
	}
	started := time.Date(2026, 12, 6, 8, 0, 0, 0, time.UTC)
	prior := change.DirectPredecessor{HostID: ids.New(ids.KindHost), ServingRevision: authority.RuntimeRevision,
		AppliedArtifactID: authority.AppliedArtifactID, AppliedArtifactSHA256: digest, ConsumerNetworkID: authority.NetworkID,
		AuthorizedVolumeDirectory: dir, Target: change.FenceTarget{
			Engine: change.Postgres, ContainerID: digest, ImageID: authority.LocalImageID, StartedAt: started,
			ProjectID: authority.ProjectID, EnvironmentID: authority.EnvironmentID, ServiceID: authority.ServiceID, ComposeName: "postgres",
			AppliedPlanID: ids.New(
				ids.KindPlan,
			), RenderGeneration: 1, DataVolumeID: ids.New(ids.KindVolume), DataVolumeKey: "postgres_data",
		}}
	raw, err := json.Marshal(prior)
	if err != nil {
		t.Fatal(err)
	}
	canonical, err := jcs.Canonicalize(raw)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(canonical)
	target := executionplan.PostgresRecoveryCatalogTarget{Predecessor: prior,
		PriorReference: workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: hex.EncodeToString(sum[:])}}
	request := DatabaseReplacementInventoryRequest{ReadRevision: 12, Authority: authority,
		Access: []DatabaseReplacementAccess{
			{
				AttachID: ids.New(ids.KindAttach),
				Role:     "app_abcdef",
				Database: "app_abcdef",
				Grants:   []string{"reports_abcdeg"},
			},
		}}
	connect := func(grantee uint32) postgres16protocol.RecoveryCatalogGrant {
		return postgres16protocol.RecoveryCatalogGrant{Grantee: grantee, Grantor: 10, Privilege: "CONNECT"}
	}
	catalog := postgres16protocol.RecoveryCatalog{
		Primary: postgres16protocol.RecoveryCatalogPrimary{
			ServerVersion:       "16.13",
			SystemID:            "7516445958384335921",
			PostmasterStartedAt: started.Add(time.Second),
		},
		Roles: []postgres16protocol.RecoveryCatalogRole{
			{OID: 10, Name: "postgres", Login: true, Superuser: true},
			{OID: 19, Name: "app_abcdef", Login: true},
			{OID: 20, Name: "reports_abcdeg", Login: true},
		},
		Databases: []postgres16protocol.RecoveryCatalogDatabase{
			{
				OID:         1,
				Name:        "template1",
				Owner:       10,
				Template:    true,
				AllowsLogin: true,
				ACL:         []postgres16protocol.RecoveryCatalogGrant{connect(0)},
			},
			{
				OID:         5,
				Name:        "postgres",
				Owner:       10,
				AllowsLogin: true,
				ACL:         []postgres16protocol.RecoveryCatalogGrant{connect(0)},
			},
			{
				OID:         31,
				Name:        "app_abcdef",
				Owner:       19,
				AllowsLogin: true,
				ACL:         []postgres16protocol.RecoveryCatalogGrant{connect(19)},
			},
			{
				OID:         32,
				Name:        "reports_abcdeg",
				Owner:       20,
				AllowsLogin: true,
				ACL:         []postgres16protocol.RecoveryCatalogGrant{connect(19), connect(20)},
			},
			{
				OID:         33,
				Name:        "Outside assets",
				Owner:       20,
				AllowsLogin: true,
				ACL:         []postgres16protocol.RecoveryCatalogGrant{connect(0), connect(20)},
			},
		},
		Memberships: []postgres16protocol.RecoveryCatalogMembership{
			{OID: 100, Role: 20, Member: 19, Grantor: 10, Set: true},
		},
	}
	return root, request, target, catalog
}
