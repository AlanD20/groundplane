package pginstancebackup

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/postgrescandidateaccess"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

func TestInspectRestoreCandidateAccessReattestsPrivateContainerAndStorage(t *testing.T) {
	for _, variant := range []string{"exact candidate", "changed start", "changed storage during query"} {
		t.Run(variant, func(t *testing.T) {
			fixture := newRestoreFixture(t, "")
			verified, err := fixture.executor.PrepareRestoreCandidate(t.Context(), fixture.request, fixture.record)
			if err != nil {
				t.Fatal(err)
			}
			review := postgrescandidateaccess.Review{
				Closure: workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("d", 64)},
			}
			sealed, err := postgrescandidateaccess.CaptureReview(ids.New(ids.KindPlan), review)
			if err != nil {
				t.Fatal(err)
			}
			scope := postgrescandidateaccess.Scope{
				TaskID:    fixture.request.Stage.TaskID,
				AttemptID: fixture.request.Stage.AttemptID,
				HostID: ids.New(
					ids.KindHost,
				),
				PointID:                    fixture.request.PointID,
				VolumeID:                   ids.New(ids.KindVolume),
				ContainerID:                verified.ContainerID,
				ContainerStartedAtUnixNano: verified.StartedAt.UnixNano(),
				GrantRevision:              17,
				Plan:                       review.Closure,
				Review:                     sealed,
			}
			commands := runner.NewFake()
			reads := 0
			commands.RunFunc = func(ctx context.Context, options runner.RunCmdOpts) (runner.Result, error) {
				if slices.Contains(options.Args, "/usr/local/bin/psql") {
					if !slices.Contains(options.Args, verified.ContainerID) ||
						!slices.Contains(options.Args, "--host="+restoreSocketDirectory) ||
						!slices.Contains(options.Args, "--dbname=postgres") ||
						!slices.Contains(options.Args, "--no-password") {
						t.Fatal("catalog inspection attempted a credential or socket outside the exact private runtime")
					}
					reads++
					if variant == "changed storage during query" {
						fixture.fault = "device"
					}
					return runner.Result{
						Stdout: []byte(
							`{"start":"1770000000.000001","roles":[{"name":"postgres","login":true,"elevated":true}],"databases":[],"memberships":[]}`,
						),
					}, nil
				}
				return fixture.run(ctx, options)
			}
			fixture.executor.commands = commands
			if variant == "changed start" {
				fixture.state.StartedAt = fixture.state.StartedAt.Add(time.Second)
			}
			catalog, err := fixture.executor.InspectRestoreCandidateAccess(
				t.Context(),
				fixture.request,
				fixture.recorded,
				verified,
				scope,
				review,
			)
			if variant == "exact candidate" {
				if err != nil || len(catalog.Roles) != 1 || catalog.Scope != scope || reads != 1 {
					t.Fatalf("exact candidate could not be inspected: %v", err)
				}
			} else if err == nil || len(catalog.Roles) != 0 || variant == "changed start" && reads != 0 {
				t.Fatal("changed or foreign candidate emitted a trusted catalog")
			}
		})
	}
}

func TestCandidateAccessCatalogPreservesEachExactPrivatePrivilegeProfile(t *testing.T) {
	const cluster = `{"start":"1770000000.000001","roles":[{"name":"postgres","login":true,"elevated":true},
{"name":"api_5d3f9a","login":true,"elevated":false},{"name":"worker_tsv4rr","login":true,"elevated":false}],
"databases":[{"name":"api_5d3f9a","owner":"api_5d3f9a","AllowConnections":true},
{"name":"worker_tsv4rr","owner":"worker_tsv4rr","AllowConnections":true}],"memberships":[]}`
	const api = `{"start":"1770000000.000001","database":"api_5d3f9a","owner":"api_5d3f9a","rows":[
{"role":"api_5d3f9a","connect":true,"create":true,"temporary":true,"no_local_reference":false,"supported":true,"managed_acl":false},
{"role":"worker_tsv4rr","connect":false,"create":false,"temporary":false,"no_local_reference":true,"supported":true,"managed_acl":false}]}`
	const worker = `{"start":"1770000000.000001","database":"worker_tsv4rr","owner":"worker_tsv4rr","rows":[
{"role":"api_5d3f9a","connect":true,"create":false,"temporary":false,"no_local_reference":false,"supported":true,"managed_acl":true},
{"role":"worker_tsv4rr","connect":true,"create":true,"temporary":true,"no_local_reference":false,"supported":true,"managed_acl":false}]}`
	review := postgrescandidateaccess.Review{
		Credentials: []postgrescandidateaccess.Credential{{Role: "api_5d3f9a"}, {Role: "worker_tsv4rr"}},
	}
	scope := postgrescandidateaccess.Scope{ContainerID: strings.Repeat("a", 64), GrantRevision: 17}
	read := func(payloads map[string]string) func(context.Context, string, string) ([]byte, error) {
		return func(_ context.Context, database, _ string) ([]byte, error) {
			value, ok := payloads[database]
			if !ok {
				t.Fatalf("inspected database outside the observed private catalog: %q", database)
			}
			return []byte(value), nil
		}
	}
	observed, err := readCandidateAccessCatalog(t.Context(), scope, review,
		read(map[string]string{"postgres": cluster, "api_5d3f9a": api, "worker_tsv4rr": worker}))
	if err != nil || observed.Scope != scope || len(observed.Access) != 4 {
		t.Fatalf("failed to inspect expected private access: %v", err)
	}
	for index, expected := range []postgrescandidateaccess.Profile{
		postgrescandidateaccess.OwnDatabase, postgrescandidateaccess.NoAccess,
		postgrescandidateaccess.ManagedGrant, postgrescandidateaccess.OwnDatabase,
	} {
		if observed.Access[index].Profile != expected {
			t.Fatal("private access observation lost an exact privilege profile")
		}
	}
	for _, test := range []struct {
		name  string
		patch func(string) string
	}{
		{"read from a different postmaster", func(body string) string { return strings.ReplaceAll(body, "1770000000.000001", "1770000000.000002") }},
		{"observed another database owner", func(body string) string {
			return strings.Replace(body, `"owner":"worker_tsv4rr"`, `"owner":"postgres"`, 1)
		}},
		{"missing privilege evidence", func(body string) string { return strings.Replace(body, `"managed_acl":true`, `"managed_acl":null`, 1) }},
		{"duplicate role row", func(body string) string {
			return strings.Replace(body, `"role":"worker_tsv4rr"`, `"role":"api_5d3f9a"`, 1)
		}},
		{"extra output", func(body string) string { return body + `{"success":true}` }},
	} {
		t.Run(test.name, func(t *testing.T) {
			catalog, err := readCandidateAccessCatalog(t.Context(), scope, review,
				read(map[string]string{"postgres": cluster, "api_5d3f9a": api, "worker_tsv4rr": test.patch(worker)}))
			if err == nil || len(catalog.Access) != 0 {
				t.Fatal("incomplete or foreign observation reached the access planner")
			}
		})
	}
	unsupported := strings.Replace(worker, `"supported":true`, `"supported":false`, 1)
	observed, err = readCandidateAccessCatalog(t.Context(), scope, review,
		read(map[string]string{"postgres": cluster, "api_5d3f9a": api, "worker_tsv4rr": unsupported}))
	if err != nil || observed.Access[2].Profile != postgrescandidateaccess.Unclassified {
		t.Fatal("an unsupported footprint was accepted as an exact managed grant")
	}
	latent := strings.Replace(api, `"no_local_reference":true`, `"no_local_reference":false`, 1)
	observed, err = readCandidateAccessCatalog(t.Context(), scope, review,
		read(map[string]string{"postgres": cluster, "api_5d3f9a": latent, "worker_tsv4rr": worker}))
	if err != nil || observed.Access[1].Profile != postgrescandidateaccess.Unclassified {
		t.Fatal("closed CONNECT obscured a historical explicit local grant")
	}
}

func TestCandidateCatalogRejectsDatabaseNamesThatCouldSelectAnotherEndpoint(t *testing.T) {
	for _, name := range []string{"host=other dbname=postgres", "postgresql://other/postgres", "app\x00", "app:other"} {
		if validCandidateAccessDatabaseArgument(name) {
			t.Fatal("a PostgreSQL database argument could change the pinned connection")
		}
	}
	if !validCandidateAccessDatabaseArgument("team-api.backend_5d3f9a") {
		t.Fatal("ordinary Groundplane identity was rejected by the pinned connection")
	}
}
