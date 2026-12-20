package pginstancebackup

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"slices"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/postgrescandidateaccess"
	"github.com/AlanD20/groundplane/internal/common/runner"
)

func TestRestoreCandidateAccessPasswordRequiresIndependentPrivateReadback(t *testing.T) {
	for _, readback := range []bool{true, false} {
		t.Run(map[bool]string{true: "verified", false: "missing readback"}[readback], func(t *testing.T) {
			fixture := newRestoreFixture(t, "")
			recovered, err := fixture.executor.PrepareRestoreCandidate(t.Context(), fixture.request, fixture.record)
			if err != nil {
				t.Fatal(err)
			}
			scope, plan, review := candidateGrantFixture(t, fixture, recovered)
			origin, target := review.Credentials[0], review.Credentials[1]
			password := []byte(base64.RawURLEncoding.EncodeToString(bytes.Repeat([]byte{77}, 32)))
			commands := runner.NewFake()
			login := false
			var written []byte
			writes, reads := 0, 0
			commands.RunFunc = func(ctx context.Context, opts runner.RunCmdOpts) (runner.Result, error) {
				if !slices.Contains(opts.Args, "/usr/local/bin/psql") {
					return fixture.run(ctx, opts)
				}
				if !slices.Contains(opts.Args, recovered.ContainerID) ||
					!slices.Contains(opts.Args, "--host="+restoreSocketDirectory) {
					t.Fatal("password reconciliation escaped the attested private candidate socket")
				}
				if strings.Contains(strings.Join(opts.Args, " "), string(password)) ||
					strings.Contains(
						strings.Join(opts.Env, " "),
						string(password),
					) || bytes.Contains(opts.Stdin, password) {
					t.Fatal("candidate command carried the clear password")
				}
				if len(opts.Stdin) > 0 {
					if !slices.Contains(opts.Args, "-i") || !slices.Contains(opts.Args, "--dbname=postgres") ||
						strings.Contains(strings.Join(opts.Args, " "), "SCRAM-SHA-256") {
						t.Fatal("candidate verifier left bounded stdin or targeted the wrong database")
					}
					if bytes.Contains(opts.Stdin, []byte("READ WRITE")) {
						writes++
						login = true
						_, scrubbed, found := bytes.Cut(opts.Stdin, []byte("selected_password CONSTANT text := '"))
						written, _, _ = bytes.Cut(scrubbed, []byte("'"))
						written = slices.Clone(written)
						if !found || !bytes.HasPrefix(written, []byte("SCRAM-SHA-256$4096:")) {
							t.Fatal("candidate SQL did not install a bounded SCRAM verifier")
						}
						return runner.Result{Stdout: []byte("applied\n")}, nil
					}
					reads++
					if !bytes.Contains(opts.Stdin, written) || !bytes.Contains(opts.Stdin, []byte("FROM pg_authid")) {
						t.Fatal("independent readback did not check the installed verifier")
					}
					if readback {
						return runner.Result{Stdout: []byte("verified\n")}, nil
					}
					return runner.Result{}, nil
				}
				const start = "1770000000.000001"
				var observation any
				switch {
				case slices.Contains(opts.Args, "--dbname=postgres"):
					observation = candidateClusterAccess{Start: start,
						Roles: []postgrescandidateaccess.Role{{Name: "postgres", Elevated: true, Login: true},
							{Name: origin.Role, Login: login}, {Name: target.Role, Login: true}},
						Databases: []postgrescandidateaccess.Database{
							{Name: origin.Database, Owner: origin.Role, AllowConnections: true},
							{Name: target.Database, Owner: target.Role, AllowConnections: true},
						},
						Memberships: []postgrescandidateaccess.Membership{}}
				case slices.Contains(opts.Args, "--dbname="+origin.Database):
					observation = candidateDatabaseAccess{Start: start, Database: origin.Database, Owner: origin.Role,
						Rows: []candidateRoleAccess{
							candidateGrantTestRow(origin.Role, true, false),
							candidateGrantTestRow(target.Role, false, false),
						}}
				case slices.Contains(opts.Args, "--dbname="+target.Database):
					observation = candidateDatabaseAccess{Start: start, Database: target.Database, Owner: target.Role,
						Rows: []candidateRoleAccess{
							candidateGrantTestRow(origin.Role, false, false),
							candidateGrantTestRow(target.Role, true, false),
						}}
				default:
					t.Fatal("candidate catalog escaped its reviewed databases")
				}
				encoded, err := json.Marshal(observation)
				return runner.Result{Stdout: encoded}, err
			}
			fixture.executor.commands = commands
			access := restoreCandidateAccess{
				executor:  fixture.executor,
				request:   fixture.request,
				launch:    fixture.recorded,
				recovered: recovered,
				plan:      plan,
				review:    review,
			}
			if err := access.InstallCredential(t.Context(), scope, "unreviewed_y83n54", password); err == nil ||
				writes != 0 {
				t.Fatal("an unreviewed role reached the private password mutation")
			}
			if err := access.InstallCredential(t.Context(), scope, origin.Role, password); err != nil || writes != 1 {
				t.Fatalf("private password mutation failed: %v", err)
			}
			if err := access.VerifyCredential(t.Context(), scope, origin.Role, password); (err == nil) != readback ||
				reads != 1 {
				t.Fatalf("candidate accepted an unverified password: %v", err)
			}
		})
	}
}
