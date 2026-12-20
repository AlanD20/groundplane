package pginstancebackup

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/postgrescandidateaccess"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

func TestApplyRestoreCandidateAccessGrantBindsReviewedEdgeAndObservedResult(t *testing.T) {
	for _, variant := range []string{"exact grant and replay", "outside review", "write was not observed", "extra catalog change"} {
		t.Run(variant, func(t *testing.T) {
			fixture := newRestoreFixture(t, "")
			recovered, err := fixture.executor.PrepareRestoreCandidate(t.Context(), fixture.request, fixture.record)
			if err != nil {
				t.Fatal(err)
			}
			scope, plan, review := candidateGrantFixture(t, fixture, recovered)
			origin, destination := review.Credentials[0], review.Credentials[1]
			grant := postgrescandidateaccess.Grant{
				Role:          origin.Role,
				Database:      destination.Database,
				DatabaseOwner: destination.Role,
			}
			if variant == "outside review" {
				grant = postgrescandidateaccess.Grant{
					Role:          destination.Role,
					Database:      origin.Database,
					DatabaseOwner: origin.Role,
				}
			}
			commands := runner.NewFake()
			writes := 0
			granted := false
			commands.RunFunc = func(ctx context.Context, options runner.RunCmdOpts) (runner.Result, error) {
				if !slices.Contains(options.Args, "/usr/local/bin/psql") {
					return fixture.run(ctx, options)
				}
				if !slices.Contains(options.Args, recovered.ContainerID) ||
					!slices.Contains(options.Args, "--host="+restoreSocketDirectory) ||
					!slices.Contains(options.Args, "--no-password") {
					t.Fatal("restore access command escaped its private peer socket")
				}
				if strings.Contains(options.Args[len(options.Args)-1], "READ WRITE") {
					if !slices.Contains(options.Args, "--dbname="+destination.Database) || len(options.Stdin) != 0 {
						t.Fatal("grant write selected another target or accessed credential stdin")
					}
					writes++
					granted = variant != "write was not observed"
					return runner.Result{Stdout: []byte("granted\n")}, nil
				}
				const start = "1770000000.000001"
				var observed any
				switch {
				case slices.Contains(options.Args, "--dbname=postgres"):
					cluster := candidateClusterAccess{Start: start,
						Roles: []postgrescandidateaccess.Role{{Name: "postgres", Elevated: true, Login: true},
							{Name: origin.Role, Login: true}, {Name: destination.Role, Login: true}},
						Databases: []postgrescandidateaccess.Database{
							{Name: origin.Database, Owner: origin.Role, AllowConnections: true},
							{
								Name:             destination.Database,
								Owner:            destination.Role,
								AllowConnections: true,
							},
						}, Memberships: []postgrescandidateaccess.Membership{}}
					if variant == "extra catalog change" && granted {
						cluster.Roles = append(cluster.Roles, postgrescandidateaccess.Role{Name: "unexpected-nologin"})
					}
					observed = cluster
				case slices.Contains(options.Args, "--dbname="+origin.Database):
					observed = candidateDatabaseAccess{Start: start, Database: origin.Database, Owner: origin.Role,
						Rows: []candidateRoleAccess{
							candidateGrantTestRow(origin.Role, true, false),
							candidateGrantTestRow(destination.Role, false, false),
						}}
				case slices.Contains(options.Args, "--dbname="+destination.Database):
					observed = candidateDatabaseAccess{
						Start:    start,
						Database: destination.Database,
						Owner:    destination.Role,
						Rows: []candidateRoleAccess{
							candidateGrantTestRow(origin.Role, false, granted),
							candidateGrantTestRow(destination.Role, true, false),
						},
					}
				default:
					t.Fatal("read issued to a database outside the private catalog")
				}
				encoded, err := json.Marshal(observed)
				return runner.Result{Stdout: encoded}, err
			}
			fixture.executor.commands = commands
			apply := func() error {
				return fixture.executor.ApplyRestoreCandidateAccessGrant(
					t.Context(),
					fixture.request,
					fixture.recorded,
					recovered,
					scope,
					review,
					plan,
					grant,
				)
			}
			if err := apply(); (err == nil) != (variant == "exact grant and replay") {
				t.Fatalf("unexpected candidate grant outcome: %v", err)
			}
			if variant == "exact grant and replay" {
				if err := apply(); err != nil || writes != 1 {
					t.Fatalf("exact grant replay was not read-only: writes=%d %v", writes, err)
				}
			} else if variant == "outside review" && writes != 0 {
				t.Fatal("an unreviewed relationship reached the candidate mutating command")
			}
		})
	}
}

func candidateGrantTestRow(role string, owner, granted bool) candidateRoleAccess {
	connect, outside := owner || granted, !owner && !granted
	supported := true
	return candidateRoleAccess{Role: role, Connect: &connect, Create: &owner, Temporary: &owner,
		NoLocalReference: &outside, Supported: &supported, ManagedACL: &granted}
}

func candidateGrantFixture(t *testing.T, fixture *restoreFixture, recovered RestoreCandidateEvidence) (
	postgrescandidateaccess.Scope, postgrescandidateaccess.Plan, postgrescandidateaccess.Review,
) {
	t.Helper()
	ref := func(digit string) workexecution.Input {
		return workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat(digit, 64)}
	}
	artifact, absence := ref("a"), ref("b")
	sealedPlan := backingchange.Plan{ID: ids.New(ids.KindPlan), BackingProject: ids.New(ids.KindProject),
		Environment: ids.New(
			ids.KindEnvironment,
		), Service: ids.New(ids.KindService), Operation: backingchange.RestoreInstance,
		Mode: backingchange.Direct, Maintenance: true, RecoveryPoint: fixture.request.PointID, PriorAbsence: &absence,
		RestoreArtifact: &artifact, CandidateVolume: ids.New(ids.KindVolume), CandidateInput: ref("c"), Consumers: ref("d")}
	planRef, err := sealedPlan.Reference()
	if err != nil {
		t.Fatal(err)
	}
	cutover, err := (backingchange.Cutover{Plan: planRef}).Begin(sealedPlan)
	if err != nil {
		t.Fatal(err)
	}
	startedAt := recovered.StartedAt.Add(-time.Second)
	attempt := workexecution.Attempt{ID: fixture.request.Stage.AttemptID, TaskID: fixture.request.Stage.TaskID,
		WorkItemID: ids.New(
			ids.KindWorkItem,
		), Number: 1, Executor: workexecution.Identity{Executor: workexecution.Agent,
			HostID: ids.New(
				ids.KindHost,
			), AgentID: ids.New(ids.KindAgent), Generation: 1}, Direction: workexecution.Forward,
		Input: planRef, AssignedAt: startedAt, StartedAt: &startedAt, Deadline: startedAt.Add(time.Minute)}
	credential := func(service string) postgrescandidateaccess.Credential {
		attach := ids.New(ids.KindAttach)
		body := strings.TrimPrefix(attach, "att_")
		role := service + "_" + strings.ToLower(body[10:16])
		return postgrescandidateaccess.Credential{Generation: postgrescandidateaccess.Generation{AttachID: attach,
			Revision: 12, CiphertextSHA256: strings.Repeat("d", 64)}, Role: role, Database: role}
	}
	origin, target := credential("reader"), credential("owner")
	origin.GrantAttachIDs = []string{target.Generation.AttachID}
	review := postgrescandidateaccess.Review{
		Closure:     sealedPlan.Consumers,
		Credentials: []postgrescandidateaccess.Credential{origin, target},
		Consumers: []postgrescandidateaccess.Consumer{
			{AttachID: origin.Generation.AttachID, CredentialAttachID: origin.Generation.AttachID},
			{AttachID: target.Generation.AttachID, CredentialAttachID: target.Generation.AttachID},
		},
	}
	reviewRef, err := postgrescandidateaccess.CaptureReview(ids.New(ids.KindPlan), review)
	if err != nil {
		t.Fatal(err)
	}
	scope := postgrescandidateaccess.Scope{
		TaskID:                     attempt.TaskID,
		AttemptID:                  attempt.ID,
		HostID:                     attempt.Executor.HostID,
		PointID:                    fixture.request.PointID,
		VolumeID:                   sealedPlan.CandidateVolume,
		ContainerID:                recovered.ContainerID,
		ContainerStartedAtUnixNano: recovered.StartedAt.UnixNano(),
		GrantRevision:              17,
		Plan:                       planRef,
		Review:                     reviewRef,
	}
	bound, err := postgrescandidateaccess.Open(sealedPlan, attempt, *cutover.Pending, scope, review)
	if err != nil {
		t.Fatal(err)
	}
	return scope, bound, review
}
