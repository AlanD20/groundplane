package composehelper

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/runner"
)

func TestManagedPostgresHealthRechecksCandidateAfterReadOnlySQLAndPrivateTCP(t *testing.T) {
	startedAt := time.Now().UTC().Truncate(time.Microsecond).Add(-time.Minute)
	postmaster := startedAt.Add(time.Second)
	started := StartedPostgresRestore{
		Prepared:  executionplan.DormantBackingCandidate{ContainerID: strings.Repeat("a", 64)},
		StartedAt: startedAt,
		Address:   "172.29.2.9",
	}
	for _, test := range []struct {
		name        string
		before      string
		after       string
		changed     bool
		standby     bool
		tcpRejected bool
		wantEvents  []string
	}{
		{name: "healthy on exact private IP", before: "healthy", after: "healthy", wantEvents: []string{"observe", "sql", "tcp", "observe"}},
		{name: "unhealthy before SQL", before: "unhealthy", wantEvents: []string{"observe"}},
		{name: "standby or read-only PostgreSQL", before: "healthy", standby: true, wantEvents: []string{"observe", "sql"}},
		{name: "not accepting on private IP", before: "healthy", tcpRejected: true, wantEvents: []string{"observe", "sql", "tcp"}},
		{name: "Docker health disappeared", before: "healthy", after: "starting", wantEvents: []string{"observe", "sql", "tcp", "observe"}},
		{name: "private runtime was replaced", before: "healthy", changed: true, wantEvents: []string{"observe", "sql", "tcp", "observe"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			commands := runner.NewFake()
			var events []string
			commands.RunFunc = func(_ context.Context, cmd runner.RunCmdOpts) (runner.Result, error) {
				if len(cmd.Args) < 8 || cmd.Name != DockerExecutable || cmd.Args[0] != "container" ||
					cmd.Args[1] != "exec" || !slices.Contains(cmd.Args, started.Prepared.ContainerID) || cmd.Dir != "/" || !cmd.ReplaceEnv {
					t.Fatalf("unexpected or unbounded probe %v", cmd.Args)
				}
				if slices.Contains(cmd.Args, "/usr/local/bin/psql") {
					events = append(events, "sql")
					if !slices.Contains(cmd.Args, "--host="+postgres16protocol.SocketDirectory) ||
						!slices.Contains(cmd.Args, "--no-password") || !slices.Contains(cmd.Args, "--no-psqlrc") ||
						!strings.Contains(cmd.Args[len(cmd.Args)-1], "BEGIN READ ONLY;") {
						t.Fatalf("SQL did not use the fixed local read-only probe: %v", cmd.Args)
					}
					if test.standby {
						return runner.Result{}, nil
					}
					return runner.Result{
						Stdout: []byte("160011|" + postmaster.Format("2006-01-02T15:04:05.000000Z") + "\n"),
					}, nil
				}
				events = append(events, "tcp")
				if !slices.Contains(cmd.Args, "/usr/local/bin/pg_isready") ||
					!slices.Contains(cmd.Args, "--host="+started.Address) ||
					!slices.Contains(cmd.Args, "--port=5432") {
					t.Fatalf("TCP probe used an unreviewed address: %v", cmd.Args)
				}
				if test.tcpRejected {
					return runner.Result{ExitCode: 1}, nil
				}
				return runner.Result{}, nil
			}
			proof, err := verifyManagedPostgresHealthyCandidate(
				t.Context(),
				postgresRollbackAgentRunner{Runner: commands},
				started,
				func(context.Context) (string, error) {
					first := len(events) == 0
					events = append(events, "observe")
					if first {
						return test.before, nil
					}
					if test.changed {
						return "", errors.New("candidate endpoint changed")
					}
					return test.after, nil
				},
			)
			if test.after == "healthy" {
				if err != nil || proof.Started != started || proof.ServerVersion != "16.11" ||
					!proof.PostmasterStartedAt.Equal(postmaster) || proof.VerifiedAt.Before(postmaster) {
					t.Fatalf("healthy exact candidate was not verified: %+v %v", proof, err)
				}
			} else if err == nil || proof != (ServingPostgresRestore{}) {
				t.Fatalf("unexpected serving proof: %+v %v", proof, err)
			}
			if !slices.Equal(events, test.wantEvents) {
				t.Fatalf("unexpected probe order %v, want %v", events, test.wantEvents)
			}
		})
	}
}
