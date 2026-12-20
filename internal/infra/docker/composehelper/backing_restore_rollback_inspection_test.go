package composehelper

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
)

func TestInspectDirectPostgresRollbackRejectsMixedOrChangedRuntime(t *testing.T) {
	at := time.Date(2026, 8, 24, 12, 0, 0, 0, time.UTC)
	originalID, candidateID := strings.Repeat("a", 64), strings.Repeat("b", 64)
	target := backingchange.FenceTarget{ContainerID: originalID, StartedAt: at}
	original := PostgresRollbackOriginal{ContainerID: originalID, StoppedAt: at.Add(time.Minute),
		Data: PostgresDataIdentity{Device: 28, Inode: 29}}
	fenced := backingfence.Observation{ContainerID: originalID, StartedAt: at, Status: backingfence.Exited,
		RestartDisabled: true, FinishedAt: original.StoppedAt}
	candidate := StartedPostgresRestore{Prepared: DormantPostgresRestore{ContainerID: candidateID},
		StartedAt: at.Add(2 * time.Minute), EndpointID: strings.Repeat("c", 64), Address: "172.30.11.5"}
	for _, test := range []struct {
		name        string
		changeAfter func(*backingfence.Observation, *PostgresDataIdentity, *StartedPostgresRestore, *error)
	}{
		{name: "both exact"},
		{name: "old primary running again", changeAfter: func(old *backingfence.Observation, _ *PostgresDataIdentity, _ *StartedPostgresRestore, _ *error) {
			old.Status = backingfence.Running
		}},
		{name: "original Docker data path points to another inode", changeAfter: func(_ *backingfence.Observation, data *PostgresDataIdentity, _ *StartedPostgresRestore, _ *error) {
			data.Inode++
		}},
		{name: "old restart fence lost", changeAfter: func(old *backingfence.Observation, _ *PostgresDataIdentity, _ *StartedPostgresRestore, _ *error) {
			old.RestartDisabled = false
		}},
		{name: "replacement rebooted", changeAfter: func(_ *backingfence.Observation, _ *PostgresDataIdentity, current *StartedPostgresRestore, _ *error) {
			current.StartedAt = current.StartedAt.Add(time.Minute)
		}},
		{name: "replacement endpoint changed", changeAfter: func(_ *backingfence.Observation, _ *PostgresDataIdentity, current *StartedPostgresRestore, _ *error) {
			current.EndpointID = strings.Repeat("d", 64)
		}},
		{name: "third runtime in scope", changeAfter: func(_ *backingfence.Observation, _ *PostgresDataIdentity, _ *StartedPostgresRestore, membership *error) {
			*membership = errors.New("unexpected runtime under the same service")
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			actualOld, actualData, actualCandidate := fenced, original.Data, candidate
			var membershipErr error
			membershipCalls := 0
			inspect := postgresRollbackInspectors{
				original: func(_ context.Context, selected backingchange.FenceTarget) (backingfence.Observation, error) {
					if selected != target {
						t.Fatalf("read a foreign original target: %+v", selected)
					}
					return actualOld, nil
				},
				data: func(context.Context, backingchange.FenceTarget) (PostgresDataIdentity, error) {
					return actualData, nil
				},
				serving: func(context.Context) (StartedPostgresRestore, error) {
					return actualCandidate, nil
				},
				membership: func(context.Context) error {
					membershipCalls++
					err := membershipErr
					if membershipCalls == 1 && test.changeAfter != nil {
						test.changeAfter(&actualOld, &actualData, &actualCandidate, &membershipErr)
					}
					return err
				},
			}
			observed, err := inspectDirectPostgresRollback(t.Context(), target, original, candidate, inspect)
			if test.changeAfter != nil {
				if err == nil || observed != (PostgresRollbackInspection{}) {
					t.Fatalf("stale or mixed rollback state returned authority: %+v, %v", observed, err)
				}
				return
			}
			if err != nil || observed.Original != fenced || observed.OriginalData != original.Data ||
				observed.Serving != candidate || membershipCalls != 2 {
				t.Fatalf("could not reopen exact original and serving generation: %+v, %v", observed, err)
			}
		})
	}
}

func TestInspectPostgresRollbackWorkloadsAdmitsOnlyTheTwoRecordedContainers(t *testing.T) {
	spec, expected, _ := dormantPostgresFixture()
	original := strings.Repeat("9", 64)
	for _, identifiers := range [][]string{{original, expected.ID}, {original}, {original, original}, {original, expected.ID, strings.Repeat("7", 64)}} {
		taskRunner := runner.NewFake()
		taskRunner.RunFunc = func(_ context.Context, options runner.RunCmdOpts) (runner.Result, error) {
			if options.Name != DockerExecutable || len(options.Args) < 2 || options.Args[0] != "container" ||
				options.Args[1] != "ls" {
				t.Fatalf("rollback read issued an unexpected write or command: %v", options.Args)
			}
			return runner.Result{Stdout: []byte(strings.Join(identifiers, "\n"))}, nil
		}
		err := inspectPostgresRollbackWorkloads(t.Context(), taskRunner, spec, original, expected.ID)
		if got, want := err == nil, len(identifiers) == 2 && identifiers[1] == expected.ID; got != want {
			t.Fatalf("wrong membership result for %v: %v", identifiers, err)
		}
	}
}
