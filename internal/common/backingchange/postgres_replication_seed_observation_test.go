package backingchange

import (
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

func TestInterruptedPostgresReplicationSeedObservation(t *testing.T) {
	started := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)
	input := workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("a", 64)}
	attempt := workexecution.Attempt{ID: ids.New(ids.KindAttempt), WorkItemID: ids.New(ids.KindWorkItem),
		TaskID: ids.New(ids.KindTask), Number: 1, Executor: workexecution.Identity{Executor: workexecution.Agent,
			HostID: ids.New(ids.KindHost), AgentID: ids.New(ids.KindAgent), Generation: 1},
		Direction: workexecution.Forward, Input: input, AssignedAt: started, StartedAt: &started, Deadline: started.Add(time.Minute)}
	stage, err := PostgresReplicationSeedStageVolume(attempt.ID)
	if err != nil {
		t.Fatal(err)
	}
	launch := PostgresReplicationSeedLaunch{SlotReceiptEvidence: input, SlotReceiptRevision: 10, CandidateInput: input,
		CandidateVolume: ids.New(
			ids.KindVolume,
		), HelperContainerID: strings.Repeat("b", 64), HelperConfigSHA256: strings.Repeat("c", 64),
		StageVolume: stage, StageStorage: PostgresStorageIdentity{Device: 1, Inode: 2}, ObservedAt: started.Add(time.Second), CreatedOnly: true}
	observed := attempt.Deadline.Add(5 * time.Second)
	absent := PostgresReplicationSeedObservation{
		LaunchRevision: 11,
		State:          PostgresReplicationSeedAbsent,
		ObservedAt:     observed,
	}
	created := absent
	created.State, created.CreatedAt = PostgresReplicationSeedCreated, started.Add(time.Millisecond)
	running := created
	// An already-issued Docker start may take effect after the old deadline.
	running.State, running.StartedAt = PostgresReplicationSeedRunning, attempt.Deadline.Add(time.Second)
	exited := running
	exitCode := 1
	exited.State, exited.FinishedAt, exited.ExitCode = PostgresReplicationSeedExited, observed.Add(
		-time.Millisecond,
	), &exitCode
	for _, test := range []struct {
		name        string
		observation PostgresReplicationSeedObservation
		alter       func(*PostgresReplicationSeedObservation)
	}{
		{name: "positive absence", observation: absent},
		{name: "created before launch", observation: created},
		{name: "delayed started helper still owns its stage", observation: running},
		{name: "exited with failure", observation: exited},
		{name: "unrelated launch", observation: exited, alter: func(value *PostgresReplicationSeedObservation) { value.LaunchRevision++ }},
		{name: "before replacement may inspect", observation: created, alter: func(value *PostgresReplicationSeedObservation) {
			value.ObservedAt = attempt.Deadline.Add(-time.Millisecond)
		}},
		{name: "started before launch", observation: running, alter: func(value *PostgresReplicationSeedObservation) {
			value.StartedAt = launch.ObservedAt
		}},
		{name: "exit without finish time", observation: exited, alter: func(value *PostgresReplicationSeedObservation) {
			value.FinishedAt = time.Time{}
		}},
		{name: "created with exit code", observation: created, alter: func(value *PostgresReplicationSeedObservation) {
			value.ExitCode = &exitCode
		}},
		{name: "absence with a running process", observation: running, alter: func(value *PostgresReplicationSeedObservation) {
			value.State = PostgresReplicationSeedAbsent
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			if test.alter != nil {
				test.alter(&test.observation)
			}
			if err := test.observation.Validate(attempt, launch, 11); (err != nil) != (test.alter != nil) {
				t.Fatalf("validation returned %v", err)
			}
		})
	}
}
