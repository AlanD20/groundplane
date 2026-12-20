package agent

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func TestPostgresReplicationUsesAgentWorkingDirectory(t *testing.T) {
	docker := runner.NewFake()
	local := postgresRuntimeChangeAgentRunner{docker}
	compose := runner.RunCmdOpts{Name: composehelper.DockerExecutable, Dir: composehelper.WorkDirectory,
		Args: []string{"network", "inspect", "private-replication"}, ReplaceEnv: true}
	if _, err := local.Run(t.Context(), compose); err != nil {
		t.Fatal(err)
	}
	if len(docker.Calls) != 1 || docker.Calls[0].Dir != "/" || !docker.Calls[0].ReplaceEnv {
		t.Fatalf("Docker did not use the Agent container's working directory: %+v", docker.Calls)
	}
	unsafe := compose
	unsafe.ReplaceEnv = false
	if _, err := local.Run(t.Context(), unsafe); err == nil || len(docker.Calls) != 1 {
		t.Fatal("the helper adapter ran without its fixed environment")
	}
	seed := runner.RunCmdOpts{
		Name:       "docker",
		Args:       []string{"--host=unix:///var/run/docker.sock", "container", "inspect", "seed"},
		ReplaceEnv: true,
	}
	if _, err := local.Run(t.Context(), seed); err != nil {
		t.Fatal(err)
	}
	if len(docker.Calls) != 2 || docker.Calls[1].Dir != seed.Dir || docker.Calls[1].Args[0] != seed.Args[0] {
		t.Fatal("seed invocation lost its own fixed Docker socket")
	}
}

func TestPostgresReplicationFreshPhaseRejectsReplayedGrant(t *testing.T) {
	at := time.Now().UTC().Add(-time.Second)
	exchange, started := nativeStartClockFixture(t, at)
	attempt, err := workexecution.DecodeAgentAttempt(started.GetAttempt(), exchange.identity)
	if err != nil {
		t.Fatal(err)
	}
	prior := workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("a", 64)}
	plan := backingchange.Plan{
		ID: ids.New(
			ids.KindPlan,
		), Operation: backingchange.ChangeRuntime, Mode: backingchange.Direct, Maintenance: true,
		BackingProject: ids.New(
			ids.KindProject,
		), Environment: ids.New(ids.KindEnvironment), Service: ids.New(ids.KindService),
		PriorRuntime: &prior, PriorVolume: ids.New(ids.KindVolume), CandidateVolume: ids.New(ids.KindVolume),
		CandidateInput: workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("b", 64)},
		Consumers:      workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("c", 64)},
	}
	attempt.Input, err = plan.Reference()
	if err != nil {
		t.Fatal(err)
	}
	attempt.StartedAt = &at
	initial, err := plan.NewCutover(attempt.Input)
	if err != nil {
		t.Fatal(err)
	}
	first, err := initial.Begin(plan)
	if err != nil {
		t.Fatal(err)
	}
	verified, err := first.Acknowledge(plan, backingchange.Receipt{
		Effect: *first.Pending, Proof: plan.Consumers,
		Observed: backingchange.RuntimeGeneration{Runtime: plan.CandidateInput, VolumeID: plan.CandidateVolume},
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, replay := range []bool{false, true} {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		type result struct {
			progress backingchange.Cutover
			revision int64
			err      error
		}
		returned := make(chan result, 1)
		go func() {
			progress, revision, err := exchange.grantFreshPostgresReplicationStep(
				ctx,
				attempt,
				plan,
				verified,
				backingchange.FenceOriginal,
			)
			returned <- result{progress: progress, revision: revision, err: err}
		}()
		select {
		case outgoing := <-exchange.outgoing:
			if outgoing.GetBackingChangeGrantRequest().GetEffectSequence() != 2 {
				t.Fatal("fresh phase requested a different effect")
			}
		case <-ctx.Done():
			t.Fatal("fence grant request did not reach Controller exchange")
		}
		grant, err := verified.Begin(plan)
		if err != nil {
			t.Fatal(err)
		}
		wire, err := executionplan.EncodeBackingChangeEffectGrant(attempt, *grant.Pending, 43, replay)
		if err != nil {
			t.Fatal(err)
		}
		handled, err := exchange.accept(
			&agentpb.ControllerMessage{Payload: &agentpb.ControllerMessage_BackingChangeEffectGrant{
				BackingChangeEffectGrant: wire,
			}},
		)
		if err != nil || !handled {
			t.Fatalf("Controller response did not reach the waiting worker: %t %v", handled, err)
		}
		select {
		case got := <-returned:
			if replay {
				if got.err == nil || got.revision != 0 || got.progress.Pending != nil {
					t.Fatal("an existing grant authorized fresh physical work")
				}
			} else if got.err != nil || got.revision != 43 || got.progress.Pending == nil || *got.progress.Pending != *grant.Pending {
				t.Fatalf("fresh fence grant was not retained: %+v", got)
			}
		case <-ctx.Done():
			t.Fatal("fence grant did not return to worker")
		}
	}
}
