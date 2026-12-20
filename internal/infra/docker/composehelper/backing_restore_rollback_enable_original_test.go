package composehelper

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/netip"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
)

func TestPostgresRollbackOriginalRunningTopologyBindsOnlyExactOriginalEndpoint(t *testing.T) {
	oldID, newID, agentID := strings.Repeat("a", 64), strings.Repeat("b", 64), strings.Repeat("c", 64)
	original := backingchange.FenceTarget{
		ContainerID:   oldID,
		ProjectID:     "backing",
		EnvironmentID: "owner",
		ServiceID:     "db",
	}
	candidate := StartedPostgresRestore{Prepared: DormantPostgresRestore{ContainerID: newID}, NetworkID: "owned"}
	observer := postgresRollbackObserver{
		ContainerID: agentID,
		AgentID:     "agent",
		Hostname:    agentID[:12],
		Image:       "image",
		VolumeRoot:  "/gp/vol",
	}
	oldVolume := postgresRollbackVolume{Name: "old", Device: "/gp/vol/old", Mountpoint: "/docker/old"}
	newVolume := postgresRollbackVolume{Name: "new", Device: "/gp/vol/new", Mountpoint: "/docker/new"}
	active := backingfence.PostgresRollbackStartedOriginal{
		Observation: backingfence.Observation{ContainerID: oldID, Status: backingfence.Running},
		NetworkID:   "owned", EndpointID: "endpoint", Address: netip.MustParseAddr("172.29.2.15"),
	}
	var old, agent postgresRollbackTopologyMember
	oldRecord := fmt.Sprintf(`{"ID":%q,"Running":true,"Networks":{"zone":{"NetworkID":"owned","EndpointID":"endpoint",
		"IPAddress":"172.29.2.15","Aliases":[%q]}}}`, oldID, backingendpoint.New(original.ServiceID))
	agentRecord := fmt.Sprintf(`{"ID":%q,"Name":"/groundplane-agent","AgentID":"agent","Hostname":%q,"Image":"image",
		"Mode":"host","Kind":"agent","Managed":"true","Running":true}`, agentID, observer.Hostname)
	if err := json.Unmarshal([]byte(oldRecord), &old); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal([]byte(agentRecord), &agent); err != nil {
		t.Fatal(err)
	}
	members := []postgresRollbackTopologyMember{old, {ID: newID}, agent}
	verify := func(proof *backingfence.PostgresRollbackStartedOriginal) error {
		return validatePostgresRollbackTopology([]string{oldID, newID, agentID}, members, original, candidate, "zone",
			oldVolume, newVolume, observer, proof)
	}
	if err := verify(&active); err != nil {
		t.Fatal(err)
	}
	if err := verify(nil); err == nil {
		t.Fatal("stopped-only topology accepted the running original")
	}
	active.EndpointID = "different"
	if err := verify(&active); err == nil {
		t.Fatal("topology accepted a different endpoint generation")
	}
}

func TestEnablePostgresRollbackOriginalUsesOnlyFreshStartGrant(t *testing.T) {
	tests := []struct {
		name        string
		replay      bool
		grantErr    bool
		wrongEffect bool
		drift       bool
		wantStart   bool
		wantProof   bool
	}{
		{name: "lost Docker response still verifies exact successful start", wantStart: true, wantProof: true},
		{name: "replay can inspect an already started original", replay: true, wantProof: true},
		{name: "lost admission never starts", grantErr: true},
		{name: "different durable effect never starts", wrongEffect: true},
		{name: "candidate no longer fenced after admission never starts", drift: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			now := time.Now().UTC()
			id := strings.Repeat("a", 64)
			effect := backingchange.RollbackEffect{Step: backingchange.EnableOriginal, Sequence: 3}
			original := backingfence.Observation{ContainerID: id, Status: backingfence.Exited, RestartDisabled: true,
				StartedAt: now.Add(-time.Hour), FinishedAt: now.Add(-time.Minute)}
			candidate := original
			candidate.ContainerID = strings.Repeat("b", 64)
			input := PostgresRollbackEnableInput{Pending: backingchange.RollbackCutover{Pending: &effect},
				Verified: PostgresRollbackOriginalReadback{PostgresRollbackFencedPair: PostgresRollbackFencedPair{
					Original: original, Candidate: candidate}}}
			permit := PostgresRollbackEnableGrant{
				Effect:     effect,
				Revision:   27,
				AdmittedAt: now.Add(-time.Second),
				Replay:     tt.replay,
			}
			if tt.wrongEffect {
				permit.Effect.Sequence++
			}
			reads, admissions := 0, 0
			fake := runner.NewFake()
			fake.RunFunc = func(_ context.Context, command runner.RunCmdOpts) (runner.Result, error) {
				if command.Name != "docker" || !slices.Equal(command.Args, []string{"container", "start", id}) ||
					!command.ReplaceEnv || !slices.Contains(command.Env, "DOCKER_HOST=unix:///var/run/docker.sock") {
					t.Fatalf("unexpected start command: %+v", command)
				}
				if admissions != 1 || reads != 2 {
					t.Fatal("Docker start must follow durable admission and repeated stopped inspection")
				}
				return runner.Result{}, errors.New("response lost")
			}
			proof, err := enablePostgresRollbackOriginal(
				ctx,
				input,
				func(context.Context, PostgresRollbackOriginalReadback) (PostgresRollbackEnableGrant, error) {
					admissions++
					if tt.grantErr {
						return PostgresRollbackEnableGrant{}, errors.New("grant response lost")
					}
					return permit, nil
				},
				postgresRollbackEnableEffects{
					stopped: func(context.Context) (PostgresRollbackOriginalReadback, error) {
						reads++
						pair := input.Verified
						if reads > 1 && tt.drift {
							pair.Candidate.Status = backingfence.Running
						}
						return pair, nil
					},
					start: func(ctx context.Context, id string) error { return startPostgresRollbackContainer(ctx, fake, id) },
					running: func(_ context.Context, grant PostgresRollbackEnableGrant) (PostgresRollbackOriginalStart, error) {
						if grant != permit {
							t.Fatal("readback changed grant")
						}
						if !grant.Replay && len(fake.Calls) != 1 {
							t.Fatal("fresh readback must follow the unique Docker start")
						}
						return PostgresRollbackOriginalStart{GrantRevision: grant.Revision}, nil
					},
				},
			)
			if admissions != 1 || len(fake.Calls) > 1 || tt.wantStart != (len(fake.Calls) == 1) ||
				tt.wantProof != (err == nil && proof.GrantRevision == 27) {
				t.Fatalf("admissions=%d commands=%d proof=%+v err=%v", admissions, len(fake.Calls), proof, err)
			}
		})
	}
}
