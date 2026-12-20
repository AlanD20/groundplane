package composehelper

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/runner"
)

func TestPostgresRollbackRestartPolicyUsesExactOneTimeDockerUpdate(t *testing.T) {
	tests := []struct {
		name        string
		grantErr    bool
		replay      bool
		wrongPolicy bool
		thirdWriter bool
		unapplied   bool
		wantUpdate  bool
		wantProof   bool
	}{
		{name: "lost Docker response still verifies the exact applied policy", wantUpdate: true, wantProof: true},
		{name: "lost admission response cannot change Docker policy", grantErr: true},
		{name: "changed retry count cannot authorize write", wrongPolicy: true},
		{name: "new third writer after admission blocks update", thirdWriter: true},
		{name: "already admitted policy is inspection-only", replay: true, wantProof: true},
		{name: "unconfirmed update never retries", unapplied: true, wantUpdate: true},
		{name: "replayed unapplied policy cannot write", replay: true, unapplied: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			originalID := strings.Repeat("a", 64)
			policy := backingchange.RestartPolicy{Name: "on-failure", MaximumRetryCount: 5}
			at := time.Now().UTC().Add(-time.Minute)
			authority := PostgresRollbackRestartAuthority{
				Started: executionplan.PostgresRollbackStartedReport{
					Original:  executionplan.PostgresRollbackStartedRuntime{ContainerID: originalID},
					Candidate: executionplan.PostgresRollbackFencedRuntime{ContainerID: strings.Repeat("b", 64)},
				},
				Receipt: executionplan.PostgresRollbackServingReceipt{Revision: 20, RecordedAt: at},
			}
			before := PostgresRollbackRestartObservation{
				Original:   authority.Started.Original,
				Candidate:  authority.Started.Candidate,
				Policy:     backingchange.RestartPolicy{Name: "no"},
				ObservedAt: at.Add(time.Second),
			}
			grant := PostgresRollbackRestartGrant{
				ServingRevision: 20,
				Revision:        21,
				AdmittedAt:      at.Add(2 * time.Second),
				ApprovedPolicy:  policy,
				Replay:          tt.replay,
			}
			if tt.wrongPolicy {
				grant.ApprovedPolicy.MaximumRetryCount++
			}
			reads, admissions := 0, 0
			docker := runner.NewFake()
			docker.RunFunc = func(_ context.Context, command runner.RunCmdOpts) (runner.Result, error) {
				if command.Name != "docker" ||
					!slices.Equal(
						command.Args,
						[]string{"container", "update", "--restart=on-failure:5", originalID},
					) ||
					!command.ReplaceEnv ||
					command.Dir != "/" ||
					!slices.Contains(command.Env, "DOCKER_HOST=unix:///var/run/docker.sock") {
					t.Fatalf("unexpected restart policy command: %+v", command)
				}
				if reads != 2 || admissions != 1 {
					t.Fatal("restart update must follow admission and fresh bracketed inspection")
				}
				return runner.Result{}, errors.New("response lost")
			}
			result, err := restorePostgresRollbackRestartPolicy(
				ctx,
				authority,
				policy,
				func(_ context.Context, observation PostgresRollbackRestartObservation, requested backingchange.RestartPolicy) (PostgresRollbackRestartGrant, error) {
					admissions++
					if observation != before || requested != policy {
						t.Fatal("admission changed stopped candidate, exact running original or requested policy")
					}
					if tt.grantErr {
						return PostgresRollbackRestartGrant{}, errors.New("admission response lost")
					}
					return grant, nil
				},
				postgresRollbackRestartEffects{
					inspect: func(_ context.Context, restored bool) (PostgresRollbackRestartObservation, error) {
						reads++
						seen := before
						if reads > 1 {
							seen.ObservedAt = grant.AdmittedAt.Add(time.Second)
							if !restored && tt.thirdWriter {
								return PostgresRollbackRestartObservation{}, errors.New("third database writer found")
							}
						}
						if restored && !tt.unapplied {
							seen.Policy = policy
						}
						return seen, nil
					},
					update: func(ctx context.Context, id string, policy backingchange.RestartPolicy) error {
						return updatePostgresRollbackRestartPolicy(ctx, docker, id, policy)
					},
				},
			)
			if admissions != 1 || len(docker.Calls) > 1 || (len(docker.Calls) == 1) != tt.wantUpdate ||
				(err == nil) != tt.wantProof || (result.GrantRevision == grant.Revision) != tt.wantProof {
				t.Fatalf("admissions=%d commands=%d proof=%+v err=%v", admissions, len(docker.Calls), result, err)
			}
		})
	}
}
