package composehelper

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
)

func TestPostgresConsumedEnableOriginalDispatch(t *testing.T) {
	for _, scenario := range []struct {
		name            string
		replay          bool
		expireInFence   bool
		candidateReturn bool
		changedEndpoint bool
		candidateAtEnd  bool
		lostStartAck    bool
		want            []string
	}{
		{name: "fresh grant", want: []string{"fence", "admit", "fence", "start", "inspect", "probe", "inspect"}},
		{name: "lost Docker ACK", lostStartAck: true, want: []string{"fence", "admit", "fence", "start", "inspect", "probe", "inspect"}},
		{name: "replay grant", replay: true, want: []string{"fence", "admit"}},
		{name: "grant expires during fence recheck", expireInFence: true, want: []string{"fence", "admit", "fence"}},
		{name: "candidate present after grant", candidateReturn: true, want: []string{"fence", "admit", "fence"}},
		{name: "different endpoint after probe", changedEndpoint: true, want: []string{"fence", "admit", "fence", "start", "inspect", "probe", "inspect"}},
		{name: "candidate present after probe", candidateAtEnd: true, want: []string{"fence", "admit", "fence", "start", "inspect", "probe", "inspect"}},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			input := postgresConsumedEnableOriginalFixture()
			var calls []string
			var grant PostgresConsumedEnableOriginalGrant
			effects := postgresConsumedEnableOriginalEffects{
				confirmFence: func(ctx context.Context) error {
					calls = append(calls, "fence")
					if scenario.expireInFence && grant.Revision != 0 {
						<-ctx.Done()
					}
					if scenario.candidateReturn && grant.Revision != 0 {
						return errors.New("candidate exists")
					}
					return nil
				},
				start: func(context.Context) error {
					calls = append(calls, "start")
					if scenario.lostStartAck {
						return errors.New("lost Docker ACK")
					}
					return nil
				},
				inspectStarted: func(context.Context, PostgresConsumedEnableOriginalGrant) (executionplan.PostgresRollbackStartedRuntime, error) {
					calls = append(calls, "inspect")
					runtime := postgresConsumedEnableOriginalStartedFixture(input, grant)
					if len(calls) == 7 {
						if scenario.candidateAtEnd {
							return executionplan.PostgresRollbackStartedRuntime{}, errors.New("candidate exists")
						}
						if scenario.changedEndpoint {
							runtime.EndpointID = strings.Repeat("d", 64)
						}
					}
					return runtime, nil
				},
				probe: func(_ context.Context, runtime executionplan.PostgresRollbackStartedRuntime) (string, time.Time, error) {
					calls = append(calls, "probe")
					return "16.13", runtime.StartedAt.Truncate(time.Microsecond), nil
				},
				stableAlias: "stable", networkName: "private",
			}
			got, err := startPostgresConsumedEnableOriginal(
				ctx,
				input,
				effects,
				func(_ context.Context, preflight PostgresConsumedEnableOriginalPreflight) (PostgresConsumedEnableOriginalGrant, error) {
					calls = append(calls, "admit")
					if !preflight.CandidateAbsent || preflight.RetiredRevision != input.RetiredRevision ||
						preflight.Original != input.Retirement.Inspection.Original {
						t.Fatalf("incorrect original restart preflight: %+v", preflight)
					}
					grant = PostgresConsumedEnableOriginalGrant{
						Preflight:  preflight,
						Revision:   31,
						AdmittedAt: preflight.ObservedAt,
						ExpiresAt:  preflight.ObservedAt.Add(time.Minute),
						Replay:     scenario.replay,
					}
					if scenario.expireInFence {
						grant.ExpiresAt = grant.AdmittedAt.Add(time.Millisecond)
					}
					return grant, nil
				},
			)
			if !slices.Equal(calls, scenario.want) {
				t.Fatalf("effects %v, want %v", calls, scenario.want)
			}
			if scenario.replay || scenario.expireInFence || scenario.candidateReturn || scenario.changedEndpoint ||
				scenario.candidateAtEnd {
				if err == nil || got != (PostgresConsumedEnableOriginalServing{}) {
					t.Fatalf("unsafe proof: %+v, %v", got, err)
				}
				return
			}
			if err != nil || got.Original != postgresConsumedEnableOriginalStartedFixture(input, grant) ||
				!got.CandidateAbsent || !got.ServingPrimary || got.StartRevision != grant.Revision || got.RetiredRevision != input.RetiredRevision {
				t.Fatalf("incorrect serving proof: %+v, %v", got, err)
			}
		})
	}
}

func TestPostgresConsumedEnableOriginalReplayDoesNotStartFencedRuntime(t *testing.T) {
	input := postgresConsumedEnableOriginalFixture()
	grant := PostgresConsumedEnableOriginalGrant{Revision: 31, Replay: true, AdmittedAt: time.Now().UTC()}
	effects := postgresConsumedEnableOriginalEffects{
		inspectStarted: func(context.Context, PostgresConsumedEnableOriginalGrant) (executionplan.PostgresRollbackStartedRuntime, error) {
			return executionplan.PostgresRollbackStartedRuntime{}, errors.New("original remains stopped")
		},
	}
	if proof, err := finishPostgresConsumedEnableOriginal(t.Context(), input, grant, effects); err == nil ||
		proof.ServingPrimary {
		t.Fatalf("replay advanced a stopped runtime: %+v, %v", proof, err)
	}
}

func TestPostgresConsumedEnableOriginalTopologyRejectsForeignMountOrAlias(t *testing.T) {
	const network = "gp_private"
	const root = "/var/lib/groundplane/vol"
	originalID, agentID, foreignID, networkID := strings.Repeat(
		"a",
		64,
	), strings.Repeat(
		"b",
		64,
	), strings.Repeat(
		"c",
		64,
	), strings.Repeat(
		"d",
		64,
	)
	target := backingchange.FenceTarget{
		ContainerID:   originalID,
		ProjectID:     "project",
		EnvironmentID: "environment",
		ServiceID:     "service",
	}
	observer := postgresRollbackObserver{
		ContainerID: agentID,
		AgentID:     "agent",
		Hostname:    "host",
		Image:       "agent-image",
		VolumeRoot:  root,
	}
	volume := postgresRollbackVolume{
		Name:       "data",
		Device:     root + "/environment/data",
		Mountpoint: "/var/lib/docker/volumes/data/_data",
	}
	var agent postgresRollbackTopologyMember
	if err := json.Unmarshal([]byte(fmt.Sprintf(`{"ID":%q,"Name":"/groundplane-agent","AgentID":"agent","Hostname":"host","Image":"agent-image","Mode":"host","Running":true,"Managed":"true","Kind":"agent","Mounts":[{"Type":"bind","Source":%q,"Destination":%q,"RW":true}]}`, agentID, root, root)), &agent); err != nil {
		t.Fatal(err)
	}
	for _, scenario := range []struct {
		name, json string
		wantError  bool
	}{
		{name: "unrelated application", json: `{}`},
		{name: "shares original data parent", json: fmt.Sprintf(`{"Mounts":[{"Type":"bind","Source":%q}]}`, root+"/environment"), wantError: true},
		{name: "shares original socket", json: `{"Mounts":[{"Type":"volume","Name":"socket"}]}`, wantError: true},
		{name: "claims service DNS label", json: fmt.Sprintf(`{"Networks":{%q:{"NetworkID":%q,"DNSNames":[%q]}}}`, network, networkID, backingendpoint.New(target.ServiceID)), wantError: true},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			foreign := postgresRollbackTopologyMember{ID: foreignID}
			if err := json.Unmarshal([]byte(scenario.json), &foreign); err != nil {
				t.Fatal(err)
			}
			ids := []string{originalID, agentID, foreignID}
			members := []postgresRollbackTopologyMember{{ID: originalID}, agent, foreign}
			if err := matchPostgresConsumedEnableOriginalTopology(ids, members, target, observer, volume, network, networkID, "socket", nil); (err != nil) != scenario.wantError {
				t.Fatalf("topology conflict = %v, want conflict %t", err, scenario.wantError)
			}
		})
	}
}

func postgresConsumedEnableOriginalFixture() PostgresConsumedEnableOriginalInput {
	now := time.Now().UTC()
	return PostgresConsumedEnableOriginalInput{RetiredRevision: 30,
		Retirement: PostgresConsumedEnableRetirementInput{Inspection: PostgresConsumedEnableInspectionInput{
			Original: executionplan.PostgresOriginalRecoveryFence{
				ContainerID: strings.Repeat("a", 64),
				StartedAt:   now.Add(-time.Hour),
				FinishedAt: now.Add(
					-30 * time.Minute,
				),
				Data: backingchange.PostgresStorageIdentity{Device: 1, Inode: 2},
			},
		}},
		Retired: executionplan.DormantPostgresRetirementReadback{ObservedAt: now.Add(-time.Second)},
	}
}

func postgresConsumedEnableOriginalStartedFixture(input PostgresConsumedEnableOriginalInput,
	grant PostgresConsumedEnableOriginalGrant,
) executionplan.PostgresRollbackStartedRuntime {
	original := input.Retirement.Inspection.Original
	return executionplan.PostgresRollbackStartedRuntime{
		ContainerID:    original.ContainerID,
		StartedAt:      grant.AdmittedAt.Add(time.Nanosecond),
		Storage:        original.Data,
		LocalImageID:   "sha256:" + strings.Repeat("e", 64),
		ArtifactSHA256: strings.Repeat("f", 64),
		NetworkID:      strings.Repeat("b", 64),
		EndpointID:     strings.Repeat("c", 64),
		Address:        "10.20.30.40",
	}
}
