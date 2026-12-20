package composehelper

import (
	"encoding/json"
	"fmt"
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
)

func TestManagedPostgresAdoptionCustodyRejectsCompetingDockerMountOrEndpoint(t *testing.T) {
	const network = "consumer"
	target := backingchange.FenceTarget{
		ContainerID: strings.Repeat("a", 64),
		ProjectID: ids.New(
			ids.KindProject,
		), EnvironmentID: ids.New(ids.KindEnvironment), ServiceID: ids.New(ids.KindService),
	}
	selected := executionplan.ManagedPostgresAdoptionPreflight{ContainerID: target.ContainerID,
		ConsumerDockerID: strings.Repeat("b", 64), ConsumerEndpointID: strings.Repeat("c", 64),
		StableAlias: backingendpoint.New(target.ServiceID), ConsumerIP: netip.MustParseAddr("172.30.0.4")}
	volume := postgresRollbackVolume{
		Name:       "retained",
		Device:     "/gp/vol/env/retained",
		Mountpoint: "/docker/volumes/retained/_data",
	}
	observer := postgresRollbackObserver{ContainerID: strings.Repeat("d", 64), AgentID: "agent", Hostname: "observer",
		Image: "pinned-agent", VolumeRoot: "/gp/vol"}
	read := func(raw string) postgresAdoptionCustodyMember {
		t.Helper()
		var member postgresAdoptionCustodyMember
		if err := json.Unmarshal([]byte(raw), &member); err != nil {
			t.Fatal(err)
		}
		return member
	}
	agent := read(
		fmt.Sprintf(
			`{"ID":%q,"Name":"/groundplane-agent","AgentID":"agent","Hostname":"observer","Image":"pinned-agent",
	"Mode":"host","Kind":"agent","Managed":"true","Running":true,"Mounts":[{"Source":"/gp/vol","Destination":"/gp/vol","Type":"bind","RW":true}]}`,
			observer.ContainerID,
		),
	)
	live := read(
		fmt.Sprintf(
			`{"ID":%q,"Running":true,"Mode":%q,"Networks":{%q:{"NetworkID":%q,"EndpointID":%q,"IPAddress":"172.30.0.4"}}}`,
			target.ContainerID,
			network,
			network,
			selected.ConsumerDockerID,
			selected.ConsumerEndpointID,
		),
	)
	stopped := read(fmt.Sprintf(`{"ID":%q,"Running":false,"Mode":%q,"Networks":{%q:{"NetworkID":%q}}}`,
		target.ContainerID, network, network, selected.ConsumerDockerID))
	for _, trial := range []struct {
		name     string
		original postgresAdoptionCustodyMember
		stopped  bool
		other    string
		wantErr  bool
	}{
		{name: "serving exact primary", original: live, other: `"Name":"/other"`},
		{name: "known retired primary", original: stopped, stopped: true, other: `"Name":"/other"`},
		{name: "already running", original: live, stopped: true, other: `"Name":"/other"`, wantErr: true},
		{name: "raw path holder", original: live, other: `"Mounts":[{"Source":"/gp/vol/env/retained/subdir","RW":true}]`, wantErr: true},
		{name: "Docker path alias", original: stopped, stopped: true,
			other: `"Mounts":[{"Source":"/docker/volumes/retained/_data"}]`, wantErr: true},
		{name: "reserved endpoint taken", original: stopped, stopped: true, wantErr: true,
			other: `"Networks":{"consumer":{"IPAddress":"172.30.0.4"}}`},
		{name: "alias taken", original: stopped, stopped: true, wantErr: true,
			other: fmt.Sprintf(`"Networks":{"consumer":{"DNSNames":[%q]}}`, strings.ToUpper(selected.StableAlias)+".")},
		{name: "consumer namespace borrowed", original: live, other: `"Mode":"container:another"`, wantErr: true},
	} {
		t.Run(trial.name, func(t *testing.T) {
			other := read(fmt.Sprintf(`{"ID":%q,%s}`, strings.Repeat("e", 64), trial.other))
			err := verifyManagedPostgresAdoptionContainers(
				[]postgresAdoptionCustodyMember{trial.original, agent, other},
				target,
				selected,
				observer,
				volume,
				network,
				trial.stopped,
			)
			if (err != nil) != trial.wantErr {
				t.Fatalf("Docker custody = %v, want error %v", err, trial.wantErr)
			}
		})
	}
	ghost := map[string]postgresAdoptionBridgeEndpoint{
		target.ContainerID: {EndpointID: selected.ConsumerEndpointID, IPv4Address: "172.30.0.4/24"},
	}
	if err := verifyManagedPostgresAdoptionVacantBridge(ghost, selected); err == nil {
		t.Fatal("vacancy accepted a stale daemon-side endpoint")
	}
	if err := verifyManagedPostgresAdoptionVacantBridge(nil, selected); err != nil {
		t.Fatalf("the empty backed consumer bridge should remain intact and vacant: %v", err)
	}
}

func TestManagedPostgresAdoptionFenceBindsOrderedEffectsAndPhysicalFinishWindow(t *testing.T) {
	started := time.Date(2026, 12, 7, 0, 0, 0, 0, time.UTC)
	attempt := workexecution.Attempt{
		ID:        ids.New(ids.KindAttempt),
		StartedAt: &started,
		Deadline:  started.Add(time.Minute),
	}
	plan := workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("a", 64)}
	target := backingchange.FenceTarget{ContainerID: strings.Repeat("b", 64), StartedAt: started.Add(-time.Hour)}
	bound := managedAdoptionIncumbent{input: ManagedPostgresAdoptionCustodyInput{Attempt: attempt, Approved: plan},
		prior: backingchange.DirectPredecessor{Target: target}}
	request := bound.fenceAction(backingfence.RequestShutdown, 23)
	grant := ManagedPostgresAdoptionFenceGrant{Action: request, Revision: 24,
		AdmittedAt: started.Add(time.Second), ExpiresAt: started.Add(10 * time.Second)}
	if !validManagedPostgresAdoptionFenceGrant(grant, request, attempt) {
		t.Fatal("valid same-attempt durable shutdown grant was rejected")
	}
	for _, alter := range []func(*ManagedPostgresAdoptionFenceGrant){
		func(g *ManagedPostgresAdoptionFenceGrant) { g.Action.AttemptID = ids.New(ids.KindAttempt) },
		func(g *ManagedPostgresAdoptionFenceGrant) { g.Action.PreviousRevision++ },
		func(g *ManagedPostgresAdoptionFenceGrant) { g.Action.Storage.Inode++ },
		func(g *ManagedPostgresAdoptionFenceGrant) { g.Revision-- },
		func(g *ManagedPostgresAdoptionFenceGrant) { g.ExpiresAt = attempt.Deadline.Add(time.Second) },
	} {
		changed := grant
		alter(&changed)
		if validManagedPostgresAdoptionFenceGrant(changed, request, attempt) {
			t.Fatal("substituted or late shutdown grant was accepted")
		}
	}
	for _, finish := range []time.Time{grant.AdmittedAt.Add(-time.Nanosecond), grant.AdmittedAt, grant.ExpiresAt} {
		observation := backingfence.Observation{ContainerID: target.ContainerID, StartedAt: target.StartedAt,
			FinishedAt: finish, Status: backingfence.Exited, RestartDisabled: true}
		if !validManagedPostgresAdoptionIncumbent(observation, target, true) ||
			withinManagedPostgresAdoptionShutdown(observation, grant) != finish.Equal(grant.AdmittedAt) {
			t.Fatalf("shutdown completion at %v did not enforce the original admitted window", finish)
		}
		observation.ExitCode = 137
		if validManagedPostgresAdoptionIncumbent(observation, target, true) {
			t.Fatal("unclean stop established custody")
		}
	}
}
