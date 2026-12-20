package composehelper

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
)

func TestManagedPostgresDormantCleanupRequiresExactAdmissionAndReadback(t *testing.T) {
	prior := managedPostgresRollbackPreflightFixture(t).Original
	candidate := executionplan.DormantBackingCandidate{
		ContainerID: strings.Repeat("e", 64),
		DataDevice:  1,
		DataInode:   3,
	}
	startedAt := time.Now().UTC().Add(-time.Minute)
	input := ManagedPostgresDormantCleanupInput{
		Bound:   executionplan.BoundBackingChange{ManagedPredecessor: &prior, VerifiedPostgresCandidate: &candidate},
		Forward: workexecution.Attempt{StartedAt: &startedAt}, VerifiedRevision: 31,
	}
	for _, test := range []struct {
		name          string
		replay        bool
		absent        bool
		residualData  bool
		expired       bool
		changeAt      int
		change        func(*ManagedPostgresDormantCleanupObservation)
		admitErr      bool
		removeErr     bool
		removeCount   int
		shouldSucceed bool
	}{
		{name: "fresh grant removes only exact candidate", removeCount: 1, shouldSucceed: true},
		{name: "lost Docker reply reconciles observed absence", removeCount: 1, removeErr: true, shouldSucceed: true},
		{name: "committed expired replay only reads existing absence", replay: true, absent: true, expired: true, shouldSucceed: true},
		{name: "replay does not remove a present candidate", replay: true},
		{name: "replay does not remove residual adopted storage", replay: true, absent: true, residualData: true},
		{name: "fresh grant verifies absence after prior removal", absent: true, shouldSucceed: true},
		{name: "fresh grant completes exact partial retirement", absent: true, residualData: true, removeCount: 1, shouldSucceed: true},
		{name: "fresh grant rejects a candidate returning after absence", absent: true, residualData: true, changeAt: 2,
			change: func(observed *ManagedPostgresDormantCleanupObservation) { observed.CandidateAbsent = false }},
		{name: "expired fresh grant performs no mutations", expired: true},
		{name: "failed admission performs no mutations", admitErr: true},
		{name: "foreign container after admission", changeAt: 2, change: func(observed *ManagedPostgresDormantCleanupObservation) {
			observed.Candidate.ContainerID = strings.Repeat("a", 64)
		}},
		{name: "different storage before admission", changeAt: 1, change: func(observed *ManagedPostgresDormantCleanupObservation) {
			observed.Candidate.DataInode++
		}},
		{name: "switch detected after removal", removeCount: 1, changeAt: 3, change: func(observed *ManagedPostgresDormantCleanupObservation) {
			observed.EndpointEpoch++
		}},
		{name: "original exit detected after removal", removeCount: 1, changeAt: 3, change: func(observed *ManagedPostgresDormantCleanupObservation) {
			observed.Original.Status = backingfence.Exited
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			var reads, removes int
			absent := test.absent
			admit := func(context.Context, ManagedPostgresDormantCleanupObservation) (ManagedPostgresDormantCleanupGrant, error) {
				if test.admitErr {
					return ManagedPostgresDormantCleanupGrant{}, errors.New("grant refused")
				}
				admittedAt := time.Now().UTC()
				expiresAt := admittedAt.Add(time.Minute)
				if test.expired {
					admittedAt, expiresAt = admittedAt.Add(-10*time.Second), admittedAt.Add(-5*time.Second)
				}
				return ManagedPostgresDormantCleanupGrant{VerifiedRevision: 31, Revision: 32,
					AdmittedAt: admittedAt, ExpiresAt: expiresAt, Replay: test.replay}, nil
			}
			effects := managedPostgresDormantCleanupEffects{
				inspect: func(context.Context) (ManagedPostgresDormantCleanupObservation, error) {
					reads++
					observed := ManagedPostgresDormantCleanupObservation{
						Candidate: candidate, CandidateAbsent: absent, VolumeAbsent: absent, DirectoryAbsent: absent,
						Original: backingfence.Observation{ContainerID: prior.Primary.ContainerID,
							Status: backingfence.Running, StartedAt: prior.Primary.StartedAt},
						EndpointEpoch: prior.Route.Generation, ConfigSHA256: prior.ConfigSHA256, ObservedAt: time.Now().UTC(),
					}
					if reads == test.changeAt {
						test.change(&observed)
					}
					if test.residualData && removes == 0 {
						observed.VolumeAbsent, observed.DirectoryAbsent = false, false
					}
					return observed, nil
				},
				remove: func(ctx context.Context) error {
					if ctx.Err() != nil {
						t.Fatalf("removal used an expired context: %v", ctx.Err())
					}
					removes++
					absent = true
					if test.removeErr {
						return errors.New("Docker reply lost")
					}
					return nil
				},
			}
			result, err := removeManagedPostgresDormantCandidate(t.Context(), input, nil, admit, effects)
			if (err == nil) != test.shouldSucceed || removes != test.removeCount {
				t.Fatalf("result=%+v, error=%v, removals=%d", result, err, removes)
			}
			if test.shouldSucceed &&
				(!result.CandidateAbsent || result.CleanupRevision != 32 || result.Candidate != candidate) {
				t.Fatalf("unexpected exact cleanup readback: %+v", result)
			}
		})
	}
}

func TestManagedPostgresDormantCleanupBridgeRequiresOriginalAndProxy(t *testing.T) {
	topology := managedPostgresRollbackPreflightFixture(t).Original
	const network = "reviewed-private-bridge"
	for _, test := range []struct {
		name        string
		foreign     bool
		wrongPrefix bool
		noOriginal  bool
	}{
		{name: "original and proxy"},
		{name: "candidate attached", foreign: true},
		{name: "original moved", wrongPrefix: true},
		{name: "original detached", noOriginal: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			originalAddress := topology.Route.Upstream.String() + "/28"
			if test.wrongPrefix {
				originalAddress = topology.SpareIP.String() + "/28"
			}
			members := map[string]any{
				topology.Proxy.ContainerID: map[string]string{"EndpointID": topology.ProxyUpstreamEndpointID,
					"IPv4Address": topology.ProxyUpstreamIP.String() + "/28"},
			}
			if !test.noOriginal {
				members[topology.Primary.ContainerID] = map[string]string{"EndpointID": topology.PrimaryEndpointID,
					"IPv4Address": originalAddress}
			}
			if test.foreign {
				members[strings.Repeat("f", 64)] = map[string]string{"EndpointID": strings.Repeat("a", 64),
					"IPv4Address": topology.SpareIP.String() + "/28"}
			}
			commands := runner.NewFake()
			commands.RunFunc = func(_ context.Context, cmd runner.RunCmdOpts) (runner.Result, error) {
				if len(cmd.Args) != 5 || cmd.Args[0] != "network" || cmd.Args[1] != "inspect" ||
					cmd.Args[4] != topology.UpstreamNetwork.DockerID {
					t.Fatalf("unexpected Docker command %v", cmd.Args)
				}
				return dormantTestJSON(t, map[string]any{
					"Id": topology.UpstreamNetwork.DockerID, "Name": network, "Driver": "bridge", "Scope": "local", "Internal": true,
					"Labels": map[string]string{"com.groundplane.managed": "true", "com.groundplane.kind": "network",
						"com.groundplane.project-id": topology.Primary.ProjectID, "com.groundplane.environment-id": topology.Primary.EnvironmentID},
					"Containers": members,
				}), nil
			}
			err := verifyManagedPostgresCleanupBridge(t.Context(), commands, network, topology)
			if (err != nil) != (test.foreign || test.wrongPrefix || test.noOriginal) {
				t.Fatalf("unexpected exact bridge result: %v", err)
			}
		})
	}
}
