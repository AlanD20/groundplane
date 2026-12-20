package composehelper

import (
	"context"
	"net/netip"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
)

func TestPostgresRollbackServingBracketsTheExactFencedPairAndEndpoint(t *testing.T) {
	now := time.Now().UTC()
	originalID, candidateID := strings.Repeat("a", 64), strings.Repeat("d", 64)
	originalData := backingchange.PostgresStorageIdentity{Device: 1, Inode: 2}
	candidateData := backingchange.PostgresStorageIdentity{Device: 1, Inode: 3}
	candidateStarted, candidateStopped, originalStarted := now.Add(
		-time.Hour,
	), now.Add(
		-time.Minute,
	), now.Add(
		-time.Second,
	)
	original := backingfence.Observation{
		ContainerID:     originalID,
		Status:          backingfence.Running,
		StartedAt:       originalStarted,
		RestartDisabled: true,
	}
	candidate := backingfence.Observation{
		ContainerID:     candidateID,
		Status:          backingfence.Exited,
		StartedAt:       candidateStarted,
		FinishedAt:      candidateStopped,
		RestartDisabled: true,
	}
	network, endpoint, address := strings.Repeat("b", 64), strings.Repeat("c", 64), netip.MustParseAddr("172.24.0.4")
	image, artifact := "sha256:"+strings.Repeat("e", 64), strings.Repeat("f", 64)
	runtime := PostgresRollbackOriginalStart{GrantRevision: 93, ObservedAt: now,
		PostgresRollbackOriginalReadback: PostgresRollbackOriginalReadback{
			OriginalImageID:        image,
			OriginalArtifactSHA256: artifact,
			PostgresRollbackFencedPair: PostgresRollbackFencedPair{Original: original, OriginalData: originalData,
				Candidate: candidate, CandidateData: candidateData},
		},
		Runtime: backingfence.PostgresRollbackStartedOriginal{
			Observation: original,
			NetworkID:   network,
			EndpointID:  endpoint,
			Address:     address,
		},
	}
	expected := executionplan.PostgresRollbackStartedReport{GrantRevision: 93, ObservedAt: now,
		Original: executionplan.PostgresRollbackStartedRuntime{
			ContainerID:    originalID,
			LocalImageID:   image,
			ArtifactSHA256: artifact,
			Storage:        originalData,
			NetworkID:      network,
			EndpointID:     endpoint,
			Address:        address.String(),
			StartedAt:      originalStarted,
		},
		Candidate: executionplan.PostgresRollbackFencedRuntime{ContainerID: candidateID, Storage: candidateData,
			StartedAt: candidateStarted, FinishedAt: candidateStopped}}
	for _, trial := range []struct {
		name        string
		changeAfter func(*PostgresRollbackOriginalStart)
	}{
		{name: "same physical runtime and continuously stopped replacement"},
		{name: "replaced endpoint", changeAfter: func(a *PostgresRollbackOriginalStart) { a.Runtime.EndpointID = strings.Repeat("a", 64) }},
		{name: "original restarted", changeAfter: func(a *PostgresRollbackOriginalStart) { a.Original.StartedAt = now }},
		{name: "replacement fence lost", changeAfter: func(a *PostgresRollbackOriginalStart) { a.Candidate.RestartDisabled = false }},
		{name: "replacement disappeared", changeAfter: func(a *PostgresRollbackOriginalStart) { a.Candidate.Status = backingfence.Absent }},
		{name: "original storage swapped", changeAfter: func(a *PostgresRollbackOriginalStart) { a.OriginalData.Inode++ }},
	} {
		t.Run(trial.name, func(t *testing.T) {
			observations := 0
			proof, err := bracketPostgresRollbackServing(context.Background(), expected,
				func(context.Context) (PostgresRollbackOriginalStart, error) {
					observations++
					current := runtime
					if observations == 2 && trial.changeAfter != nil {
						trial.changeAfter(&current)
					}
					return current, nil
				}, func(context.Context) (string, time.Time, error) {
					if observations != 1 {
						t.Fatalf("SQL probe ran outside topology bracket after %d observations", observations)
					}
					return "16.12", originalStarted, nil
				})
			if observations != 2 || (err != nil) != (trial.changeAfter != nil) {
				t.Fatalf("observations = %d, proof = %+v, error = %v", observations, proof, err)
			}
			if err == nil && (proof.Original != expected.Original || proof.Candidate != expected.Candidate ||
				!proof.Primary || proof.ServerVersion != "16.12" || proof.PostmasterStartedAt != originalStarted ||
				proof.CheckedAt.Before(now) || proof.ObservedAt.Before(proof.CheckedAt)) {
				t.Fatalf("unexpected serving proof %+v", proof)
			}
		})
	}
}

func TestPostgresRollbackServingUsesFixedReadOnlyQueries(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	started := time.Now().UTC().Truncate(time.Microsecond).Add(-time.Second)
	original := executionplan.PostgresRollbackStartedRuntime{ContainerID: strings.Repeat("c", 64),
		Address: "172.20.2.3", StartedAt: started}
	fake := runner.NewFake()
	fake.RunFunc = func(_ context.Context, call runner.RunCmdOpts) (runner.Result, error) {
		if !call.ReplaceEnv || call.Name != DockerExecutable || !slices.Contains(call.Args, original.ContainerID) {
			t.Fatalf("query escaped the exact retained runtime: %+v", call)
		}
		if slices.Contains(call.Args, "/usr/local/bin/pg_isready") {
			if !slices.Contains(call.Args, "--host="+original.Address) {
				t.Fatalf("unexpected TCP readiness args %q", call.Args)
			}
			return runner.Result{}, nil
		}
		if !slices.Contains(call.Args, "/usr/local/bin/psql") || !slices.Contains(call.Args, "--no-psqlrc") ||
			!slices.Contains(call.Args, "--host="+postgres16protocol.SocketDirectory) ||
			call.Args[len(call.Args)-1] != servingPostgresQuery {
			t.Fatalf("unexpected SQL probe args %q", call.Args)
		}
		return runner.Result{Stdout: []byte("160012|" + started.Format(time.RFC3339Nano) + "\n")}, nil
	}
	version, timestamp, err := probePostgresRollbackServing(ctx, fake, original)
	if err != nil || version != "16.12" || !timestamp.Equal(started) || len(fake.RecordedCalls()) != 2 {
		t.Fatalf("probe result %q, %v, %v over %d calls", version, timestamp, err, len(fake.RecordedCalls()))
	}
}

func TestPostgresRollbackServingSocketRejectsShadowMountAndUnrelatedVolume(t *testing.T) {
	exact := dormantPostgresMount{
		Type:        "volume",
		Name:        "exact",
		Destination: postgres16protocol.SocketDirectory,
		Writable:    true,
	}
	if !hasExactPostgresRollbackSocket([]dormantPostgresMount{exact}, "exact") {
		t.Fatal("proved socket was rejected")
	}
	for _, shadow := range []dormantPostgresMount{
		{Type: "bind", Destination: "/var/run"},
		{Type: "bind", Destination: postgres16protocol.SocketDirectory + "/.s.PGSQL.5432"},
		{Type: "volume", Name: "exact", Destination: "/different", Writable: true},
		{Type: "volume", Name: "foreign", Destination: postgres16protocol.SocketDirectory, Writable: true},
	} {
		if hasExactPostgresRollbackSocket([]dormantPostgresMount{exact, shadow}, "exact") {
			t.Fatalf("ambiguous socket accepted: %+v", shadow)
		}
	}
}
