package composehelper

import (
	"context"
	"net/netip"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/runner"
)

func TestPostgresReplicationInterruptedStandbyAccountsForExactLifecycle(t *testing.T) {
	input := postgresInterruptedStandbyFixture(t)
	observedAt := time.Now().UTC()
	if !input.valid(observedAt) {
		t.Fatal("invalid interrupted standby fixture")
	}
	standby := input.Bridge.Standby
	created := privatePostgresStandbyInspection{
		Status:      "created",
		ContainerID: input.Created.ContainerID,
		CreatedAt:   input.Created.CreatedAt,
	}
	running := created
	running.Status, running.Running, running.StartedAt = "running", true, input.LaunchExpiresAt.Add(time.Second)
	running.Endpoint = privatePostgresStandbyEndpoint{
		EndpointID: strings.Repeat("d", 64),
		NetworkID:  standby.NetworkID,
		Address:    standby.StandbyAddress,
	}
	exited := running
	exited.Status, exited.Running, exited.Endpoint = "exited", false, privatePostgresStandbyEndpoint{}
	exited.FinishedAt, exited.ExitKnown, exited.ExitCode, exited.OOMKilled = exited.StartedAt.Add(
		time.Second,
	), true, 137, true
	changed := running
	changed.ContainerID = strings.Repeat("6", 64)
	beforeLaunch := running
	beforeLaunch.StartedAt = input.Launch.RecordedAt
	for _, test := range []struct {
		name    string
		runtime privatePostgresStandbyInspection
		access  bool
		want    backingchange.PostgresReplicationStandbyRecoveryState
	}{
		{name: "positive absence", want: backingchange.PostgresReplicationStandbyAbsent},
		{name: "positive absence after access bind", access: true, want: backingchange.PostgresReplicationStandbyAbsent},
		{name: "created never started", runtime: created, access: true, want: backingchange.PostgresReplicationStandbyCreated},
		{name: "late running Start", runtime: running, access: true, want: backingchange.PostgresReplicationStandbyRunning},
		{name: "unclean exit", runtime: exited, access: true, want: backingchange.PostgresReplicationStandbyExited},
		{name: "mount disappeared", runtime: running},
		{name: "substituted container", runtime: changed, access: true},
		{name: "boot before launch", runtime: beforeLaunch, access: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			result, err := classifyInterruptedPostgresStandby(input, test.runtime, test.access, observedAt)
			if (err == nil) != (test.want != "") || result.State != test.want {
				t.Fatalf("unexpected standby recovery: %+v, %v", result, err)
			}
			if test.want == backingchange.PostgresReplicationStandbyExited &&
				(result.ExitCode == nil || *result.ExitCode != 137 || !result.OOMKilled) {
				t.Fatalf("lost exact exited status: %+v", result)
			}
		})
	}
	input.Created, input.CreatedRevision = backingchange.PostgresReplicationStandbyCreatedObservation{}, 0
	input.Launch, input.LaunchExpiresAt = PostgresReplicationStandbyAdmission{}, time.Time{}
	if result, err := classifyInterruptedPostgresStandby(input, created, true, observedAt); err != nil ||
		result.State != backingchange.PostgresReplicationStandbyCreated || result.ContainerID != created.ContainerID {
		t.Fatalf("could not observe unreported exact create: %+v, %v", result, err)
	}
	if _, err := classifyInterruptedPostgresStandby(input, running, true, observedAt); err == nil {
		t.Fatal("an unadmitted launch was accepted")
	}
}

func TestPostgresReplicationInterruptedStandbyAbsenceChecksKnownID(t *testing.T) {
	input := postgresInterruptedStandbyFixture(t)
	id := input.Created.ContainerID
	for _, renamed := range []bool{false, true} {
		commands := runner.NewFake()
		var queries []string
		commands.RunFunc = func(_ context.Context, call runner.RunCmdOpts) (runner.Result, error) {
			if slices.Contains(call.Args, "name=^/"+privatePostgresStandbyName(input.Bridge.Standby)+"$") {
				queries = append(queries, "name")
				return runner.Result{}, nil
			}
			if slices.Contains(call.Args, "id="+id) {
				queries = append(queries, "id")
				if renamed {
					return runner.Result{Stdout: []byte(id + "\n")}, nil
				}
				return runner.Result{}, nil
			}
			t.Fatalf("unexpected Docker command: %v", call.Args)
			return runner.Result{}, nil
		}
		got, err := readInterruptedPostgresStandbyContainer(t.Context(), commands, input.Bridge.Standby, id)
		if !slices.Equal(queries, []string{"name", "id"}) || (err != nil) != renamed || got.ContainerID != "" {
			t.Fatalf("incorrect absence for renamed=%v: %v %+v %v", renamed, queries, got, err)
		}
	}
}

func postgresInterruptedStandbyFixture(t *testing.T) PostgresReplicationStandbyInterruptionInput {
	t.Helper()
	standby := postgresStandbyCreateFixture(t)
	at, actor := *standby.Scope.Attempt.StartedAt, standby.Scope.Attempt.Executor
	standby.Scope.Attempt.Deadline = at.Add(30 * time.Second)
	actor.Generation++
	standby.ProtectedAccessRevision = 18
	placement := backingchange.PostgresReplicationStandbyPlacement{ImageReference: standby.ImageReference,
		ImageID: standby.ImageID, NetworkID: standby.NetworkID, Address: standby.StandbyAddress, StageVolume: standby.Seed.Launch.StageVolume,
		StageStorage: standby.Seed.Launch.StageStorage, DataStorage: standby.Seed.Data, ManifestSHA256: standby.Seed.ManifestSHA256,
		AccessVolume: privatePostgresStandbyAccessVolume(
			standby,
		), AccessStorage: backingchange.PostgresStorageIdentity{Device: 1, Inode: 7},
		StandbyConfig: standby.ProtectedAccess}
	create := backingchange.PostgresReplicationStandbyCreateGrant{
		Preflight: backingchange.PostgresReplicationStandbyCreatePreflight{
			Placement: placement, MaterialRevision: 16, MaterialEvidence: standby.Scope.Attempt.Input, SourceReceiptRevision: 18,
			SourceReceiptEvidence: standby.ProtectedAccess, NameVacant: true, AccessVolumeVacant: true, ObservedAt: at.Add(5 * time.Second)},
		Revision:   19,
		AdmittedAt: at.Add(6 * time.Second),
		ExpiresAt:  at.Add(10 * time.Second),
		Replay:     true,
	}
	created := backingchange.PostgresReplicationStandbyCreatedObservation{
		Placement:     placement,
		GrantRevision: create.Revision,
		ContainerID: strings.Repeat(
			"b",
			64,
		),
		CreatedAt:   at.Add(7 * time.Second),
		ObservedAt:  at.Add(8 * time.Second),
		CreatedOnly: true,
	}
	launch := PostgresReplicationStandbyAdmission{
		Launch: PostgresReplicationStandbyLaunch{ContainerID: created.ContainerID,
			ImageID: placement.ImageID, NetworkID: placement.NetworkID, Address: placement.Address, ManifestSHA256: placement.ManifestSHA256,
			SeedReceiptRevision: standby.SeedReceiptRevision, ProtectedAccessRevision: 20, ObservedAt: at.Add(9 * time.Second)},
		Revision:   21,
		RecordedAt: at.Add(10 * time.Second),
		Replay:     true,
	}
	return PostgresReplicationStandbyInterruptionInput{Bridge: PostgresReplicationPrivateBridge{Standby: standby,
		Subnet: netip.MustParsePrefix("10.68.33.0/29"), Gateway: netip.MustParseAddr("10.68.33.1")},
		Create: create, Created: created, CreatedRevision: 20, Launch: launch, LaunchExpiresAt: at.Add(25 * time.Second),
		Actor: actor, TLS: backingchange.PostgresReplicationTLSProof{RecipeSHA256: strings.Repeat("1", 64), CASHA256: strings.Repeat("2", 64),
			SourceSHA256: strings.Repeat(
				"3",
				64,
			), StandbySHA256: strings.Repeat("4", 64), ExpiresAt: standby.Scope.Attempt.Deadline}}
}
