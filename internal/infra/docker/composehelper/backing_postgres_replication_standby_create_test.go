package composehelper

import (
	"encoding/json"
	"net/netip"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/pginstancebackup"
)

func TestPostgresNativeReplicationStandbyCreateUsesOnlySealedPrivateInputs(t *testing.T) {
	input := postgresStandbyCreateFixture(t)
	bridge, err := observePostgresPrivateBridgeFixture(t, input, "")
	if err != nil {
		t.Fatal(err)
	}
	cmd, err := PlanPostgresReplicationStandbyCreate(input, bridge)
	if err != nil {
		t.Fatal(err)
	}
	if cmd.Name != DockerExecutable || !slices.Equal(cmd.Args[:2], []string{"container", "create"}) ||
		len(cmd.Env) != 0 ||
		len(cmd.Stdin) != 0 ||
		!slices.Contains(cmd.Args, "--network="+input.NetworkID) ||
		!slices.Contains(cmd.Args, "--ip="+input.StandbyAddress.String()) ||
		!slices.Contains(cmd.Args, "--pull=never") ||
		!slices.Contains(cmd.Args, "--restart=no") ||
		!slices.Contains(
			cmd.Args,
			"type=volume,source="+input.Seed.Launch.StageVolume+",target="+privateStandbyDataMount+",volume-nocopy",
		) ||
		!slices.Contains(
			cmd.Args,
			"type=volume,source="+privatePostgresStandbyAccessVolume(
				input,
			)+",target="+privateStandbyAccess+",readonly,volume-nocopy",
		) ||
		!slices.Contains(cmd.Args, input.ImageReference) {
		t.Fatalf("unsafe private create request: %+v", cmd)
	}
	for _, mutate := range []func(*PostgresReplicationStandbyInput){
		func(bad *PostgresReplicationStandbyInput) { bad.ContainerID = strings.Repeat("5", 64) },
		func(bad *PostgresReplicationStandbyInput) { bad.ProtectedAccess = workexecution.Input{} },
		func(bad *PostgresReplicationStandbyInput) { bad.NetworkID = "--privileged" },
		func(bad *PostgresReplicationStandbyInput) { bad.SourceAddress = bad.StandbyAddress },
		func(bad *PostgresReplicationStandbyInput) { bad.Seed.Launch.StageVolume += ",readonly" },
		func(bad *PostgresReplicationStandbyInput) { bad.ImageReference = "postgres:16-alpine" },
		func(bad *PostgresReplicationStandbyInput) { bad.SlotReceipt.WALStatus = "lost" },
		func(bad *PostgresReplicationStandbyInput) { bad.Seed.Data = bad.Seed.Launch.StageStorage },
	} {
		bad := input
		mutate(&bad)
		if candidate, err := PlanPostgresReplicationStandbyCreate(bad, bridge); err == nil || len(candidate.Args) != 0 {
			t.Fatalf("invalid or already-created standby got a Create request: %+v %v", candidate, err)
		}
	}
	bridge.observedAt = bridge.observedAt.Add(-time.Minute)
	if candidate, err := PlanPostgresReplicationStandbyCreate(input, bridge); err == nil || len(candidate.Args) != 0 {
		t.Fatalf("expired bridge observation received a candidate create: %+v %v", candidate, err)
	}
}

func TestPostgresNativeReplicationStandbyMatchesConfinedCreatedRuntime(t *testing.T) {
	input := postgresStandbyCreateFixture(t)
	input.ContainerID = strings.Repeat("c", 64)
	network, err := networkname.New(input.Network)
	if err != nil {
		t.Fatal(err)
	}
	for _, fault := range []string{"", "clean exit", "crashed", "out of memory", "unknown exit", "wrong address", "foreign bridge", "writeable credentials", "volume copies image", "supplementary group", "already started"} {
		t.Run(fault, func(t *testing.T) {
			type config = map[string]any
			data := config{
				"Type":          "volume",
				"Source":        input.Seed.Launch.StageVolume,
				"Target":        privateStandbyDataMount,
				"VolumeOptions": config{"NoCopy": fault != "volume copies image"},
			}
			credentials := config{
				"Type":          "volume",
				"Source":        privatePostgresStandbyAccessVolume(input),
				"Target":        privateStandbyAccess,
				"ReadOnly":      fault != "writeable credentials",
				"VolumeOptions": config{"NoCopy": true},
			}
			staticIP := input.StandbyAddress.String()
			if fault == "wrong address" {
				staticIP = input.SourceAddress.String()
			}
			observedNetwork := network
			if fault == "foreign bridge" {
				observedNetwork = "another-bridge"
			}
			host := config{
				"NetworkMode":    input.NetworkID,
				"ReadonlyRootfs": true,
				"CapDrop":        []string{"ALL"},
				"IpcMode":        "private",
				"SecurityOpt": []string{
					"no-new-privileges:true",
				},
				"Tmpfs":  config{privateStandbySocket: privateStandbyTmpfs},
				"Mounts": []config{data, credentials},
			}
			if fault == "supplementary group" {
				host["GroupAdd"] = []string{"0"}
			}
			expected := config{
				"Id":    input.ContainerID,
				"Image": input.ImageID,
				"Name":  "/" + privatePostgresStandbyName(input),
				"Config": config{
					"Image":      input.ImageReference,
					"User":       "70:70",
					"Entrypoint": []string{"/bin/sh"},
					"Cmd":        privatePostgresStandbyCommand(input),
					"Healthcheck": config{
						"Test": []string{"NONE"},
					},
					"Labels": config{
						postgresStandbyAttemptLabel:  input.Scope.Attempt.ID,
						postgresStandbyManifestLabel: input.Seed.ManifestSHA256,
					},
				},
				"Host":  host,
				"State": config{"Status": "created", "Running": fault == "already started"},
				"Networks": config{
					observedNetwork: config{
						"NetworkID":  input.NetworkID,
						"IPAMConfig": config{"IPv4Address": staticIP},
					},
				},
				"Mounts": []config{
					{
						"Type":        "volume",
						"Name":        input.Seed.Launch.StageVolume,
						"Destination": privateStandbyDataMount,
						"RW":          true,
					},
					{
						"Type":        "volume",
						"Name":        privatePostgresStandbyAccessVolume(input),
						"Destination": privateStandbyAccess,
						"RW":          false,
					},
				},
			}
			raw, err := json.Marshal(expected)
			if err != nil {
				t.Fatal(err)
			}
			var observed privatePostgresStandbyDocker
			if err := json.Unmarshal(raw, &observed); err != nil {
				t.Fatal(err)
			}
			if fault == "clean exit" || fault == "crashed" || fault == "out of memory" || fault == "unknown exit" {
				observed.State.Status = "exited"
				observed.State.StartedAt = time.Now().UTC().Add(-time.Minute)
				observed.State.FinishedAt = observed.State.StartedAt.Add(time.Second)
				oomKilled, exitCode := fault == "out of memory", 0
				observed.State.OOMKilled = &oomKilled
				if fault == "crashed" {
					exitCode = 137
				}
				if fault != "unknown exit" {
					observed.State.ExitCode = &exitCode
				}
			}
			actual, err := matchPrivatePostgresStandby(input, observed)
			if (err == nil) != (fault == "" || fault == "clean exit") || fault == "" && !actual.created() ||
				fault == "clean exit" && !actual.cleanlyExited() {
				t.Fatalf("standby crossed dormant identity guard: %+v %v", actual, err)
			}
		})
	}
}

func postgresStandbyCreateFixture(t *testing.T) PostgresReplicationStandbyInput {
	t.Helper()
	probe, _ := replicationProofFixture(t)
	plan := probe.Plan
	at := time.Now().UTC().Add(-time.Minute)
	source := PostgresReplicationRuntime{
		Target: backingchange.FenceTarget{Engine: backingchange.Postgres, ContainerID: strings.Repeat("a", 64),
			ImageID: "sha256:" + strings.Repeat("b", 64), StartedAt: at.Add(-time.Hour), ProjectID: plan.BackingProject,
			EnvironmentID: plan.Environment, ServiceID: plan.Service, ComposeName: "postgres", AppliedPlanID: ids.New(ids.KindPlan),
			RenderGeneration: 1, DataVolumeID: plan.PriorVolume, DataVolumeKey: "pgdata"},
		Data:       PostgresDataIdentity{Device: 1, Inode: 2},
		ConfigHash: strings.Repeat("c", 64),
	}
	var err error
	source.Generation, err = SealPostgresReplicationRuntime(
		plan.PriorRuntime.ID,
		source.Target,
		source.Data,
		source.ConfigHash,
	)
	if err != nil {
		t.Fatal(err)
	}
	plan.PriorRuntime = &source.Generation.Runtime
	ref, err := plan.Reference()
	if err != nil {
		t.Fatal(err)
	}
	progress, err := plan.NewCutover(ref)
	if err != nil {
		t.Fatal(err)
	}
	progress, err = progress.Begin(plan)
	if err != nil {
		t.Fatal(err)
	}
	attempt := workexecution.Attempt{
		ID:         ids.New(ids.KindAttempt),
		WorkItemID: ids.New(ids.KindWorkItem),
		TaskID:     ids.New(ids.KindTask),
		Number:     1,
		Executor: workexecution.Identity{
			Executor:   workexecution.Agent,
			HostID:     ids.New(ids.KindHost),
			AgentID:    ids.New(ids.KindAgent),
			Generation: 1,
		},
		Direction:  workexecution.Forward,
		Input:      ref,
		AssignedAt: at,
		StartedAt:  &at,
		Deadline:   at.Add(3 * time.Minute),
	}
	scope := PostgresReplicationSlotInput{
		Attempt:                 attempt,
		Plan:                    plan,
		Cutover:                 progress,
		Source:                  source,
		VolumeRoot:              environmentpath.DefaultVolumeRoot,
		SlotNonce:               [16]byte{1},
		MaximumRetainedWALBytes: 512 * 1024 * 1024,
	}
	intent, err := scope.intent()
	if err != nil {
		t.Fatal(err)
	}
	stage, err := backingchange.PostgresReplicationSeedStageVolume(attempt.ID)
	if err != nil {
		t.Fatal(err)
	}
	slot := backingchange.PostgresReplicationSlotReceipt{Intent: intent, GrantRevision: 10,
		Source: postgres16protocol.ReplicationIdentity{
			SystemID: "82716354",
			Timeline: 3,
			FlushLSN: "0/64",
		}, RestartLSN: "0/60",
		SafeWALBytes: 1024, WALKeepLimit: scope.MaximumRetainedWALBytes, WALStatus: "reserved", Inactive: true, ObservedAt: at.Add(time.Second)}
	seed := pginstancebackup.ReplicationSeedResult{
		LaunchRevision: 12,
		Launch: backingchange.PostgresReplicationSeedLaunch{
			SlotReceiptEvidence: ref, SlotReceiptRevision: 11, CandidateInput: plan.CandidateInput, CandidateVolume: plan.CandidateVolume,
			HelperContainerID: strings.Repeat("e", 64), HelperConfigSHA256: strings.Repeat("f", 64), StageVolume: stage,
			StageStorage: backingchange.PostgresStorageIdentity{
				Device: 1,
				Inode:  5,
			}, ObservedAt: at.Add(2 * time.Second), CreatedOnly: true},
		Data: backingchange.PostgresStorageIdentity{
			Device: 1,
			Inode:  6,
		},
		ManifestSHA256: strings.Repeat("d", 64),
		StartedAt:      at.Add(3 * time.Second),
		ObservedAt:     at.Add(4 * time.Second),
	}
	return PostgresReplicationStandbyInput{
		Scope:               scope,
		SlotReceipt:         slot,
		Seed:                seed,
		SeedReceiptRevision: 13,
		Network:             ids.New(ids.KindNetwork),
		ImageReference: "postgres:16.13-alpine@sha256:" + strings.Repeat(
			"8",
			64,
		),
		ImageID: "sha256:" + strings.Repeat("9", 64),
		NetworkID: strings.Repeat(
			"1",
			64,
		),
		SourceEndpointID:        strings.Repeat("2", 64),
		SourceAddress:           netip.MustParseAddr("10.68.33.2"),
		StandbyAddress:          netip.MustParseAddr("10.68.33.3"),
		ProtectedAccessRevision: 14,
		ProtectedAccess:         workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("3", 64)},
	}
}
