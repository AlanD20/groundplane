package backingservices

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestPostgresRuntimeChangeConfigDiffShowsOnlySafeFields(t *testing.T) {
	fixture := newInstanceRestoreReviewFixture(t, "postgres")
	owner := fixture.selection.Owner
	profile := fixture.profile
	profile.Service.Mounts[0].Volume = ids.New(ids.KindVolume)
	previous := InstanceRestoreRuntimeRequest{Owner: owner, ReviewID: ids.New(ids.KindPlan),
		CandidateArtifactID: ids.New(ids.KindConfig), CandidateVolumeID: ids.New(ids.KindVolume)}
	profile.Files = testInstanceRestoreReviewFiles(previous)
	applied, err := RenderDirectInstanceRestoreCompose(previous, profile)
	if err != nil {
		t.Fatal(err)
	}
	const secret = "review-only-secret-fixture"
	direct := InstanceRestoreRuntimeRequest{Owner: owner, ReviewID: ids.New(ids.KindPlan),
		CandidateArtifactID: ids.New(ids.KindConfig), CandidateVolumeID: ids.New(ids.KindVolume)}
	profile.Files = testInstanceRestoreReviewFiles(direct)
	profile.RenderGeneration++
	profile.Service.Restart = "no"
	profile.Service.Resources.CPUs, profile.Service.Resources.Mem = 1.75, "1536m"
	profile.Service.Command = []string{"postgres", "-c", "application_name=" + secret}
	memory, interval, timeout, start, retries := 128, 17, 4, 30, 7
	parameters, file := "work_mem=8MB", "jit = off"
	if err := applyPostgresTuning(&profile.Service, PostgresRuntimeChangeSettings{ShmSizeMiB: &memory, HealthRetries: &retries, HealthIntervalSeconds: &interval, HealthTimeoutSeconds: &timeout, HealthStartPeriodSeconds: &start, Parameters: &parameters, ConfigFile: &file}); err != nil {
		t.Fatal(err)
	}
	checkTuning := func(t *testing.T, proposed PostgresRuntimeChangeConfig) {
		t.Helper()
		if proposed.ShmSizeMiB != memory || proposed.HealthIntervalSeconds != interval ||
			proposed.HealthTimeoutSeconds != timeout ||
			proposed.HealthStartPeriodSeconds != start ||
			proposed.HealthRetries != retries ||
			!strings.Contains(proposed.Parameters, "work_mem") ||
			!strings.Contains(proposed.ConfigFile, "jit") {
			t.Fatal("review did not retain the approved PostgreSQL settings")
		}
	}
	profile.Image.SelectedTag = "16.14-alpine"
	candidate, err := RenderDirectInstanceRestoreCompose(direct, profile)
	if err != nil {
		t.Fatal(err)
	}
	t.Run("Direct", func(t *testing.T) {
		diff := checkSafePostgresRuntimeChangeDiff(t, applied.Compose, candidate, secret)
		checkTuning(t, diff.Proposed)
		if diff.Current.CPUs != 1.5 || diff.Current.MemoryBytes != 512<<20 ||
			diff.Proposed.CPUs != 1.75 || diff.Proposed.MemoryBytes != 1536<<20 ||
			diff.Current.Image == diff.Proposed.Image || !diff.Startup.CommandChanged || diff.Startup.EntrypointChanged {
			t.Fatalf("incorrect runtime projection: %+v", diff)
		}
		altered := proto.CloneOf(candidate)
		altered.Compose.CanonicalYaml[0] ^= 1
		if _, err := postgresRuntimeChangeConfigDiff(applied.Compose, altered); err == nil {
			t.Fatal("review accepted tampered Compose bytes")
		}
	})
	t.Run("Managed", func(t *testing.T) {
		draft, inputs := managedRestorePreparationFixture(t)
		draft.Operation, draft.RecoveryPoint, draft.RestoreArtifact = backingchange.ChangeRuntime, "", nil
		spec := &inputs.Topology.CandidateSpec
		spec.Command, spec.PostgresConfig, spec.ShmSizeMiB, spec.Healthcheck = profile.Service.Command, profile.Service.PostgresConfig, memory, profile.Service.Healthcheck
		prepared, err := PrepareManagedPostgresRuntimeChange(ids.New(ids.KindPlan), draft, inputs)
		if err != nil {
			t.Fatal(err)
		}
		candidate, err := executionplan.OpenManagedPostgresPreparation(prepared.Plan, prepared.Authority,
			prepared.AuthorityInput, inputs.HostID, prepared.RuntimeInput)
		if err != nil {
			t.Fatal(err)
		}
		profile := fixture.profile
		profile.Service.ID, profile.Image.ServiceID = draft.Service, draft.Service
		previous.Owner.ProjectID, previous.Owner.EnvironmentID, previous.Owner.ServiceID =
			draft.BackingProject, draft.Environment, draft.Service
		previous.Owner.Environment = inputs.Topology.Environment
		previous.Owner.BackingNetworkID, profile.Zone = inputs.Topology.ConsumerZone.ID, inputs.Topology.ConsumerZone
		profile.Service.Zones = []string{profile.Zone.Name}
		profile.Files = testInstanceRestoreReviewFiles(previous)
		applied, err := RenderDirectInstanceRestoreCompose(previous, profile)
		if err != nil {
			t.Fatal(err)
		}
		diff := checkSafePostgresRuntimeChangeDiff(t, applied.Compose, candidate, secret)
		checkTuning(t, diff.Proposed)
		if !diff.Startup.CommandChanged || diff.Proposed.Image != candidate.ImageReference {
			t.Fatal("managed candidate startup changes were not displayed")
		}
	})
	t.Run("Native Managed baseline with proxy", func(t *testing.T) {
		placement := managedPostgresProvisionFixture(t)
		plan, err := CompileManagedPostgresProvision(placement)
		if err != nil {
			t.Fatal(err)
		}
		artifact := &agentpb.ComposeArtifact{}
		if err := proto.Unmarshal(plan.Basis.Compose, artifact); err != nil {
			t.Fatal(err)
		}
		config, profile, err := readPostgresRuntimeChangeConfig(artifact, 0)
		if err != nil || config.Image != placement.Topology.CandidateImageID || profile.Restart != "unless-stopped" {
			t.Fatalf("managed provision did not project the exact primary configuration: %v", err)
		}
	})
}

func checkSafePostgresRuntimeChangeDiff(
	t *testing.T,
	before *agentpb.ComposeArtifact,
	candidate *agentpb.BackingInstanceRuntime,
	secret string,
) PostgresRuntimeChangeConfigDiff {
	t.Helper()
	diff, err := postgresRuntimeChangeConfigDiff(before, candidate)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(diff)
	if err != nil || strings.Contains(string(raw), secret) ||
		strings.Contains(string(raw), before.AuthorizedVolumeDir) {
		t.Fatalf("runtime review exposed protected values: %v", err)
	}
	for _, settings := range []PostgresRuntimeChangeConfig{diff.Current, diff.Proposed} {
		if len(settings.Mounts) < 2 || settings.Mounts[0].Kind != "data" || settings.Mounts[0].VolumeID == "" {
			t.Fatalf("expected ordered managed data mount and runtime mount(s): %+v", settings.Mounts)
		}
	}
	return diff
}
