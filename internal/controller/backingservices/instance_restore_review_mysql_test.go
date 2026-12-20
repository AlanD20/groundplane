package backingservices

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/adapters"
	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingprovision"
	"github.com/AlanD20/groundplane/internal/common/backingruntimefact"
	"github.com/AlanD20/groundplane/internal/common/entrymaterialization"
	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/imagefetch"
	materialization "github.com/AlanD20/groundplane/internal/common/taskmaterialization"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/composeidentity"
	"github.com/AlanD20/groundplane/internal/controller/composerender"
	"github.com/AlanD20/groundplane/internal/controller/environmentfile"
	"github.com/AlanD20/groundplane/internal/core"
	entryrecord "github.com/AlanD20/groundplane/internal/infra/etcd/entries"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/runtimeconfiguration"
	servicerecord "github.com/AlanD20/groundplane/internal/infra/etcd/services"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestDirectMySQLRuntimeReviewBindsAppliedAcknowledgementAndPositiveAbsence(t *testing.T) {
	fixture := newInstanceRestoreReviewFixture(t, "mysql")
	owner, profile := fixture.selection.Owner, fixture.profile
	profile.Service.Image = profile.Image.SelectedReference()
	priorVolume := profile.Service.Mounts[0].Volume
	volume := environmentprojection.EnvironmentVolumeIdentity{
		ID:  priorVolume,
		Key: managedBackingVolumeKey(priorVolume),
	}
	owner.Volumes = []environmentprojection.EnvironmentVolumeIdentity{volume}
	request := InstanceRestoreRuntimeRequest{Owner: owner, ReviewID: ids.New(ids.KindPlan),
		CandidateVolumeID: ids.New(ids.KindVolume), CandidateArtifactID: ids.New(ids.KindConfig)}
	incumbentRequest := InstanceRestoreRuntimeRequest{Owner: owner, ReviewID: ids.New(ids.KindPlan),
		CandidateVolumeID: priorVolume, CandidateArtifactID: ids.New(ids.KindConfig)}
	spec, err := adapters.BackingCreationSpec("mysql", "8.4", profile.Service.Authentication)
	if err != nil {
		t.Fatal(err)
	}
	spec.Image = profile.LocalImageID
	project := backingComposeProject(
		spec,
		owner.ServiceID,
		profile.Zone,
		&core.Volume{ID: volume.ID, Key: volume.Key},
		owner.Environment,
	)
	artifact, err := composerender.RenderCompose(composerender.ComposeRenderInput{
		Project: project, ArtifactID: incumbentRequest.CandidateArtifactID, ProjectOwnerKind: composerender.ComposeProjectOwnerBacking,
		ProjectID: owner.ProjectID, EnvironmentID: owner.EnvironmentID, PlanID: incumbentRequest.ReviewID,
		RenderGeneration: profile.RenderGeneration, AuthorizedVolumeDir: owner.Environment.VolumeDir,
		Identities: composeidentity.Snapshot{
			Services: []composeidentity.Resource{{Name: spec.ServiceName, ID: owner.ServiceID}},
			Networks: []composeidentity.Resource{{Name: profile.Zone.Name, ID: profile.Zone.ID}},
			Volumes:  []composeidentity.Resource{{Name: volume.Key, ID: volume.ID}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	workload := artifact.GetServices()[0]
	workload.ImageOs, workload.ImageArchitecture, workload.ImageVariant = "linux", profile.Image.Architecture, profile.Image.Variant
	encoded, err := (proto.MarshalOptions{Deterministic: true}).Marshal(artifact)
	if err != nil {
		t.Fatal(err)
	}
	desired := environmentprojection.EnvironmentComposeProjection{EnvironmentID: owner.EnvironmentID,
		RenderGeneration: profile.RenderGeneration, Volumes: owner.Volumes,
		DesiredServices: []servicerecord.EnvironmentServiceProjection{{EnvironmentID: owner.EnvironmentID,
			Desired: profile.Service, BackingNetworkID: owner.BackingNetworkID}},
		DesiredZones: []environmentprojection.EnvironmentZoneProjection{
			{EnvironmentID: owner.EnvironmentID, Desired: profile.Zone},
		},
		Entries: []entryrecord.Record{
			{EnvironmentID: owner.EnvironmentID, CurrentValueGenerationID: fixture.rootPin.GenerationId,
				Entry: core.EnvEntry{ID: fixture.rootPin.EntryId, Key: "MYSQL_ROOT_PASSWORD", Kind: core.EntryKindEnv,
					Secret: true, Exposure: []string{"all"}}},
		},
	}
	applied := desired
	applied.ComposeArtifact = encoded
	applied.BackingRuntime = mysqlReviewedRuntimeReceipt(
		t,
		artifact,
		workload,
		profile.LocalImageID,
		incumbentRequest.ReviewID,
		encoded,
	)
	configuration := runtimeconfiguration.Snapshot{ID: ids.New(ids.KindConfig), EnvironmentID: owner.EnvironmentID,
		Generation: profile.RenderGeneration, Files: []materialization.Record{{StepID: ids.New(ids.KindStep),
			MaterializationID: ids.New(ids.KindConfig), EnvironmentID: owner.EnvironmentID,
			Destination: environmentfile.EnvFileName(
				owner.EnvironmentID,
			), Mode: uint32(entrymaterialization.ModePrivate),
			OutputKind: materialization.OutputGeneratedEnvironment, Length: 100, SHA256: strings.Repeat("a", 64),
			Source: materialization.Source{Kind: materialization.SourceGeneratedEnvironment,
				GeneratedEnvironment: &materialization.GeneratedEnvironmentValueReference{FormatVersion: 1,
					Values: []materialization.GeneratedEnvironmentEntryReference{{Name: "MYSQL_ROOT_PASSWORD",
						Value: materialization.EntryValueReference{EntryID: fixture.rootPin.EntryId,
							ValueGenerationID: fixture.rootPin.GenerationId, Storage: materialization.EntryValueStorageSecret}}}}},
		}}}
	const currentDesiredRevision, servingRevision, configRevision = 8, 6, 7
	source := applied.BackingRuntime
	live := DirectBackingRestoreObservation{HostID: source.Attempt.Executor.HostID, ArtifactID: artifact.ArtifactId,
		ServingRevision: servingRevision, ContainerID: source.Observation.ContainerID, LocalImageID: source.LocalImageID,
		StartedAt: source.AcknowledgedAt.Add(
			time.Minute,
		), RestartPolicy: backingchange.RestartPolicy{Name: "unless-stopped"},
		Conditions: []keyvalue.Condition{{Key: "/test/authenticated-agent", ModRevision: 4}}}
	observe := func(_ context.Context, input DirectBackingRestoreObserveRequest) (DirectBackingRestoreObservation, error) {
		if input.ContainerID != source.Observation.ContainerID || input.HostID != source.Attempt.Executor.HostID ||
			input.ServingRevision != servingRevision || input.ConsumerNetworkID != owner.BackingNetworkID ||
			input.RetainedVolume != (backingchange.RetainedPredecessorVolume{ID: volume.ID, Key: volume.Key}) ||
			!proto.Equal(input.Applied, artifact) {
			t.Fatal("review selected a different incumbent runtime")
		}
		return live, nil
	}
	resolved := imagefetch.Plan{Requested: profile.Image.Repository + "@sha256:" + profile.Image.ChildDigest,
		Repository: profile.Image.Repository, ManifestDigest: "sha256:" + profile.Image.ChildDigest,
		ConfigDigest: profile.LocalImageID, Architecture: profile.Image.Architecture}
	resolve := func(_ context.Context, reference, architecture string) (imagefetch.Plan, error) {
		if reference != resolved.Requested || architecture != resolved.Architecture {
			t.Fatal("review selected a mutable or unrelated MySQL manifest")
		}
		return resolved, nil
	}
	review := func() (InstanceRestoreRuntimeReview, error) {
		return reviewAcknowledgedDirectMySQL(
			t.Context(),
			request,
			keyvalue.Versioned[environmentprojection.EnvironmentComposeProjection]{
				Record:       desired,
				ReadRevision: owner.ReadRevision,
				Revision:     currentDesiredRevision,
			},
			keyvalue.Versioned[environmentprojection.EnvironmentComposeProjection]{
				Record:       applied,
				ReadRevision: owner.ReadRevision,
				Revision:     servingRevision,
			},
			configuration,
			configRevision,
			environmentpath.DefaultVolumeRoot,
			observe,
			resolve,
		)
	}
	candidate, err := review()
	if err != nil {
		t.Fatal(err)
	}
	if candidate.Predecessor.Runtime == nil || candidate.Predecessor.Absence != nil || len(candidate.Conditions) != 4 ||
		candidate.Compose.GetFiles()[0].GetMaterializationId() != configuration.Files[0].MaterializationID ||
		candidate.Compose.GetRenderGeneration() != profile.RenderGeneration+1 ||
		candidate.Compose.GetImageReference() != profile.Image.SelectedReference() {
		t.Fatal("review lost original generation or serving configuration")
	}
	live.ContainerID, live.LocalImageID, live.StartedAt, live.RestartPolicy = "", "", time.Time{}, backingchange.RestartPolicy{}
	if _, err := review(); err == nil {
		t.Fatal("a missing live observation was treated as positive absence")
	}
	live.Absence = &DirectBackingRestoreAbsenceObservation{ConsumerNetworkID: owner.BackingNetworkID,
		ConsumerDockerID: strings.Repeat("e", 64), PriorContainerID: source.Observation.ContainerID,
		RetainedVolume: backingchange.RetainedPredecessorVolume{ID: volume.ID, Key: volume.Key}}
	missing, err := review()
	if err != nil || missing.Predecessor.Absence == nil || missing.Predecessor.Runtime != nil ||
		missing.Predecessor.Volume != volume.ID {
		t.Fatalf("positive missing-primary census lost retained storage authority: %v", err)
	}
	originalImage := resolved.ConfigDigest
	resolved.ConfigDigest = "sha256:" + strings.Repeat("a", 64)
	if _, err := review(); err == nil {
		t.Fatal("review accepted a changed OCI image without the acknowledged local image")
	}
	resolved.ConfigDigest = originalImage
	desired.Entries[0].CurrentValueGenerationID = ids.New(ids.KindConfig)
	if _, err := review(); err == nil {
		t.Fatal("review accepted an older acknowledged serving root than the desired generation")
	}
}

func mysqlReviewedRuntimeReceipt(t *testing.T, artifact *agentpb.ComposeArtifact, workload *agentpb.ComposeService,
	imageID, plan string, encoded []byte,
) *environmentprojection.BackingRuntimeReceipt {
	t.Helper()
	started := time.Date(2026, 8, 24, 12, 0, 0, 0, time.UTC)
	finished := started.Add(time.Minute)
	attempt := workexecution.Attempt{ID: ids.New(ids.KindAttempt), TaskID: ids.New(ids.KindTask),
		WorkItemID: ids.New(
			ids.KindWorkItem,
		), Number: 1, Executor: workexecution.Identity{Executor: workexecution.Agent,
			AgentID: ids.New(
				ids.KindAgent,
			), HostID: ids.New(ids.KindHost), Generation: 1}, Direction: workexecution.Forward,
		AssignedAt: started, StartedAt: &started, Deadline: started.Add(time.Hour),
		Input: workexecution.Input{ID: plan, SHA256: strings.Repeat("3", 64)}}
	stage, err := backingprovision.StageID(attempt.WorkItemID, backingprovision.VerifyRuntime)
	if err != nil {
		t.Fatal(err)
	}
	checkpoint := workexecution.Checkpoint{
		AttemptID:  attempt.ID,
		Sequence:   8,
		StageID:    stage,
		Evidence:   attempt.Input,
		RecordedAt: finished,
	}
	observation := backingruntimefact.Observation{ProjectName: artifact.ProjectName, ObservedAt: finished,
		ContainerID: strings.Repeat("c", 64), ServiceID: workload.ServiceId, ImageReference: workload.ImageReference,
		LocalImageID: imageID, State: agentpb.ObservedContainerState_OBSERVED_CONTAINER_STATE_RUNNING,
		Health: agentpb.ObservedContainerHealth_OBSERVED_CONTAINER_HEALTH_HEALTHY, Labels: workload.ExpectedLabels}
	result, err := backingprovision.CompletionEvidence(attempt, checkpoint, observation)
	if err != nil {
		t.Fatal(err)
	}
	attempt.FinishedAt, attempt.Outcome, attempt.Result = &finished, workexecution.Succeeded, &result
	digest := sha256.Sum256(encoded)
	return &environmentprojection.BackingRuntimeReceipt{
		ServiceID:        workload.ServiceId,
		ArtifactSHA256:   hex.EncodeToString(digest[:]),
		LocalImageID:     imageID,
		Adapter:          "mysql",
		Attempt:          attempt,
		Checkpoint:       checkpoint,
		Observation:      observation,
		RenderGeneration: 2,
		AcknowledgedAt:   finished,
	}
}
