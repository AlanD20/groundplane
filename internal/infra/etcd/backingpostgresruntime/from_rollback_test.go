package backingpostgresruntime

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/services"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestRollbackSelectsNewIncarnationWithOriginalRenderAndImage(t *testing.T) {
	raw, proof, terminal, checkpoint := verifiedRollbackRuntimeFixture(t)
	source, err := environmentprojection.NewBackingPostgresRollbackReceipt(
		raw,
		strings.Repeat("a", 64),
		terminal,
		checkpoint,
		proof,
	)
	if err != nil {
		t.Fatal(err)
	}
	projection := environmentprojection.EnvironmentComposeProjection{
		RevisionID: terminal.TaskID, EnvironmentID: proof.ForwardPlan.Environment, RenderGeneration: 12, ComposeArtifact: raw,
		BackingRuntime: source, DesiredServices: []services.EnvironmentServiceProjection{{
			EnvironmentID: proof.ForwardPlan.Environment, BackingNetworkID: proof.Original.ConsumerNetworkID,
			Desired: core.Service{ID: proof.ForwardPlan.Service, Adapter: "postgres"},
		}},
	}
	published, err := FromRollback(projection)
	if err != nil {
		t.Fatal(err)
	}
	value, err := Encode(published)
	if err != nil {
		t.Fatal(err)
	}
	got, err := Decode(value)
	if err != nil {
		t.Fatal(err)
	}
	selectedArtifact, selected, err := Select(got)
	if err != nil || selectedArtifact.GetArtifactId() != proof.Original.AppliedArtifactID ||
		source.RenderGeneration != 7 ||
		got.Rollback.Attempt.ID != terminal.ID ||
		got.Rollback.Rollback.Witness.Request.Original.StartedAt.Equal(proof.Original.Target.StartedAt) ||
		got.LocalImageID != selected.GetImageReference() ||
		!bytes.Equal(got.Artifact, raw) ||
		got.Provisioning != nil ||
		got.Restore != nil ||
		got.Deployment != nil {
		t.Fatalf("rollback did not select the original settings with a new start epoch: %v", err)
	}
	for _, mutate := range []func(*Record){
		func(record *Record) {
			record.Rollback.Rollback.Witness.Request.Original.EndpointID = strings.Repeat("2", 64)
		},
		func(record *Record) {
			record.Rollback.Rollback.Witness.Request.Original.StartedAt = proof.Original.Target.StartedAt
		},
		func(record *Record) { record.Rollback.RenderGeneration = projection.RenderGeneration },
		func(record *Record) { record.Rollback.Attempt.ID = ids.New(ids.KindAttempt) },
		func(record *Record) { record.Artifact = append(record.Artifact, 0) },
		func(record *Record) { record.Restore = record.Rollback },
	} {
		changed, err := Decode(value)
		if err != nil {
			t.Fatal(err)
		}
		mutate(&changed)
		if _, _, err := Select(changed); err == nil {
			t.Fatal("selected a changed rollback runtime or receipt")
		}
	}
}

func verifiedRollbackRuntimeFixture(t *testing.T) (
	[]byte, environmentprojection.BackingRollbackRuntimeReceipt, workexecution.Attempt, workexecution.Checkpoint,
) {
	t.Helper()
	at := time.Date(2026, 12, 6, 20, 0, 0, 0, time.UTC)
	ref := func() workexecution.Input {
		return workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("c", 64)}
	}
	artifactReference := ref()
	hostID, networkID := ids.New(ids.KindHost), ids.New(ids.KindNetwork)
	forward := change.Plan{
		ID:          ids.New(ids.KindPlan),
		Service:     ids.New(ids.KindService),
		Environment: ids.New(ids.KindEnvironment),
		BackingProject: ids.New(
			ids.KindProject,
		),
		Mode:        change.Direct,
		Operation:   change.RestoreInstance,
		Maintenance: true,
		RecoveryPoint: ids.New(
			ids.KindRecoveryPoint,
		),
		RestoreArtifact: &artifactReference,
		CandidateInput:  ref(),
		Consumers:       ref(),
		PriorVolume:     ids.New(ids.KindVolume),
		CandidateVolume: ids.New(ids.KindVolume),
	}
	target := change.FenceTarget{
		Engine:      change.Postgres,
		ContainerID: strings.Repeat("a", 64),
		ImageID:     "sha256:" + strings.Repeat("b", 64),
		StartedAt: at.Add(
			-time.Hour,
		),
		ProjectID:        forward.BackingProject,
		EnvironmentID:    forward.Environment,
		ServiceID:        forward.Service,
		ComposeName:      "postgres",
		AppliedPlanID:    ids.New(ids.KindPlan),
		RenderGeneration: 7,
		DataVolumeID:     forward.PriorVolume,
		DataVolumeKey:    "retained",
		RestartPolicy:    change.RestartPolicy{Name: "unless-stopped"},
	}
	artifact := retainedRollbackTestArtifact(t, target, networkID)
	raw, err := (proto.MarshalOptions{Deterministic: true}).Marshal(artifact)
	if err != nil {
		t.Fatal(err)
	}
	prior, priorRef, err := executionplan.CaptureBackingInstancePredecessor(
		ids.New(ids.KindPlan),
		environmentpath.DefaultVolumeRoot,
		executionplan.BackingInstancePredecessorCapture{
			Target:            target,
			HostID:            hostID,
			ServingRevision:   42,
			ConsumerNetworkID: networkID,
			Applied:           artifact,
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	forward.PriorRuntime = &priorRef
	original, err := executionplan.OpenBackingInstancePredecessor(
		prior,
		forward,
		hostID,
		environmentpath.DefaultVolumeRoot,
	)
	if err != nil {
		t.Fatal(err)
	}
	forwardRef, err := forward.Reference()
	if err != nil {
		t.Fatal(err)
	}
	history, err := forward.NewCutover(forwardRef)
	if err != nil {
		t.Fatal(err)
	}
	for range 6 {
		history, err = history.Begin(forward)
		if err != nil {
			t.Fatal(err)
		}
		observed := history.Pending.Target
		if history.Pending.Step == change.VerifyCandidate {
			observed.Runtime = ref()
		}
		history, err = history.Acknowledge(
			forward,
			change.Receipt{Effect: *history.Pending, Observed: observed, Proof: ref()},
		)
		if err != nil {
			t.Fatal(err)
		}
	}
	plan, err := change.PlanRollback(forward, history, change.RollbackRequest{ID: ids.New(ids.KindPlan),
		Retained: change.RuntimeGeneration{
			Runtime:  priorRef,
			VolumeID: forward.PriorVolume,
		}, DiscardCandidateWrites: true})
	if err != nil {
		t.Fatal(err)
	}
	planRef, err := plan.Reference()
	if err != nil {
		t.Fatal(err)
	}
	progress, err := plan.NewCutover(planRef)
	if err != nil {
		t.Fatal(err)
	}
	nativeStart, finished := at.Add(time.Second), at.Add(15*time.Second)
	terminal := workexecution.Attempt{
		ID:         ids.New(ids.KindAttempt),
		TaskID:     ids.New(ids.KindTask),
		WorkItemID: ids.New(ids.KindWorkItem),
		Number:     1,
		Executor: workexecution.Identity{
			Executor:   workexecution.Agent,
			HostID:     hostID,
			AgentID:    ids.New(ids.KindAgent),
			Generation: 1,
		},
		Direction:  workexecution.Forward,
		Input:      planRef,
		AssignedAt: at,
		StartedAt:  &nativeStart,
		FinishedAt: &finished,
		Deadline:   at.Add(time.Minute),
		Outcome:    workexecution.Succeeded,
	}
	network, err := networkname.New(networkID)
	if err != nil {
		t.Fatal(err)
	}
	witness := environmentprojection.BackingPostgresRollbackWitness{
		Attempt: environmentprojection.BackingPostgresRollbackAttempt{
			TaskID:    terminal.TaskID,
			WorkID:    terminal.WorkItemID,
			AttemptID: terminal.ID,
			Executor:  terminal.Executor,
		}, RecordedAt: at.Add(14 * time.Second),
		Request: environmentprojection.BackingPostgresRollbackServing{
			StartedRevision: 61, StableAlias: backingendpoint.New(forward.Service), NetworkName: network,
			ServerVersion: "16.2", PostmasterStartedAt: at.Add(9 * time.Second), Primary: true,
			CheckedAt: at.Add(10 * time.Second), ObservedAt: at.Add(12 * time.Second),
			Original: environmentprojection.BackingPostgresRollbackStarted{
				ContainerID:    target.ContainerID,
				LocalImageID:   target.ImageID,
				ArtifactSHA256: original.AppliedArtifactSHA256,
				Storage:        change.PostgresStorageIdentity{Device: 1, Inode: 20},
				StartedAt: at.Add(
					8 * time.Second,
				),
				NetworkID:  strings.Repeat("d", 64),
				EndpointID: strings.Repeat("e", 64),
				Address:    "10.0.10.3",
			},
			Candidate: environmentprojection.BackingPostgresRollbackFenced{ContainerID: strings.Repeat("f", 64),
				Status: "exited", RestartDisabled: true, StartedAt: at.Add(-time.Minute), FinishedAt: at.Add(5 * time.Second),
				Storage: change.PostgresStorageIdentity{Device: 1, Inode: 21}},
		},
	}
	encodeProof := func(raw []byte, err error) workexecution.Input {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		hash := sha256.Sum256(raw)
		return workexecution.Input{ID: planRef.ID, SHA256: hex.EncodeToString(hash[:])}
	}
	witness.EndpointProof = encodeProof(environmentprojection.EncodeBackingPostgresRollbackEndpoint(witness))
	servingProof := encodeProof(environmentprojection.EncodeBackingPostgresRollbackWitness(witness))
	for range 5 {
		progress, err = progress.Begin(plan)
		if err != nil {
			t.Fatal(err)
		}
		evidence := ref()
		switch progress.Pending.Step {
		case change.SwitchToOriginal:
			evidence = witness.EndpointProof
		case change.VerifyOriginalServing:
			evidence = servingProof
		}
		progress, err = progress.Acknowledge(
			plan,
			change.RollbackReceipt{Effect: *progress.Pending, Observed: progress.Pending.Target, Proof: evidence},
		)
		if err != nil {
			t.Fatal(err)
		}
	}
	terminal.Result = &servingProof
	checkpoint := workexecution.Checkpoint{AttemptID: terminal.ID, Sequence: 6,
		StageID: ids.DeriveAt(
			ids.KindStep,
			at,
			terminal.TaskID,
			"backing-rollback/"+string(change.VerifyOriginalServing),
		),
		Evidence: servingProof, RecordedAt: witness.RecordedAt}
	return raw, environmentprojection.BackingRollbackRuntimeReceipt{
		TaskCreatedAt:   at,
		ForwardPlan:     forward,
		ForwardProgress: history,
		Plan:            plan,
		Progress:        progress,
		Original:        original,
		Witness:         witness,
	}, terminal, checkpoint
}

func retainedRollbackTestArtifact(t *testing.T, target change.FenceTarget, networkID string) *agentpb.ComposeArtifact {
	t.Helper()
	directory, err := environmentpath.Derive(environmentpath.DefaultVolumeRoot, environmentpath.Scope{
		ProjectKind: environmentpath.ProjectKindBacking, ProjectID: target.ProjectID, EnvironmentID: target.EnvironmentID,
	})
	if err != nil {
		t.Fatal(err)
	}
	network, err := networkname.New(networkID)
	if err != nil {
		t.Fatal(err)
	}
	physicalVolume := "gp_vol_" + strings.ToLower(target.DataVolumeID)
	document := fmt.Sprintf(`services:
  postgres:
    image: %s
    restart: unless-stopped
    networks:
      backing: {aliases: [%s]}
    volumes:
      - {type: volume, source: retained, target: /var/lib/postgresql/data}
networks:
  backing: {external: true, name: %s}
volumes:
  retained:
    name: %s
    driver: local
    driver_opts: {type: none, o: bind, device: %s/retained}
`, target.ImageID, backingendpoint.New(target.ServiceID), network, physicalVolume, directory)
	hash := sha256.Sum256([]byte(document))
	return &agentpb.ComposeArtifact{ArtifactId: ids.New(ids.KindConfig), OwnerId: target.EnvironmentID,
		OwnerKind: agentpb.ComposeOwnerKind_COMPOSE_OWNER_KIND_ENVIRONMENT, ProjectName: "gp-" + strings.ToLower(target.EnvironmentID),
		AuthorizedVolumeDir: directory, CanonicalYaml: []byte(document), YamlSha256: hash[:],
		Services: []*agentpb.ComposeService{
			{ServiceId: target.ServiceID, ComposeName: target.ComposeName, ImageReference: target.ImageID,
				ExpectedReplicas: 1, PostgresToolsImage: "registry.example.test/postgres-tools@sha256:" + strings.Repeat("b", 64),
				ExpectedLabels: []*agentpb.LabelPair{
					{
						Key:   "com.groundplane.environment-id",
						Value: target.EnvironmentID,
					}, {Key: "com.groundplane.kind", Value: "service"},
					{
						Key:   "com.groundplane.managed",
						Value: "true",
					}, {Key: "com.groundplane.plan-id", Value: target.AppliedPlanID},
					{
						Key:   "com.groundplane.project-id",
						Value: target.ProjectID,
					}, {Key: "com.groundplane.render-generation", Value: "7"},
					{Key: "com.groundplane.service-id", Value: target.ServiceID},
				}},
		},
		Volumes: []*agentpb.ComposeVolume{
			{VolumeId: target.DataVolumeID, ComposeName: "retained", DockerName: physicalVolume,
				ExpectedLabels: []*agentpb.LabelPair{
					{
						Key:   "com.groundplane.environment-id",
						Value: target.EnvironmentID,
					}, {Key: "com.groundplane.kind", Value: "volume"},
					{
						Key:   "com.groundplane.managed",
						Value: "true",
					}, {Key: "com.groundplane.project-id", Value: target.ProjectID},
				}},
		},
	}
}
