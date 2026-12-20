package backingservices

import (
	"bytes"
	"context"
	"encoding/hex"
	"math"
	"net/netip"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/composerender"
	"github.com/AlanD20/groundplane/internal/controller/hostplacement"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/internal/infra/etcd"
	native "github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	backingrecords "github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupplanning"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	servicerecord "github.com/AlanD20/groundplane/internal/infra/etcd/services"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
	"gopkg.in/yaml.v3"
)

func TestPrepareDirectPostgresRuntimeChangeRendersDistinctDormantServingCandidate(t *testing.T) {
	fixture := newInstanceRestoreReviewFixture(t, "postgres")
	owner, base := fixture.selection.Owner, fixture.profile
	owner.RenderGeneration = base.RenderGeneration
	priorVolume := base.Service.Mounts[0].Volume
	owner.Volumes = []environmentprojection.EnvironmentVolumeIdentity{
		{ID: priorVolume, Key: managedBackingVolumeKey(priorVolume)},
	}
	request := InstanceRestoreRuntimeRequest{
		Owner:               owner,
		ReviewID:            ids.New(ids.KindPlan),
		CandidateVolumeID:   ids.New(ids.KindVolume),
		CandidateArtifactID: ids.New(ids.KindConfig),
	}
	previous := InstanceRestoreRuntimeRequest{
		Owner:               owner,
		ReviewID:            ids.New(ids.KindPlan),
		CandidateVolumeID:   priorVolume,
		CandidateArtifactID: ids.New(ids.KindConfig),
	}
	old := base
	old.Files = testInstanceRestoreReviewFiles(previous)
	old.Service.Mounts = append([]core.Mount(nil), old.Service.Mounts...)
	old.Service.Mounts[0].Volume = request.CandidateVolumeID
	incumbent, err := RenderDirectInstanceRestoreCompose(previous, old)
	if err != nil {
		t.Fatal(err)
	}
	draft := backingchange.Plan{ID: request.ReviewID, BackingProject: owner.ProjectID, Environment: owner.EnvironmentID,
		Service: owner.ServiceID, Operation: backingchange.ChangeRuntime, Mode: backingchange.Direct, Maintenance: true,
		PriorRuntime: fixture.predecessor.Runtime, PriorVolume: priorVolume, CandidateVolume: request.CandidateVolumeID,
		Consumers: workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("3", 64)}}
	profile := base
	profile.RenderGeneration++
	profile.Image.SelectedTag = "16.14-alpine"
	profile.Image.ChildDigest = strings.Repeat("d", 64)
	profile.Image.ConfigDigest = strings.Repeat("f", 64)
	profile.LocalImageID = "sha256:" + profile.Image.ConfigDigest
	profile.Service.Image = profile.Image.SelectedReference()
	profile.Service.Resources = core.Resources{CPUs: 2.5, Mem: "768m"}
	profile.Service.Command = []string{"postgres", "-c", "max_connections=150"}
	profile.Service.Entrypoint = []string{"docker-entrypoint.sh"}
	profile.Files = testInstanceRestoreReviewFiles(request)
	inputID := ids.New(ids.KindPlan)
	raw, ref, err := PrepareDirectPostgresRuntimeChange(inputID, draft, request, profile, incumbent.GetCompose())
	if err != nil {
		t.Fatal(err)
	}
	draft.CandidateInput = ref
	opened, err := executionplan.OpenBackingInstanceRuntime(raw, draft)
	if err != nil {
		t.Fatal(err)
	}
	applied := opened.GetCompose()
	service := applied.GetServices()[0]
	originalSocket, err := postgres16protocol.SelectSocketVolume(
		incumbent.GetCompose(),
		incumbent.GetCompose().GetServices()[0],
	)
	if err != nil || originalSocket == nil || originalSocket.DataVolumeID != priorVolume {
		t.Fatalf("restored incumbent lost its data-scoped socket: %v", err)
	}
	candidateSocket, err := postgres16protocol.SelectSocketVolume(applied, service)
	if err != nil || candidateSocket == nil || candidateSocket.DataVolumeID != request.CandidateVolumeID ||
		candidateSocket.DockerName() == originalSocket.DockerName() {
		t.Fatalf("serving runtime did not seal a distinct data-scoped socket: %v", err)
	}
	artifactBytes, err := proto.Marshal(applied)
	if err != nil {
		t.Fatal(err)
	}
	desired := profile.Service
	desired.Name = service.GetComposeName()
	identities, err := composerender.ComposeIdentitySnapshotFromProjection(
		environmentprojection.EnvironmentComposeProjection{
			ComposeArtifact: artifactBytes,
			DesiredServices: []servicerecord.EnvironmentServiceProjection{{Desired: desired}},
		},
	)
	if err != nil || len(identities.Services) != 1 || !identities.Services[0].PostgresSocket ||
		identities.Services[0].PostgresSocketDataVolumeID != request.CandidateVolumeID {
		t.Fatalf("applied socket scope was lost from the next Compose projection: %v", err)
	}
	if service.GetServiceId() != owner.ServiceID ||
		service.GetComposeName() == incumbent.GetCompose().GetServices()[0].GetComposeName() ||
		service.GetImageReference() != profile.Image.Reference() ||
		opened.GetRenderGeneration() != profile.RenderGeneration ||
		len(opened.GetFiles()) != 1 ||
		!proto.Equal(opened.GetFiles()[0], profile.Files[0]) {
		t.Fatal("reviewed replacement lost distinct runtime, logical service, image, generation, or protected files")
	}
	var document struct {
		Services map[string]struct {
			Restart    string   `yaml:"restart"`
			CPUs       float64  `yaml:"cpus"`
			Memory     string   `yaml:"mem_limit"`
			Command    []string `yaml:"command"`
			Entrypoint []string `yaml:"entrypoint"`
			Ports      []string `yaml:"ports"`
			Networks   map[string]struct {
				Aliases []string `yaml:"aliases"`
			} `yaml:"networks"`
		} `yaml:"services"`
	}
	if err := yaml.Unmarshal(applied.GetCanonicalYaml(), &document); err != nil {
		t.Fatal(err)
	}
	config := document.Services[service.GetComposeName()]
	if config.Restart != "no" || config.CPUs != 2.5 || config.Memory != "805306368" || len(config.Ports) != 0 ||
		!slices.Equal(
			config.Command,
			profile.Service.Command,
		) || !slices.Equal(config.Entrypoint, profile.Service.Entrypoint) ||
		!slices.Equal(config.Networks[profile.Zone.Name].Aliases, []string{backingendpoint.New(owner.ServiceID)}) ||
		profile.Service.Restart != "unless-stopped" {
		t.Fatalf("unexpected dormant replacement settings: %+v", config)
	}
	if repeated, same, err := PrepareDirectPostgresRuntimeChange(
		inputID,
		draft,
		request,
		profile,
		incumbent.GetCompose(),
	); err != nil ||
		same != ref ||
		!bytes.Equal(repeated, raw) {
		t.Fatalf("approved runtime did not reopen deterministically: %v", err)
	}
	verifyPostgresRuntimeChangeApproval(t, draft, raw, previous.ReviewID, incumbent, opened)
	for _, mutate := range []func(*backingchange.Plan, *InstanceRestoreDirectProfile, *agentpb.ComposeArtifact){
		func(plan *backingchange.Plan, _ *InstanceRestoreDirectProfile, _ *agentpb.ComposeArtifact) {
			plan.Maintenance = false
		},
		func(_ *backingchange.Plan, candidate *InstanceRestoreDirectProfile, _ *agentpb.ComposeArtifact) {
			candidate.Service.Image = "postgres:16.14-alpine@sha256:" + strings.Repeat("9", 64)
		},
		func(_ *backingchange.Plan, candidate *InstanceRestoreDirectProfile, _ *agentpb.ComposeArtifact) {
			candidate.Service.Resources.CPUs = math.SmallestNonzeroFloat64
		},
		func(_ *backingchange.Plan, _ *InstanceRestoreDirectProfile, prior *agentpb.ComposeArtifact) {
			prior.Services[0].ComposeName = service.GetComposeName()
		},
	} {
		changedPlan, changedProfile, changedPrior := draft, profile, proto.CloneOf(incumbent.GetCompose())
		mutate(&changedPlan, &changedProfile, changedPrior)
		if _, _, err := PrepareDirectPostgresRuntimeChange(
			inputID,
			changedPlan,
			request,
			changedProfile,
			changedPrior,
		); err == nil {
			t.Fatal("unreviewed or colliding runtime was sealed")
		}
	}
}

func verifyPostgresRuntimeChangeApproval(t *testing.T, plan backingchange.Plan, runtime []byte, priorPlan string,
	prior, candidate *agentpb.BackingInstanceRuntime,
) {
	t.Helper()
	at := time.Now().UTC()
	applied := prior.GetCompose()
	service := applied.GetServices()[0]
	pin := backingchange.PostgresReplicationRuntimePin{
		Target: backingchange.FenceTarget{
			Engine:           backingchange.Postgres,
			ContainerID:      strings.Repeat("a", 64),
			ImageID:          "sha256:" + hex.EncodeToString(prior.GetLocalImageIdSha256()),
			StartedAt:        at.Add(-time.Hour),
			ProjectID:        plan.BackingProject,
			EnvironmentID:    plan.Environment,
			ServiceID:        plan.Service,
			ComposeName:      service.GetComposeName(),
			AppliedPlanID:    priorPlan,
			RenderGeneration: prior.GetRenderGeneration(),
			DataVolumeID:     plan.PriorVolume,
			DataVolumeKey:    applied.GetVolumes()[0].GetComposeName(),
			RestartPolicy:    backingchange.RestartPolicy{Name: "unless-stopped"},
		},
		Storage: backingchange.PostgresStorageIdentity{Device: 1, Inode: 2}, ConfigHash: strings.Repeat("b", 64),
	}
	source, err := pin.Reference(plan.PriorRuntime.ID)
	if err != nil {
		t.Fatal(err)
	}
	plan.PriorRuntime = &source.Runtime
	plan.Consumers, err = native.InstanceConsumerReference(plan.Consumers.ID, nil)
	if err != nil {
		t.Fatal(err)
	}
	hash := strings.Repeat("1", 64)
	profile := postgres16protocol.ManagedLaunchProfileSHA256()
	host := ids.New(ids.KindHost)
	input := PostgresRuntimeChangeReviewInput{
		Primary: PostgresRuntimeChangePrimary{Applied: applied, Source: pin,
			Placement:  hostplacement.Snapshot{ReadRevision: 10, Identity: workexecution.Identity{HostID: host}},
			Conditions: []keyvalue.Condition{{Key: "/applied", ModRevision: 5}, {Key: "/host", ModRevision: 3}}},
		Consumers: backupplanning.InstanceRestoreConsumerSelection{ReadRevision: 10,
			Conditions: []keyvalue.Condition{{Key: "/consumers", ModRevision: 8}}},
		Work: etcd.PostgresRuntimeChangeWorkInput{
			HostID:       host,
			Plan:         plan,
			Runtime:      runtime,
			ReadRevision: 10,
			ReviewGuards: []keyvalue.Condition{{Key: "/applied", ModRevision: 5}, {Key: "/host", ModRevision: 3}},
			Slot: native.PostgresReplicationSlotReview{Source: pin, AllocationNonce: [16]byte{1},
				MaximumRetainedWALBytes: 64 << 20, SeedTools: postgres16protocol.ManagedReleaseImage{
					RepositoryDigest: "ghcr.io/fixture/postgres16-tools@sha256:" + strings.Repeat("2", 64),
					ImageID:          "sha256:" + strings.Repeat("3", 64),
					Manifest: postgres16protocol.ManagedReleaseManifest{
						Schema:              1,
						OS:                  "linux",
						Architecture:        service.GetImageArchitecture(),
						PostgreSQLMajor:     16,
						HelperSHA256:        hash,
						GateSHA256:          hash,
						PGDumpSHA256:        hash,
						PGRestoreSHA256:     hash,
						PSQLSHA256:          hash,
						LaunchProfileSHA256: hex.EncodeToString(profile[:]),
						GateSeccompSHA256:   hash,
					},
				}},
			Bridge: backingchange.PostgresReplicationBridgeTopology{
				Network: ids.New(ids.KindNetwork),
				Subnet:  netip.MustParsePrefix("10.77.0.0/29"),
				Gateway: netip.MustParseAddr(
					"10.77.0.1",
				),
				SourceAddress:  netip.MustParseAddr("10.77.0.2"),
				StandbyAddress: netip.MustParseAddr("10.77.0.3"),
			},
			BridgePool: netip.MustParsePrefix("10.0.0.0/8"),
			ProtectedSetup: native.PostgresReplicationProtectedSetupReview{
				CandidateImage:     candidate.GetImageReference(),
				SourceConfigSHA256: pin.ConfigHash,
			},
			DirectEndpoint: func(context.Context, backingrecords.PostgresReplicationWriterFenceSource, workexecution.Item) (workqueue.Change, error) {
				t.Fatal("review must not prepare the serving endpoint for execution")
				return workqueue.Change{}, nil
			},
		},
	}
	review, err := PreparePostgresRuntimeChangeReview(input)
	if err != nil {
		t.Fatal(err)
	}
	defer review.ClearRuntimeInputs()
	approval := review.Summary.Approval
	if approval.Validate() != nil || review.Summary.Config.Proposed.MemoryBytes != 768<<20 ||
		review.Summary.Config.Proposed.CPUs != 2.5 || !review.Summary.Config.Startup.CommandChanged {
		t.Fatalf("review omitted approved settings: %+v", review.Summary)
	}
	input.Work.ReadRevision++
	input.Consumers.ReadRevision++
	input.Primary.Placement.ReadRevision++
	slices.Reverse(input.Work.ReviewGuards)
	reopened, err := PreparePostgresRuntimeChangeReview(input)
	if err != nil || reopened.Summary.Approval != approval {
		t.Fatalf("unchanged authority produced a different approval: %v", err)
	}
	defer reopened.ClearRuntimeInputs()
	intent := workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: hash}
	accepted := workqueue.TaskSnapshot{
		Revision: 12,
		Task: workexecution.Task{
			Actor:          workexecution.OperatorActor,
			Action:         workexecution.ActionUpdate,
			TargetID:       plan.BackingProject,
			Scope:          workexecution.Scope{ProjectID: plan.BackingProject, EnvironmentID: plan.Environment},
			AcceptedIntent: &intent,
			UpdatedAt:      at,
			Deadline:       at.Add(time.Hour),
		},
	}
	prepared, err := reopened.Confirm(approval, accepted, at)
	if err != nil {
		t.Fatal(err)
	}
	defer clear(prepared.Runtime)
	nativeApproval, err := plan.Reference()
	if err != nil || nativeApproval == approval || prepared.Approval != nativeApproval ||
		!bytes.Equal(prepared.Runtime, runtime) {
		t.Fatalf("confirm lost exact native plan and runtime authority: %v", err)
	}
	input.Work.Slot.MaximumRetainedWALBytes *= 2
	changed, err := PreparePostgresRuntimeChangeReview(input)
	if err != nil {
		t.Fatal(err)
	}
	defer changed.ClearRuntimeInputs()
	if _, err := changed.Confirm(approval, accepted, at); err == nil {
		t.Fatal("original operator approval authorized a different replication budget")
	}
}
