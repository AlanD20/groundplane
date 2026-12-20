package backingservices

import (
	"crypto/sha256"
	"net/netip"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/composerender"
	"github.com/AlanD20/groundplane/internal/controller/environmentfile"
	"github.com/AlanD20/groundplane/proto/agentpb"
	composetypes "github.com/compose-spec/compose-go/v2/types"
	"google.golang.org/protobuf/proto"
	"gopkg.in/yaml.v3"
)

func TestManagedPostgresRuntimeChangeSealsReviewedConfigOnExistingPrivateNetwork(t *testing.T) {
	draft, profile := managedRestorePreparationFixture(t)
	draft.Operation, draft.RecoveryPoint, draft.RestoreArtifact = backingchange.ChangeRuntime, "", nil
	if _, err := PrepareManagedPostgresInstanceRestore(ids.New(ids.KindPlan), draft, profile); err == nil {
		t.Fatal("instance restore accepted a planned runtime change")
	}
	spec := &profile.Topology.CandidateSpec
	spec.Resources.CPUs, spec.Resources.Mem = 1.75, "1536m"
	spec.Command = []string{"postgres", "-c", "max_connections=175"}
	profile.CandidateImage.SelectedTag = "16.13-alpine"
	spec.Image = profile.CandidateImage.SelectedReference()
	inputID := ids.New(ids.KindPlan)
	prepared, err := PrepareManagedPostgresRuntimeChange(inputID, draft, profile)
	if err != nil {
		t.Fatal(err)
	}
	authority := prepared.Authority
	runtime, err := executionplan.OpenManagedPostgresPreparation(
		prepared.Plan,
		authority,
		prepared.AuthorityInput,
		profile.HostID,
		prepared.RuntimeInput,
	)
	if err != nil {
		t.Fatal(err)
	}
	artifact := runtime.GetCompose()
	var compose struct {
		Services map[string]struct {
			CPUs     float64                                       `yaml:"cpus"`
			Memory   string                                        `yaml:"mem_limit"`
			Command  []string                                      `yaml:"command"`
			Restart  string                                        `yaml:"restart"`
			Ports    []yaml.Node                                   `yaml:"ports"`
			Networks map[string]*composetypes.ServiceNetworkConfig `yaml:"networks"`
		} `yaml:"services"`
		Networks composetypes.Networks `yaml:"networks"`
	}
	if err := yaml.Unmarshal(artifact.GetCanonicalYaml(), &compose); err != nil {
		t.Fatal(err)
	}
	upstream := managedBackingUpstreamName(profile.Topology.UpstreamNetworkID)
	candidate := compose.Services[authority.CandidateComposeName]
	endpoint := candidate.Networks[upstream]
	if runtime.GetImageReference() != profile.CandidateImage.SelectedReference() ||
		len(compose.Services) != 1 || len(compose.Networks) != 1 || !bool(compose.Networks[upstream].External) ||
		len(
			candidate.Networks,
		) != 1 || endpoint == nil || endpoint.Ipv4Address != profile.Topology.Candidate.UpstreamIP.String() ||
		candidate.CPUs != 1.75 || candidate.Memory != "1610612736" || !slices.Equal(candidate.Command, spec.Command) ||
		candidate.Restart != "no" || len(candidate.Ports) != 0 || !proto.Equal(runtime.GetFiles()[0], profile.CandidateEnvironment) ||
		authority.Proxy != profile.Proxy || authority.ConsumerNetwork.DockerID != profile.ConsumerDockerID ||
		authority.Transition.Before.Upstream != profile.Topology.Prior.UpstreamIP {
		t.Fatal("planned change lost approved runtime settings or touched stable serving topology")
	}
	different := profile
	different.Topology.CandidateSpec.Resources.CPUs = 0.75
	rerendered, err := PrepareManagedPostgresRuntimeChange(inputID, draft, different)
	if err != nil {
		t.Fatal(err)
	}
	if rerendered.Plan.CandidateInput == prepared.Plan.CandidateInput ||
		rerendered.AuthorityInput == prepared.AuthorityInput {
		t.Fatal("different CPU limit retained the old approval references")
	}
	if _, err := executionplan.OpenManagedPostgresPreparation(prepared.Plan, authority, prepared.AuthorityInput, profile.HostID, rerendered.RuntimeInput); err == nil {
		t.Fatal("old approval accepted changed candidate config")
	}
	different = profile
	different.CandidateImage.SelectedTag = "16.14-alpine"
	if _, err := PrepareManagedPostgresRuntimeChange(inputID, draft, different); err == nil {
		t.Fatal("runtime preparation accepted a different resolved image tag")
	}
	spec.MemoryBytes = 512 << 20
	if _, err := PrepareManagedPostgresRuntimeChange(inputID, draft, profile); err == nil {
		t.Fatal("runtime preparation accepted inconsistent reviewed memory limits")
	}
}

func TestManagedRestorePreparationSealsOnlyThePrivateCandidate(t *testing.T) {
	draft, profile := managedRestorePreparationFixture(t)
	inputID := ids.New(ids.KindPlan)
	prepared, err := PrepareManagedPostgresInstanceRestore(inputID, draft, profile)
	if err != nil {
		t.Fatal(err)
	}
	stable := prepared.Authority
	if stable.Proxy != profile.Proxy || stable.Transition.Before.Upstream != profile.Topology.Prior.UpstreamIP ||
		stable.Transition.Before.Generation != draft.EndpointEpoch ||
		stable.Transition.After.Upstream != profile.Topology.Candidate.UpstreamIP ||
		stable.Transition.After.Generation != draft.EndpointEpoch+1 {
		t.Fatalf("preparation changed original endpoint authority: %+v", stable)
	}
	runtime, err := executionplan.OpenManagedPostgresPreparation(
		prepared.Plan,
		stable,
		prepared.AuthorityInput,
		profile.HostID,
		prepared.RuntimeInput,
	)
	if err != nil {
		t.Fatal(err)
	}
	artifact := runtime.GetCompose()
	service := artifact.GetServices()[0]
	network, err := networkname.New(profile.Topology.UpstreamNetworkID)
	if err != nil {
		t.Fatal(err)
	}
	consumer, err := networkname.New(profile.Topology.ConsumerZone.ID)
	if err != nil {
		t.Fatal(err)
	}
	var compose struct {
		Services composetypes.Services `yaml:"services"`
		Networks composetypes.Networks `yaml:"networks"`
		Configs  composetypes.Configs  `yaml:"configs"`
	}
	if err := yaml.Unmarshal(artifact.GetCanonicalYaml(), &compose); err != nil {
		t.Fatal(err)
	}
	alias := managedBackingUpstreamName(profile.Topology.UpstreamNetworkID)
	private := compose.Networks[alias]
	candidate := compose.Services[service.GetComposeName()]
	endpoint := candidate.Networks[alias]
	if len(artifact.GetServices()) != 1 || service.GetServiceId() != profile.Topology.Candidate.ID ||
		len(
			artifact.GetNetworks(),
		) != 0 || len(compose.Services) != 1 || len(compose.Networks) != 1 || len(compose.Configs) != 0 ||
		private.Name != network || !bool(private.External) || len(candidate.Networks) != 1 ||
		endpoint == nil || len(endpoint.Aliases) != 0 || endpoint.Ipv4Address != profile.Topology.Candidate.UpstreamIP.String() ||
		len(artifact.GetVolumes()) != 1 || artifact.GetVolumes()[0].GetVolumeId() != draft.CandidateVolume ||
		!proto.Equal(runtime.GetFiles()[0], profile.CandidateEnvironment) {
		t.Fatalf("sealed runtime includes a shared effect or lost its isolated authority: %+v", artifact.GetServices())
	}
	if _, err := executionplan.OpenBackingInstanceRuntime(prepared.RuntimeInput, prepared.Plan); err == nil {
		t.Fatal("Managed candidate was opened by the existing Direct runtime codec")
	}
	tampered := stable
	tampered.Proxy.ContainerID = strings.Repeat("6", 64)
	if _, err := executionplan.OpenManagedPostgresPreparation(prepared.Plan, tampered, prepared.AuthorityInput, profile.HostID, prepared.RuntimeInput); err == nil {
		t.Fatal("different proxy was accepted under the original review reference")
	}
	authorityDraft := stable
	authorityDraft.Plan, authorityDraft.CandidateInput = workexecution.Input{}, workexecution.Input{}
	for _, trial := range []struct {
		name   string
		mutate func(map[string]any, map[string]any)
	}{
		{"published TCP port", func(_ map[string]any, workload map[string]any) { workload["ports"] = []string{"5432:5432"} }},
		{"auto-restart", func(_ map[string]any, workload map[string]any) { workload["restart"] = "always" }},
		{"proxy configs", func(document, _ map[string]any) { document["configs"] = map[string]any{"proxy": map[string]any{}} }},
		{"data directory rebound to predecessor", func(document, _ map[string]any) {
			volume := document["volumes"].(map[string]any)[artifact.GetVolumes()[0].GetComposeName()].(map[string]any)
			volume["driver_opts"].(map[string]any)["device"] = artifact.GetAuthorizedVolumeDir() + "/" + profile.Topology.PriorVolume.Key
		}},
		{"unreviewed bind mount", func(_ map[string]any, workload map[string]any) {
			workload["volumes"] = append(workload["volumes"].([]any), map[string]any{"type": "bind", "source": "/tmp", "target": "/extra"})
		}},
		{"external consumer network", func(document, workload map[string]any) {
			document["networks"] = map[string]any{"data": map[string]any{"name": consumer, "external": true}}
			workload["networks"] = map[string]any{"data": map[string]any{"ipv4_address": stable.Transition.After.Upstream.String()}}
		}},
		{"stable alias", func(_ map[string]any, workload map[string]any) {
			for _, attachment := range workload["networks"].(map[string]any) {
				attachment.(map[string]any)["aliases"] = []string{backingendpoint.New(draft.Service)}
			}
		}},
		{"different candidate address", func(_ map[string]any, workload map[string]any) {
			for _, attachment := range workload["networks"].(map[string]any) {
				attachment.(map[string]any)["ipv4_address"] = "10.92.3.8"
			}
		}},
	} {
		t.Run(trial.name, func(t *testing.T) {
			changed := proto.CloneOf(runtime)
			var document map[string]any
			if err := yaml.Unmarshal(changed.Compose.CanonicalYaml, &document); err != nil {
				t.Fatal(err)
			}
			workload := document["services"].(map[string]any)[service.GetComposeName()].(map[string]any)
			trial.mutate(document, workload)
			raw, err := yaml.Marshal(document)
			if err != nil {
				t.Fatal(err)
			}
			digest := sha256.Sum256(raw)
			changed.Compose.CanonicalYaml, changed.Compose.YamlSha256 = raw, digest[:]
			if _, err := executionplan.CaptureManagedPostgresPreparation(inputID, draft, authorityDraft, changed); err == nil {
				t.Fatal("unsafe candidate passed initial review even with a recomputed Compose digest")
			}
		})
	}
}

func TestManagedRestoreAssignmentReopensItsPrivateCandidate(t *testing.T) {
	draft, profile := managedRestorePreparationFixture(t)
	_, installed, _ := managedPostgresInstalledFixture(t, draft, profile)
	draft.PriorRuntime = installed.InstalledBy.Result
	profile.Proxy = installed.Topology.Proxy
	object := newInstanceRestoreReviewFixture(t, "postgres").selection.Artifact
	object.BackingProjectId, object.EnvironmentId, object.BackingServiceId = draft.BackingProject, draft.Environment, draft.Service
	object.PointId = draft.RecoveryPoint
	object.Object.ObjectKey = "backup/" + draft.Environment + "/" + object.SourceId + "/" + draft.RecoveryPoint + "/artifact.bin"
	archive, archiveReference, err := executionplan.CaptureBackupInstanceRestoreArtifact(
		draft.RestoreArtifact.ID,
		object,
	)
	if err != nil {
		t.Fatal(err)
	}
	draft.RestoreArtifact = &archiveReference
	prepared, err := PrepareManagedPostgresInstanceRestore(ids.New(ids.KindPlan), draft, profile)
	if err != nil {
		t.Fatal(err)
	}
	plan, reference, err := executionplan.CaptureBackingChangePlan(prepared.Plan)
	if err != nil {
		t.Fatal(err)
	}
	cutover, err := prepared.Plan.NewCutover(reference)
	if err != nil {
		t.Fatal(err)
	}
	progress, err := executionplan.CaptureBackingChangeProgress(prepared.Plan, cutover, 0)
	if err != nil {
		t.Fatal(err)
	}
	endpoint, endpointReference, err := executionplan.CaptureManagedEndpointAuthority(prepared.Plan, prepared.Authority)
	if err != nil {
		t.Fatal(err)
	}
	prior, err := executionplan.CaptureManagedPostgresPredecessor(prepared.Plan, prepared.Authority, installed.Topology)
	if err != nil {
		t.Fatal(err)
	}
	assigned := time.Now().UTC()
	identity := workexecution.Identity{
		Executor:   workexecution.Agent,
		HostID:     profile.HostID,
		AgentID:    ids.New(ids.KindAgent),
		Generation: 1,
	}
	attempt, err := workexecution.EncodeAgentAttempt(
		workexecution.Attempt{ID: ids.New(ids.KindAttempt), TaskID: ids.New(ids.KindTask),
			WorkItemID: ids.New(
				ids.KindWorkItem,
			), Number: 1, Executor: identity, Direction: workexecution.Forward, Input: reference,
			AssignedAt: assigned, Deadline: assigned.Add(time.Hour)},
	)
	if err != nil {
		t.Fatal(err)
	}
	message := &agentpb.BackingChangeAssignment{
		Attempt:                  attempt,
		Plan:                     plan,
		RestoreArtifact:          archive,
		PriorRuntimeInput:        prior,
		RuntimeInput:             prepared.RuntimeInput,
		CutoverProgress:          progress,
		ManagedEndpointAuthority: endpoint,
		ManagedEndpointInput:     endpointReference,
	}
	opened, err := executionplan.OpenBackingChangeAssignment(message, identity)
	if err != nil {
		t.Fatal(err)
	}
	if opened.ManagedEndpoint == nil || *opened.ManagedEndpoint != prepared.Authority ||
		opened.ManagedEndpointInput != prepared.AuthorityInput ||
		opened.Runtime.GetCompose().GetServices()[0].GetServiceId() != prepared.Authority.CandidateServiceID ||
		opened.Prior != nil ||
		opened.ManagedPredecessor == nil ||
		opened.ManagedPredecessor.Primary != installed.Topology.Primary ||
		opened.ManagedPredecessor.PrimaryStorage != installed.Topology.PrimaryStorage {
		t.Fatal("Managed assignment lost its reviewed endpoint or exact original primary")
	}
	for _, tamper := range []func(*agentpb.BackingChangeAssignment){
		func(message *agentpb.BackingChangeAssignment) { message.ManagedEndpointInput.Sha256[0] ^= 1 },
		func(message *agentpb.BackingChangeAssignment) { message.RuntimeInput[0] ^= 1 },
		func(message *agentpb.BackingChangeAssignment) { message.PriorRuntimeInput = nil },
		func(message *agentpb.BackingChangeAssignment) {
			message.PriorRuntimeInput = []byte("foreign Direct input")
		},
	} {
		changed := proto.CloneOf(message)
		tamper(changed)
		if _, err := executionplan.OpenBackingChangeAssignment(changed, identity); err == nil {
			t.Fatal("Managed assignment accepted changed execution authority")
		}
	}
}

func managedRestorePreparationFixture(t *testing.T) (backingchange.Plan, ManagedPostgresRestoreProfile) {
	t.Helper()
	topology := managedTopologyFixture(t, "postgres")
	var err error
	topology.Environment.VolumeDir, err = environmentpath.Derive(
		environmentpath.DefaultVolumeRoot,
		environmentpath.Scope{
			ProjectKind: environmentpath.ProjectKindBacking, ProjectID: topology.Environment.ProjectID, EnvironmentID: topology.Environment.ID},
	)
	if err != nil {
		t.Fatal(err)
	}
	name := "gp-db-instance-" + strings.ToLower(topology.Candidate.ID)
	proxyName := "gp-db-proxy-" + strings.ToLower(topology.ProxyID)
	artifactID := ids.New(ids.KindConfig)
	fileDigest := sha256.Sum256([]byte("exact candidate config"))
	profile := ManagedPostgresRestoreProfile{
		Topology:            topology,
		HostID:              ids.New(ids.KindHost),
		CandidateArtifactID: artifactID,
		CandidateGeneration: 3,
		ConsumerDockerID:    strings.Repeat("5", 64),
		ConsumerEndpointID:  strings.Repeat("7", 64),
		ConsumerIP:          netip.MustParseAddr("10.92.2.3"),
		UpstreamDockerID:    strings.Repeat("6", 64),
		Proxy: backingchange.ManagedEndpointProxy{ServiceID: topology.ProxyID, ContainerID: strings.Repeat("4", 64),
			ImageID: topology.ProxyImageID, StartedAt: time.Now().UTC(), ComposeName: proxyName, AppliedPlanID: ids.New(ids.KindPlan), RenderGeneration: 1},
		CandidateImage: composerender.BackingRuntimeImage{
			ServiceID:    topology.Candidate.ID,
			Repository:   "docker.io/library/postgres",
			SelectedTag:  "16-alpine",
			IndexDigest:  strings.Repeat("9", 64),
			ChildDigest:  strings.Repeat("8", 64),
			ConfigDigest: strings.TrimPrefix(topology.CandidateImageID, "sha256:"),
			Architecture: "amd64",
		},
		CandidateEnvironment: &agentpb.MaterializeFile{
			ArtifactId:        artifactID,
			MaterializationId: ids.New(ids.KindConfig),
			EnvironmentId:     topology.Environment.ID,
			ServiceId:         topology.Candidate.ID,
			ServiceName:       name,
			Destination: environmentfile.ServiceEnvFileName(
				topology.Environment.ID,
				name,
			),
			Sha256:     fileDigest[:],
			Length:     22,
			Mode:       0o600,
			OutputKind: agentpb.MaterializationOutputKind_MATERIALIZATION_OUTPUT_KIND_GENERATED_ENV,
		},
	}
	input := func(value string) *workexecution.Input {
		return &workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat(value, 64)}
	}
	plan := backingchange.Plan{
		ID:             ids.New(ids.KindPlan),
		BackingProject: topology.Environment.ProjectID,
		Environment:    topology.Environment.ID,
		Service:        topology.ServiceID,
		Operation:      backingchange.RestoreInstance,
		Mode:           backingchange.Managed,
		RecoveryPoint: ids.New(
			ids.KindRecoveryPoint,
		),
		RestoreArtifact: input("1"),
		PriorRuntime:    input("2"),
		PriorVolume:     topology.PriorVolume.ID,
		CandidateVolume: topology.Candidate.VolumeID,
		Consumers:       *input("3"),
		EndpointEpoch:   topology.ProxyGeneration,
	}
	return plan, profile
}
