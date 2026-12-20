package backingservices

import (
	"crypto/sha256"
	"net/netip"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/adapters"
	"github.com/AlanD20/groundplane/internal/adapters/mysql"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/serviceproxy"
	"github.com/AlanD20/groundplane/internal/controller/composerender"
	"github.com/AlanD20/groundplane/internal/controller/environmentfile"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"github.com/compose-spec/compose-go/v2/loader"
	composetypes "github.com/compose-spec/compose-go/v2/types"
)

// QA BAK-23/24. Exercise through the owned artifact renderer because a safe
// projection must keep the original consumer network and separate storage
// after serialization. The live cutover and data fence are separate checks.
func TestManagedBackingTopologyIsolatesCandidateAndPreservesEndpoint(t *testing.T) {
	for _, engine := range []string{"postgres", "mysql"} {
		t.Run(engine, func(t *testing.T) {
			input := managedTopologyFixture(t, engine)
			prior, err := RenderManagedBackingTopology(input)
			if err != nil {
				t.Fatal(err)
			}
			input.ProxyTargetRuntimeID = input.Candidate.ID
			input.ProxyGeneration++
			candidate, err := RenderManagedBackingTopology(input)
			if err != nil {
				t.Fatal(err)
			}
			priorRoute, err := serviceproxy.Read(serviceproxy.Envoy, prior.ProxyManifest)
			if err != nil {
				t.Fatal(err)
			}
			candidateRoute, err := serviceproxy.Read(serviceproxy.Envoy, candidate.ProxyManifest)
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(priorRoute.Upstreams, []string{input.Prior.UpstreamIP.String()}) ||
				!slices.Equal(candidateRoute.Upstreams, []string{input.Candidate.UpstreamIP.String()}) ||
				candidateRoute.ReleaseID != input.Candidate.ReleaseID || len(candidateRoute.Ports) != 1 ||
				!slices.Equal(
					priorRoute.Ports,
					candidateRoute.Ports,
				) || candidateRoute.Ports[0].Protocol != serviceproxy.TCP ||
				candidateRoute.Generation != priorRoute.Generation+1 {
				t.Fatalf(
					"endpoint did not switch exactly one stable listener from prior to candidate: %v → %v",
					priorRoute,
					candidateRoute,
				)
			}
			planID := ids.New(ids.KindPlan)
			artifact, err := composerender.RenderCompose(composerender.ComposeRenderInput{
				Project: candidate.Project, ArtifactID: ids.New(ids.KindConfig), PlanID: planID,
				ProjectOwnerKind: composerender.ComposeProjectOwnerBacking, ProjectID: input.Environment.ProjectID,
				EnvironmentID: input.Environment.ID, RenderGeneration: input.ProxyGeneration,
				AuthorizedVolumeDir: input.Environment.VolumeDir, Identities: candidate.Identities,
				ExternalNetworks: candidate.ExternalNetworks,
			})
			if err != nil {
				t.Fatal(err)
			}
			if err := executionplan.ValidateCapturedArtifact(planID, input.ProxyGeneration, artifact); err != nil {
				t.Fatal(err)
			}
			if engine == "postgres" {
				index := slices.IndexFunc(artifact.Services, func(service *agentpb.ComposeService) bool {
					return service.ServiceId == input.Candidate.ID
				})
				if index < 0 {
					t.Fatal("PostgreSQL candidate is missing from owned artifact")
				}
				socket, err := postgres16protocol.SelectSocketVolume(artifact, artifact.Services[index])
				if err != nil || socket == nil || socket.ServiceID != input.Candidate.ID {
					t.Fatalf("PostgreSQL candidate did not receive its own private socket volume: %v", err)
				}
			}
			content := []byte("TEST_SETTING=reviewed\n")
			fileDigest := sha256.Sum256(content)
			file := &agentpb.MaterializeFile{
				ArtifactId: artifact.ArtifactId, MaterializationId: ids.New(ids.KindConfig), EnvironmentId: input.Environment.ID,
				ServiceId: input.Candidate.ID, ServiceName: candidate.CandidateName, Destination: candidate.CandidateEnvironmentFile,
				Sha256: fileDigest[:], Length: uint64(len(content)), Mode: 0o600,
				OutputKind: agentpb.MaterializationOutputKind_MATERIALIZATION_OUTPUT_KIND_GENERATED_ENV,
			}
			if err := executionplan.ValidateCapturedMaterializations(input.ProxyGeneration, artifact, []*agentpb.MaterializeFile{file}); err != nil {
				t.Fatal(err)
			}
			parsed, err := loader.LoadWithContext(t.Context(), composetypes.ConfigDetails{
				WorkingDir:  input.Environment.VolumeDir,
				ConfigFiles: []composetypes.ConfigFile{{Filename: "compose.yaml", Content: artifact.CanonicalYaml}},
			}, func(options *loader.Options) {
				options.SkipResolveEnvironment = true
				options.SkipInterpolation = true
			})
			if err != nil {
				t.Fatal(err)
			}
			database, proxy := parsed.Services[candidate.CandidateName], parsed.Services[candidate.ProxyName]
			upstreamName := candidate.Identities.Networks[0].Name
			consumerName, err := networkname.New(input.ConsumerZone.ID)
			if err != nil {
				t.Fatal(err)
			}
			databaseUpstream, proxyConsumer := database.Networks[upstreamName], proxy.Networks[input.ConsumerZone.Name]
			if len(database.Networks) != 1 || databaseUpstream == nil ||
				databaseUpstream.Ipv4Address != input.Candidate.UpstreamIP.String() ||
				len(proxy.Networks) != 2 ||
				proxyConsumer == nil ||
				!slices.Equal(proxyConsumer.Aliases, []string{backingendpoint.New(input.ServiceID)}) ||
				!bool(parsed.Networks[input.ConsumerZone.Name].External) ||
				parsed.Networks[input.ConsumerZone.Name].Name != consumerName ||
				!parsed.Networks[upstreamName].Internal ||
				len(database.Ports) != 0 ||
				len(proxy.Ports) != 0 {
				t.Fatal("rendered database is not isolated behind the private proxy on the existing consumer network")
			}
			if len(artifact.Volumes) != 1 || artifact.Volumes[0].VolumeId != input.Candidate.VolumeID ||
				parsed.Volumes[artifact.Volumes[0].ComposeName].DriverOpts["device"] == filepath.Join(
					input.Environment.VolumeDir,
					input.PriorVolume.Key,
				) ||
				len(
					database.EnvFiles,
				) != 1 || database.EnvFiles[0].Path != filepath.Join(input.Environment.VolumeDir, candidate.CandidateEnvironmentFile) ||
				candidate.CandidateEnvironmentFile == environmentfile.EnvFileName(input.Environment.ID) ||
				len(proxy.Volumes) != 0 {
				t.Fatal("candidate settings or data volume is shared with the prior runtime or proxy")
			}
		})
	}
}

// QA BAK-23/24. An incorrect plan must never route to an unknown runtime,
// reserve a colliding network address, or share the old writable storage.
func TestManagedBackingTopologyRejectsUnsafeAuthority(t *testing.T) {
	for _, test := range []struct {
		name   string
		mutate func(*ManagedBackingTopologyInput)
	}{
		{"same volume identity", func(input *ManagedBackingTopologyInput) { input.PriorVolume.ID = input.Candidate.VolumeID }},
		{"same volume mount directory", func(input *ManagedBackingTopologyInput) {
			input.PriorVolume.Key = managedBackingVolumeKey(input.Candidate.VolumeID)
		}},
		{"prior and candidate share an upstream IP", func(input *ManagedBackingTopologyInput) { input.Prior.UpstreamIP = input.Candidate.UpstreamIP }},
		{"unknown route target", func(input *ManagedBackingTopologyInput) { input.ProxyTargetRuntimeID = ids.New(ids.KindService) }},
		{"reserved bridge address", func(input *ManagedBackingTopologyInput) {
			input.Candidate.UpstreamIP = input.UpstreamSubnet.Addr().Next()
		}},
		{"overlapping consumer network", func(input *ManagedBackingTopologyInput) { input.ConsumerZone.Subnet = input.UpstreamSubnet.String() }},
	} {
		t.Run(test.name, func(t *testing.T) {
			input := managedTopologyFixture(t, "mysql")
			test.mutate(&input)
			if rendered, err := RenderManagedBackingTopology(input); err == nil || rendered.Project != nil {
				t.Fatalf("invalid topology returned a usable projection: %v", err)
			}
		})
	}
}

// QA BAK-22. Losing the container does not transfer its retained storage to
// the replacement. The selected candidate still uses its own volume.
func TestManagedBackingTopologyCanTargetReplacementWhenPriorIsMissing(t *testing.T) {
	input := managedTopologyFixture(t, "postgres")
	input.Prior = nil
	input.ProxyTargetRuntimeID = input.Candidate.ID
	topology, err := RenderManagedBackingTopology(input)
	if err != nil {
		t.Fatal(err)
	}
	if len(topology.Identities.Volumes) != 1 || topology.Identities.Volumes[0].ID != input.Candidate.VolumeID {
		t.Fatal("replacement attached the retained volume of the missing primary")
	}
}

func managedTopologyFixture(t *testing.T, engine string) ManagedBackingTopologyInput {
	t.Helper()
	registerAdapters()
	if _, registered := adapters.Get("mysql"); !registered {
		mysql.Register()
	}
	version, toolsImage := "8.4", ""
	if engine == "postgres" {
		version = "16"
		toolsImage = "ghcr.io/aland20/groundplane-postgres-tools@sha256:" + strings.Repeat("a", 64)
	}
	spec, err := adapters.BackingCreationSpec(engine, version, "")
	if err != nil {
		t.Fatal(err)
	}
	project := ids.New(ids.KindProject)
	environment := ids.New(ids.KindEnvironment)
	prior := ManagedBackingRuntimeIdentity{
		ID: ids.New(ids.KindService), ReleaseID: ids.New(ids.KindDeployment), VolumeID: ids.New(ids.KindVolume),
		UpstreamIP: netip.MustParseAddr("10.92.3.2"),
	}
	return ManagedBackingTopologyInput{
		ServiceID: ids.New(ids.KindService), Adapter: engine, Version: version, CandidateSpec: spec,
		Environment: hierarchy.EnvironmentRecord{
			ID:        environment,
			ProjectID: project,
			VolumeDir: filepath.Join("/var/lib/groundplane/vol/backing", project, environment),
		},
		ConsumerZone: core.Zone{
			ID:        ids.New(ids.KindNetwork),
			Name:      "data",
			Subnet:    "10.92.2.0/28",
			OwnerKind: core.ZoneOwnerBackingProject,
			OwnerID:   project,
		},
		Candidate: ManagedBackingRuntimeIdentity{
			ID: ids.New(ids.KindService), ReleaseID: ids.New(ids.KindDeployment), VolumeID: ids.New(ids.KindVolume),
			UpstreamIP: netip.MustParseAddr("10.92.3.3"),
		},
		CandidateImageID: "sha256:" + strings.Repeat("b", 64), PostgresToolsImage: toolsImage,
		Prior: &prior, PriorVolume: core.Volume{ID: prior.VolumeID, Key: "data"},
		ProxyID: ids.New(ids.KindService), ProxyImageID: "sha256:" + strings.Repeat("c", 64),
		UpstreamNetworkID: ids.New(ids.KindNetwork), UpstreamSubnet: netip.MustParsePrefix("10.92.3.0/28"),
		ProxyUpstreamIP: netip.MustParseAddr("10.92.3.4"), ProxyGeneration: 1, ProxyTargetRuntimeID: prior.ID,
	}
}
