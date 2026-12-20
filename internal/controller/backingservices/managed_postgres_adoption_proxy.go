package backingservices

import (
	"cmp"
	"crypto/sha256"
	"slices"
	"strconv"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/serviceproxy"
	"github.com/AlanD20/groundplane/internal/controller/composeidentity"
	"github.com/AlanD20/groundplane/internal/controller/composerender"
	"github.com/AlanD20/groundplane/proto/agentpb"
	composetypes "github.com/compose-spec/compose-go/v2/types"
)

func compileManagedPostgresAdoptionProxy(
	plan executionplan.ManagedPostgresAdoptionPlan,
	runtime executionplan.ManagedPostgresAdoptionRuntime,
	prior backingchange.DirectPredecessor,
	manifest []byte,
	consumerName string,
) (*agentpb.ComposeArtifact, error) {
	source, err := serviceproxy.PrepareRuntimeSource(serviceproxy.Envoy, manifest)
	if err != nil {
		return nil, err
	}
	networks, err := managedPostgresAdoptionNetworks(plan, consumerName, true)
	if err != nil {
		return nil, err
	}
	upstreamName := managedBackingUpstreamName(plan.UpstreamNetworkID)
	proxy := composetypes.ServiceConfig{
		Name: runtime.ProxyName, Image: plan.ProxyImageID, PullPolicy: "never", Restart: "no",
		Command: composetypes.ShellCommand{"sh", "-ec", source.Startup},
		Expose:  composetypes.StringOrNumberList{strconv.FormatUint(uint64(backingchange.ManagedPostgresPort), 10)},
		Networks: map[string]*composetypes.ServiceNetworkConfig{
			consumerName: {
				Aliases:     []string{plan.Preflight.StableAlias},
				Ipv4Address: plan.Preflight.ConsumerIP.String(),
			},
			upstreamName: {Ipv4Address: plan.ProxyUpstreamIP.String()},
		},
		Configs: []composetypes.ServiceConfigObjConfig{{Source: runtime.ProxyName, Target: source.Path}},
	}
	project := &composetypes.Project{
		Services: composetypes.Services{runtime.ProxyName: proxy},
		Networks: networks,
		Configs:  composetypes.Configs{runtime.ProxyName: {Content: string(source.Content)}},
	}
	external := []composeidentity.Resource{{Name: consumerName, ID: prior.ConsumerNetworkID},
		{Name: upstreamName, ID: plan.UpstreamNetworkID}}
	slices.SortFunc(
		external,
		func(left, right composeidentity.Resource) int { return cmp.Compare(left.Name, right.Name) },
	)
	artifact, err := composerender.RenderCompose(composerender.ComposeRenderInput{
		Project: project, ArtifactID: runtime.ProxyArtifactID, PlanID: plan.Review.ID, RenderGeneration: runtime.RenderGeneration,
		ProjectOwnerKind: composerender.ComposeProjectOwnerBacking, ProjectID: prior.Target.ProjectID,
		EnvironmentID: prior.Target.EnvironmentID, AuthorizedVolumeDir: prior.AuthorizedVolumeDirectory,
		Identities: composeidentity.Snapshot{
			Services: []composeidentity.Resource{{Name: runtime.ProxyName, ID: runtime.ProxyServiceID}},
		},
		ExternalNetworks: external,
	})
	if err != nil {
		return nil, err
	}
	metadata, digest := artifact.Services[0], sha256.Sum256(manifest)
	metadata.Role = agentpb.ComposeServiceRole_COMPOSE_SERVICE_ROLE_STABLE_PROXY
	metadata.ProxyImplementation = agentpb.ServiceProxyImplementation_SERVICE_PROXY_IMPLEMENTATION_ENVOY
	metadata.ProxyConfigJson, metadata.ProxyConfigSha256 = manifest, digest[:]
	if err := executionplan.ValidateCapturedArtifact(plan.Review.ID, runtime.RenderGeneration, artifact); err != nil {
		return nil, err
	}
	return artifact, nil
}

func managedPostgresAdoptionNetworks(
	plan executionplan.ManagedPostgresAdoptionPlan,
	consumerName string,
	includeConsumer bool,
) (composetypes.Networks, error) {
	upstreamName := managedBackingUpstreamName(plan.UpstreamNetworkID)
	upstreamDocker, err := networkname.New(plan.UpstreamNetworkID)
	if err != nil {
		return nil, err
	}
	networks := composetypes.Networks{upstreamName: {Name: upstreamDocker, External: true}}
	if includeConsumer {
		consumerDocker, err := networkname.New(plan.Preflight.ConsumerNetworkID)
		if err != nil {
			return nil, err
		}
		networks[consumerName] = composetypes.NetworkConfig{Name: consumerDocker, External: true}
	}
	return networks, nil
}
