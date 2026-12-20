package backingservices

import (
	"net/netip"
	"slices"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/backingprovision"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/composeidentity"
	"github.com/AlanD20/groundplane/internal/controller/composerender"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	composetypes "github.com/compose-spec/compose-go/v2/types"
	"google.golang.org/protobuf/proto"
)

type ManagedPostgresProvisionCapture struct {
	PlanID       string
	WorkItemID   string
	Placement    workexecution.Placement
	VolumeRoot   string
	Topology     ManagedBackingTopologyInput
	SpareIP      netip.Addr
	Environment  *agentpb.MaterializeFile
	Architecture string
	Variant      string
}

type ManagedPostgresProvisionPlan struct {
	Basis     backingprovision.ManagedPostgresProvision
	Wire      []byte
	Reference workexecution.Input
}

// CompileManagedPostgresProvision compiles a fresh PostgreSQL 16 primary and
// its private stable endpoint from already reserved ownership and placement.
// The caller obtains the initial native claims before dispatch. The compiler
// does not allocate addresses, fetch images, or activate services.
func CompileManagedPostgresProvision(capture ManagedPostgresProvisionCapture) (ManagedPostgresProvisionPlan, error) {
	var zero ManagedPostgresProvisionPlan
	intent := capture.Topology
	environment := intent.Environment
	if intent.Adapter != "postgres" || intent.Version != "16" || intent.Prior != nil ||
		intent.PriorVolume != (core.Volume{}) ||
		intent.ProxyGeneration != 1 ||
		intent.ProxyTargetRuntimeID != intent.Candidate.ID ||
		capture.Environment == nil ||
		(capture.Architecture != "amd64" || capture.Variant != "") &&
			(capture.Architecture != "arm64" || capture.Variant != "" && capture.Variant != "v8") ||
		environment.ProvisioningState != hierarchy.EnvironmentProvisioningProvisioning ||
		capture.Placement.Executor != workexecution.Agent ||
		capture.Placement.Validate() != nil {
		return zero, errs.New(
			errs.KindValidationFailed,
			"Managed PostgreSQL requires fresh native backing creation placement",
		)
	}
	rendered, err := RenderManagedBackingTopology(intent)
	if err != nil {
		return zero, err
	}
	consumerSubnet, err := netip.ParsePrefix(intent.ConsumerZone.Subnet)
	if err != nil {
		return zero, errs.New(errs.KindValidationFailed, "Managed PostgreSQL requires an allocated consumer subnet")
	}
	project := rendered.Project
	upstreamName := managedBackingUpstreamName(intent.UpstreamNetworkID)
	upstream := project.Networks[upstreamName]
	upstream.Driver = "bridge"
	project.Networks[upstreamName] = upstream
	project.Networks[intent.ConsumerZone.Name] = composetypes.NetworkConfig{
		Internal: intent.ConsumerZone.Internal, Driver: "bridge",
		Ipam: composetypes.IPAMConfig{Config: []*composetypes.IPAMPool{{
			Subnet: consumerSubnet.String(), Gateway: consumerSubnet.Addr().Next().String(),
		}}},
	}
	rendered.Identities.Networks = append(rendered.Identities.Networks,
		composeidentity.Resource{ID: intent.ConsumerZone.ID, Name: intent.ConsumerZone.Name})
	slices.SortFunc(rendered.Identities.Networks, func(a, b composeidentity.Resource) int {
		return strings.Compare(a.Name, b.Name)
	})
	primary := project.Services[rendered.CandidateName]
	proxy := project.Services[rendered.ProxyName]
	primary.PullPolicy, proxy.PullPolicy = "never", "never"
	primary.Restart = "unless-stopped"
	primary.Volumes[0].Volume = &composetypes.ServiceVolumeVolume{NoCopy: true}
	project.Services[rendered.CandidateName], project.Services[rendered.ProxyName] = primary, proxy

	artifact, err := composerender.RenderCompose(composerender.ComposeRenderInput{
		Project: project, ArtifactID: capture.Environment.GetArtifactId(), PlanID: capture.PlanID,
		ProjectOwnerKind: composerender.ComposeProjectOwnerBacking, ProjectID: environment.ProjectID,
		EnvironmentID: environment.ID, RenderGeneration: 1, AuthorizedVolumeDir: environment.VolumeDir,
		Identities: rendered.Identities,
	})
	if err != nil {
		return zero, err
	}
	for _, workload := range artifact.Services {
		if workload.ServiceId == intent.Candidate.ID {
			workload.ImageOs, workload.ImageArchitecture, workload.ImageVariant = "linux", capture.Architecture, capture.Variant
		}
	}
	marshal := proto.MarshalOptions{Deterministic: true}
	compose, err := marshal.Marshal(artifact)
	if err != nil {
		return zero, errs.Wrap(errs.KindInternal, err)
	}
	file, err := marshal.Marshal(capture.Environment)
	if err != nil {
		return zero, errs.Wrap(errs.KindInternal, err)
	}
	input := backingprovision.ManagedPostgresProvision{
		PlanID: capture.PlanID, TaskID: environment.CreateTaskID, WorkItemID: capture.WorkItemID, Placement: capture.Placement,
		ProjectID: environment.ProjectID, EnvironmentID: environment.ID, ServiceID: intent.ServiceID,
		PrimaryID: intent.Candidate.ID, PrimaryImageID: intent.CandidateImageID, ProxyID: intent.ProxyID, ProxyImageID: intent.ProxyImageID,
		VolumeRoot: capture.VolumeRoot, DataVolumeID: intent.Candidate.VolumeID, ConsumerID: intent.ConsumerZone.ID,
		ConsumerSubnet: consumerSubnet, ConsumerInternal: intent.ConsumerZone.Internal, UpstreamID: intent.UpstreamNetworkID,
		UpstreamSubnet: intent.UpstreamSubnet, ProxyIP: intent.ProxyUpstreamIP, SpareIP: capture.SpareIP,
		Route: backingendpoint.ManagedRoute{
			ReleaseID:  intent.Candidate.ReleaseID,
			Generation: 1,
			Upstream:   intent.Candidate.UpstreamIP,
		},
		Compose: compose, Environment: file,
	}
	wire, reference, err := backingprovision.CaptureManagedPostgresProvision(input)
	if err != nil {
		return zero, err
	}
	return ManagedPostgresProvisionPlan{Basis: input, Wire: wire, Reference: reference}, nil
}
