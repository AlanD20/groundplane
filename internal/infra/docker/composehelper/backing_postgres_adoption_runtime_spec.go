package composehelper

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"path/filepath"
	"slices"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
	"gopkg.in/yaml.v3"
)

type adoptionRuntime struct {
	agentCommands          runner.Runner
	input                  ManagedPostgresAdoptionRuntimeInput
	incumbent              managedAdoptionIncumbent
	approved               executionplan.ManagedPostgresAdoptionRuntime
	primary, proxy         *agentpb.ComposeArtifact
	primaryHash, proxyHash [sha256.Size]byte
	primarySpec            dormantPostgresSpec
	consumer               string
	upstream               ensuredNetwork
	upstreamID             string
	primaryID, proxyID     string
	primaryBoot, proxyBoot time.Time
}

func openAdoptionRuntime(
	ctx context.Context,
	commands runner.Runner,
	input ManagedPostgresAdoptionRuntimeInput,
) (*adoptionRuntime, error) {
	bound, err := openManagedAdoptionIncumbent(ctx, commands, input.Custody)
	if err != nil {
		return nil, err
	}
	return openReviewedAdoptionRuntime(ctx, commands, input, bound)
}

func openReviewedAdoptionRuntime(ctx context.Context, commands runner.Runner, input ManagedPostgresAdoptionRuntimeInput,
	bound managedAdoptionIncumbent,
) (*adoptionRuntime, error) {
	var err error
	runtime := &adoptionRuntime{input: input, incumbent: bound}
	success := false
	defer func() {
		if !success {
			runtime.clear()
		}
	}()
	selected := bound.plan.Preflight
	if err := executionplan.ValidateManagedPostgresAdoptionRuntimeArtifacts(executionplan.ManagedPostgresAdoptionAssignment{
		Attempt: bound.input.Attempt, Plan: bound.plan, Approved: input.Custody.Approved,
		Primary: input.PrimaryReference, Proxy: input.ProxyReference, IncumbentArtifact: input.Custody.IncumbentArtifact,
		PrimaryArtifact: input.PrimaryArtifact, ProxyArtifact: input.ProxyArtifact,
		OwnerHeadRevision: input.OwnerHeadRevision,
	}, input.Custody.VolumeRoot); err != nil {
		return nil, err
	}
	runtime.approved, _, err = bound.plan.Runtime(input.Custody.VolumeRoot)
	if err != nil {
		return nil, err
	}
	runtime.consumer, err = networkname.New(selected.ConsumerNetworkID)
	if err != nil {
		return nil, err
	}
	upstream, err := networkname.New(bound.plan.UpstreamNetworkID)
	if err != nil {
		return nil, err
	}
	target := bound.prior.Target
	runtime.upstream = ensuredNetwork{Name: upstream, Internal: true, Labels: map[string]string{
		"com.groundplane.managed": "true", "com.groundplane.kind": "network",
		"com.groundplane.project-id": target.ProjectID, "com.groundplane.environment-id": target.EnvironmentID,
	}}
	runtime.upstream.IPAM.Config = append(runtime.upstream.IPAM.Config, struct {
		Subnet       string            `yaml:"subnet"`
		Gateway      string            `yaml:"gateway"`
		IPRange      string            `yaml:"ip_range"`
		AuxAddresses map[string]string `yaml:"aux_addresses"`
	}{Subnet: bound.plan.UpstreamSubnet.String(), Gateway: bound.plan.UpstreamSubnet.Addr().Next().String()})
	runtime.primary, err = openAdoptionRuntimeArtifact(
		input.PrimaryArtifact,
		input.PrimaryReference,
		runtime.approved.PrimaryArtifactID,
		runtime.approved.PrimaryServiceID,
		runtime.approved.PrimaryName,
		bound,
	)
	if err != nil {
		return nil, err
	}
	runtime.proxy, err = openAdoptionRuntimeArtifact(
		input.ProxyArtifact,
		input.ProxyReference,
		runtime.approved.ProxyArtifactID,
		runtime.approved.ProxyServiceID,
		runtime.approved.ProxyName,
		bound,
	)
	if err != nil {
		return nil, err
	}
	service := runtime.primary.Services[0]
	socket, err := postgres16protocol.SelectSocketVolume(runtime.primary, service)
	index := slices.IndexFunc(runtime.primary.GetVolumes(), func(v *agentpb.ComposeVolume) bool {
		return v.GetVolumeId() == target.DataVolumeID && v.GetComposeName() == target.DataVolumeKey
	})
	if err != nil || socket == nil || index < 0 ||
		*socket != (postgres16protocol.SocketVolume{EnvironmentID: target.EnvironmentID, ServiceID: runtime.approved.PrimaryServiceID}) {
		return nil, invalidManagedPostgresAdoptionCustody()
	}
	var document struct {
		Services map[string]struct {
			Volumes []struct{ Source, Target string }
		}
	}
	if yaml.Unmarshal(runtime.primary.GetCanonicalYaml(), &document) != nil {
		return nil, invalidManagedPostgresAdoptionCustody()
	}
	tools := ""
	for _, mount := range document.Services[service.GetComposeName()].Volumes {
		if mount.Target == postgres16protocol.HelperDirectoryPath && filepath.IsAbs(mount.Source) {
			tools = mount.Source
		}
	}
	if tools == "" || runtime.proxy.Services[0].GetImageReference() != bound.plan.ProxyImageID {
		return nil, invalidManagedPostgresAdoptionCustody()
	}
	runtime.primarySpec = dormantPostgresSpec{
		artifact: runtime.primary,
		service:  service,
		data:     runtime.primary.Volumes[index],
		socket:   socket,
		tools:    tools,
		image:    target.ImageID,
		network:  upstream,
	}
	runtime.primarySpec.additionalVolumes, err = executionplan.BackingPostgresAdditionalVolumes(
		runtime.primary,
		service,
		target.DataVolumeID,
	)
	if err != nil {
		return nil, err
	}
	if !dormantPostgresMountsSealed(runtime.primarySpec) {
		return nil, invalidManagedPostgresAdoptionCustody()
	}
	runtime.primaryHash, err = dormantPostgresConfigHash(ctx, commands, runtime.primarySpec)
	if err != nil {
		return nil, err
	}
	runtime.proxyHash, err = dormantDatabaseConfigHash(
		ctx,
		commands,
		runtime.proxy,
		runtime.proxy.Services[0].ComposeName,
	)
	if err != nil {
		return nil, err
	}
	success = true
	return runtime, nil
}

func openAdoptionRuntimeArtifact(raw []byte, ref workexecution.Input, artifactID, serviceID, name string,
	bound managedAdoptionIncumbent,
) (*agentpb.ComposeArtifact, error) {
	digest := sha256.Sum256(raw)
	if len(raw) == 0 || len(raw) > executionplan.MaximumPlanBytes || ref.ID != artifactID ||
		ref.SHA256 != hex.EncodeToString(digest[:]) {
		return nil, invalidManagedPostgresAdoptionCustody()
	}
	var artifact agentpb.ComposeArtifact
	if proto.Unmarshal(raw, &artifact) != nil || executionplan.RejectUnknown(&artifact) != nil ||
		artifact.GetArtifactId() != artifactID || len(artifact.GetServices()) != 1 ||
		artifact.GetAuthorizedVolumeDir() != bound.prior.AuthorizedVolumeDirectory || artifact.GetProjectName() != bound.artifact.ProjectName ||
		artifact.Services[0].GetServiceId() != serviceID || artifact.Services[0].GetComposeName() != name ||
		executionplan.ValidateCapturedArtifact(
			bound.plan.Review.ID,
			bound.prior.Target.RenderGeneration+1,
			&artifact,
		) != nil {
		clear(artifact.CanonicalYaml)
		return nil, invalidManagedPostgresAdoptionCustody()
	}
	return &artifact, nil
}

func (runtime *adoptionRuntime) clear() {
	clear(runtime.incumbent.artifact.GetCanonicalYaml())
	clear(runtime.primary.GetCanonicalYaml())
	clear(runtime.proxy.GetCanonicalYaml())
}

func (runtime *adoptionRuntime) validateFence() error {
	input, bound := runtime.input, runtime.incumbent
	attempt, fence, selected := bound.input.Attempt, input.FenceReport, bound.plan.Preflight
	if input.OwnerHeadRevision <= 0 || input.FenceRevision <= fence.ShutdownRevision ||
		input.FenceEvidence.Validate() != nil || input.FenceEvidence.ID != attempt.Input.ID ||
		fence.AttemptID != attempt.ID || fence.WorkInput != attempt.Input || fence.Approved != bound.input.Approved ||
		fence.DisableRevision <= 0 || fence.ShutdownRevision <= fence.DisableRevision ||
		fence.ContainerID != selected.ContainerID || fence.Storage != selected.Storage || fence.VolumeID != selected.VolumeID ||
		fence.VolumeKey != selected.VolumeKey || fence.ConsumerDockerID != selected.ConsumerDockerID ||
		fence.EndpointID != selected.ConsumerEndpointID || !fence.StartedAt.Equal(selected.StartedAt) ||
		fence.FinishedAt.Before(*attempt.StartedAt) || fence.ObservedAt.Before(fence.FinishedAt) ||
		!fence.ObservedAt.Before(
			time.Now(),
		) || !fence.Exited || !fence.RestartDisabled || fence.ExitCode != 0 || !fence.AliasVacant {
		return invalidManagedPostgresAdoptionCustody()
	}
	return nil
}

func (runtime *adoptionRuntime) confirmRetained(
	ctx context.Context,
	commands runner.Runner,
	executor *backingfence.Executor,
) error {
	target, fence := runtime.incumbent.prior.Target, runtime.input.FenceReport
	original, err := executor.Inspect(ctx, target)
	if err != nil {
		return err
	}
	if !validManagedPostgresAdoptionIncumbent(original, target, true) || !original.FinishedAt.Equal(fence.FinishedAt) {
		return invalidManagedPostgresAdoptionCustody()
	}
	data, err := InspectPostgresRetainedData(ctx, runtime.input.Custody.VolumeRoot, target)
	if err != nil {
		return err
	}
	if backingchange.PostgresStorageIdentity(data) != fence.Storage {
		return invalidManagedPostgresAdoptionCustody()
	}
	if len(runtime.primarySpec.additionalVolumes) != 0 {
		if err := verifyPostgresRetainedAdditionalVolumes(ctx, commands, runtime.incumbent.artifact, target); err != nil {
			return err
		}
	}
	return ctx.Err()
}
