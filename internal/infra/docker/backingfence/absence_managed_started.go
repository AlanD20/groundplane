package backingfence

import (
	"context"
	"encoding/hex"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingproxy"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

// ProveMissingManagedStartedPostgres checks the only allowed running primary,
// its intact private route, and the continued absence of the old runtime.
// Either reviewed, fully converged route epoch is accepted when epoch is zero.
func (executor *Executor) ProveMissingManagedStartedPostgres(
	ctx context.Context,
	commands runner.Runner,
	scope backingchange.ManagedPostgresPredecessorAbsence,
	plan backingchange.Plan,
	authority backingchange.ManagedEndpointAuthority,
	runtime *agentpb.BackingInstanceRuntime,
	started executionplan.StartedBackingPostgresCandidate,
	policy RestartPolicy,
	epoch uint64,
) error {
	return executor.proveMissingManagedStartedPostgres(
		ctx,
		commands,
		scope,
		plan,
		authority,
		runtime,
		started,
		policy,
		epoch,
		false,
	)
}

// ProveMissingManagedSwitchPostgres attests the same single writer and exact
// proxy while the separately admitted switch may have left two reviewed file
// generations. A known live generation is still required.
func (executor *Executor) ProveMissingManagedSwitchPostgres(
	ctx context.Context,
	commands runner.Runner,
	scope backingchange.ManagedPostgresPredecessorAbsence,
	plan backingchange.Plan,
	authority backingchange.ManagedEndpointAuthority,
	runtime *agentpb.BackingInstanceRuntime,
	started executionplan.StartedBackingPostgresCandidate,
) error {
	return executor.proveMissingManagedStartedPostgres(
		ctx,
		commands,
		scope,
		plan,
		authority,
		runtime,
		started,
		RestartPolicy{Name: "no"},
		0,
		true,
	)
}

func (executor *Executor) proveMissingManagedStartedPostgres(
	ctx context.Context,
	commands runner.Runner,
	scope backingchange.ManagedPostgresPredecessorAbsence,
	plan backingchange.Plan,
	authority backingchange.ManagedEndpointAuthority,
	runtime *agentpb.BackingInstanceRuntime,
	started executionplan.StartedBackingPostgresCandidate,
	policy RestartPolicy,
	epoch uint64,
	allowReviewedSwitch bool,
) (resultErr error) {
	prior, candidate := scope.Topology, started.Prepared
	if ctx == nil || commands == nil || plan.PriorAbsence == nil || plan.PriorRuntime != nil ||
		scope.Validate(
			executor.volumeRoot,
		) != nil || executionplan.ValidateManagedPostgresCandidateNetwork(started, authority) != nil ||
		candidate.ContainerID == prior.Primary.ContainerID || candidate.ContainerID == prior.Proxy.ContainerID ||
		candidate.Input != plan.CandidateInput || candidate.ArtifactID != runtime.GetCompose().GetArtifactId() ||
		candidate.LocalImageID != "sha256:"+hex.EncodeToString(
			runtime.GetLocalImageIdSha256(),
		) || candidate.DataVolumeID != plan.CandidateVolume ||
		candidate.DataVolumeID == prior.Primary.DataVolumeID || (backingchange.PostgresStorageIdentity{
		Device: candidate.DataDevice, Inode: candidate.DataInode}) == prior.PrimaryStorage ||
		(policy != (RestartPolicy{Name: "no"}) && policy != prior.Primary.RestartPolicy) ||
		epoch != 0 && epoch != authority.Transition.Before.Generation &&
			epoch != authority.Transition.After.Generation {
		return invalidDormantCandidateCensus()
	}
	reviewed, err := authority.Reference(plan)
	if err != nil {
		return err
	}
	runtimeBytes, err := (proto.MarshalOptions{Deterministic: true}).Marshal(runtime)
	if err != nil {
		return invalidDormantCandidateCensus()
	}
	defer clear(runtimeBytes)
	runtime, err = executionplan.OpenManagedPostgresPreparation(plan, authority, reviewed, prior.HostID, runtimeBytes)
	if err != nil {
		return err
	}
	raw, ref, err := executionplan.CaptureManagedPostgresPredecessorAbsence(
		plan.PriorAbsence.ID,
		executor.volumeRoot,
		scope,
	)
	if err != nil || ref != *plan.PriorAbsence {
		return invalidDormantCandidateCensus()
	}
	if _, err := executionplan.OpenManagedPostgresPredecessorAbsence(raw, plan, authority, executor.volumeRoot); err != nil {
		return err
	}
	proxy, err := backingproxy.New(commands)
	if err != nil {
		return err
	}
	defer func() {
		if err := proxy.Close(); err != nil {
			resultErr = errs.WrapJoined(errs.KindRequestFailed, resultErr, err)
		}
	}()
	target := managedPostgresMissingAbsenceTarget(prior)
	target.Candidate = &Target{Engine: Postgres, ContainerID: candidate.ContainerID, ImageID: candidate.LocalImageID,
		StartedAt: started.StartedAt, ProjectID: plan.BackingProject, EnvironmentID: plan.Environment,
		ServiceID: authority.CandidateServiceID, ComposeName: authority.CandidateComposeName,
		AppliedPlanID: plan.ID, RenderGeneration: authority.CandidateRenderGeneration,
		DataVolumeID: candidate.DataVolumeID, DataVolumeKey: "db-" + strings.ToLower(candidate.DataVolumeID), RestartPolicy: policy}
	artifact := runtime.GetCompose()
	attestMounts, err := executor.managedMissingCandidateMountCheck(
		scope,
		target,
		artifact,
		artifact.GetServices()[0],
		candidate,
	)
	if err != nil {
		return err
	}
	selected := backingproxy.Selection{
		ProjectID:     target.ProjectID,
		EnvironmentID: target.EnvironmentID,
		Proxy:         backingproxy.Runtime(prior.Proxy),
		Destination: backingproxy.Runtime{
			ContainerID:      candidate.ContainerID,
			ImageID:          candidate.LocalImageID,
			StartedAt:        started.StartedAt,
			ServiceID:        authority.CandidateServiceID,
			ComposeName:      authority.CandidateComposeName,
			AppliedPlanID:    plan.ID,
			RenderGeneration: authority.CandidateRenderGeneration,
		},
		DestinationEndpointID: started.EndpointID,
		ConsumerNetwork:       backingproxy.Network(prior.ConsumerNetwork),
		ConsumerEndpointID:    prior.ConsumerEndpointID,
		ConsumerIP:            prior.ConsumerIP,
		UpstreamNetwork:       backingproxy.Network(prior.UpstreamNetwork),
	}
	_, err = executor.proveAbsence(ctx, target, &managedAbsence{
		selected: selected, transition: authority.Transition, proxy: proxy, restartPolicy: &policy, expectedEpoch: epoch,
		privateProxyIP: prior.ProxyUpstreamIP, privateProxyEndpointID: prior.ProxyUpstreamEndpointID,
		allowReviewedSwitch: allowReviewedSwitch, additionalVolumes: managedPostgresMissingAdditionalVolumes(scope), attestCandidate: attestMounts,
		adoptionHolder: scope.AdoptionHolder,
	}, nil)
	return err
}
