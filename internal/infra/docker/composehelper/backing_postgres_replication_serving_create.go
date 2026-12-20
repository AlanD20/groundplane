package composehelper

import (
	"context"
	"crypto/sha256"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/internal/infra/docker/pginstancebackup"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

type PostgresReplicationServingCreateInput struct {
	Private         PostgresReplicationPrivatePromotion
	Storage         PostgresReplicationStandbyStorage
	TransferGrant   backingchange.PostgresReplicationStorageTransferGrant
	Transferred     backingchange.PostgresReplicationStorageTransferObservation
	StorageRevision int64
	RuntimeInput    []byte
	Managed         *backingchange.ManagedEndpointAuthority
	ManagedInput    workexecution.Input
}

// CreatePostgresReplicationServingCandidate binds the adopted inode to the
// reviewed runtime and verifies an exact never-started Docker container.
func CreatePostgresReplicationServingCandidate(
	ctx context.Context,
	commands runner.Runner,
	input PostgresReplicationServingCreateInput,
	grant executionplan.PostgresReplicationServingCreateGrant,
) (report executionplan.PostgresReplicationServingCreated, resultErr error) {
	var zero executionplan.PostgresReplicationServingCreated
	pair, err := input.Private.open()
	transfer, transferErr := input.Transferred.Reference(input.TransferGrant)
	fence := input.Private.Fence
	standby := fence.Probe.Standby
	if ctx == nil || commands == nil || input.Storage.SeedExecutor == nil || fence.ConfirmClaim == nil || err != nil ||
		transferErr != nil ||
		pair.Plan.Operation != backingchange.ChangeRuntime ||
		!input.TransferGrant.Replay ||
		input.TransferGrant.ShutdownGrant.Promotion.Intent != input.Private.Intent ||
		grant.Validate() != nil ||
		grant.Effect != input.Private.Intent.Effect ||
		grant.StorageEvidence != transfer ||
		grant.StorageRevision != input.StorageRevision ||
		input.TransferGrant.Revision >= input.StorageRevision ||
		grant.AdmittedAt.Before(input.Transferred.ObservedAt) ||
		grant.AdmittedAt.After(time.Now()) ||
		grant.ExpiresAt.After(standby.Scope.Attempt.Deadline) {
		return zero, invalidReplicationProbe()
	}
	target, err := postgresReplicationServingVolume(standby.Scope.VolumeRoot, pair)
	if err != nil {
		return zero, err
	}
	spec, files, err := openPostgresReplicationServingRuntime(input, pair, target)
	if err != nil {
		return zero, err
	}
	ctx, cancel := input.Private.bounded(ctx)
	defer cancel()
	commands = postgresRollbackAgentRunner{Runner: commands}
	stopped, err := inspectPrivatePostgresStandby(ctx, commands, standby)
	shutdown := input.TransferGrant.Shutdown
	if err != nil || !stopped.cleanlyExited() || !stopped.StartedAt.Equal(shutdown.StartedAt) ||
		!stopped.FinishedAt.Equal(shutdown.FinishedAt) {
		return zero, invalidReplicationProbe()
	}
	executor, err := backingfence.New(target.VolumeRoot)
	if err != nil {
		return zero, err
	}
	defer func() {
		if err := executor.Close(); err != nil {
			report, resultErr = zero, errs.WrapJoined(errs.KindRequestFailed, resultErr, err)
		}
	}()
	attest := func(ctx context.Context, bound bool) error {
		return attestPostgresReplicationServingInputs(
			ctx,
			commands,
			input,
			pair,
			target,
			spec,
			files,
			stopped,
			executor,
			bound,
		)
	}
	if err := attest(ctx, grant.Replay); err != nil {
		return zero, err
	}
	hash, err := dormantPostgresConfigHash(ctx, commands, spec)
	if err != nil {
		return zero, err
	}
	ids, err := listDormantPostgresContainers(ctx, commands, spec)
	if err != nil {
		return zero, err
	}
	if !grant.Replay {
		if len(ids) != 0 {
			return zero, invalidReplicationProbe()
		}
		launch, expire := context.WithDeadline(ctx, grant.ExpiresAt)
		if err := fence.ConfirmClaim(launch, standby.Scope.Attempt); err != nil {
			expire()
			return zero, err
		}
		ids, err = createDormantPostgresRestore(launch, commands, spec, hash)
		expire()
		if err != nil {
			return zero, err
		}
	}
	if len(ids) != 1 {
		return zero, invalidReplicationProbe()
	}
	networkID := fence.Intent.Binding.Serving.NetworkID
	created, err := inspectPostgresReplicationServingCreated(
		ctx,
		commands,
		input.Managed,
		spec,
		ids[0],
		networkID,
		hash,
	)
	if err != nil {
		return zero, err
	}
	if err := attest(ctx, true); err != nil {
		return zero, err
	}
	if err := confirmPostgresReplicationVolumeConsumers(
		ctx,
		commands,
		spec.data.GetDockerName(),
		"",
		ids[0],
		"created",
	); err != nil {
		return zero, err
	}
	if latest, err := inspectPostgresReplicationServingCreated(
		ctx,
		commands,
		input.Managed,
		spec,
		ids[0],
		networkID,
		hash,
	); err != nil ||
		latest != created {
		return zero, invalidReplicationProbe()
	}
	candidate := executionplan.DormantBackingCandidate{
		Input:          pair.Plan.CandidateInput,
		ArtifactID:     spec.artifact.GetArtifactId(),
		ContainerID:    ids[0],
		LocalImageID:   spec.image,
		ConfigSHA256:   hash,
		DataVolumeID:   target.CandidateVolumeID,
		DataDockerName: spec.data.GetDockerName(),
		DataDevice:     input.Transferred.Data.Device,
		DataInode:      input.Transferred.Data.Inode,
	}
	report = executionplan.PostgresReplicationServingCreated{
		GrantRevision:   grant.Revision,
		StorageEvidence: transfer,
		Candidate:       candidate,
		CreatedAt:       created,
		ObservedAt:      time.Now().UTC(),
	}
	if err := report.Validate(grant, input.Transferred, input.Private.Intent.Standby); err != nil {
		return zero, err
	}
	return report, ctx.Err()
}

func attestPostgresReplicationServingInputs(
	ctx context.Context,
	commands runner.Runner,
	input PostgresReplicationServingCreateInput,
	pair postgresReplicationPair,
	target pginstancebackup.RestoreCandidateVolumeTarget,
	spec dormantPostgresSpec,
	files []*agentpb.MaterializeFile,
	stopped privatePostgresStandbyInspection,
	executor *backingfence.Executor,
	bound bool,
) error {
	fence := input.Private.Fence
	standby, storage := fence.Probe.Standby, input.Storage
	if err := storage.SeedExecutor.ConfirmPromotedReplicationSeedTransfer(ctx, storage.SeedRequest, storage.SeedStage,
		standby.Seed, target, input.TransferGrant, input.Transferred, bound); err != nil {
		return err
	}
	if err := attestPostgresReplicationServingConfiguration(
		ctx,
		commands,
		fence.Intent.Binding.Serving.NetworkID,
		target,
		spec,
		files,
	); err != nil {
		return err
	}
	return confirmStoppedPrivatePostgres(ctx, commands, fence, pair, executor, storage, stopped)
}

func attestPostgresReplicationServingConfiguration(ctx context.Context, commands runner.Runner, networkID string,
	target pginstancebackup.RestoreCandidateVolumeTarget, spec dormantPostgresSpec, files []*agentpb.MaterializeFile,
) error {
	for _, file := range files {
		if err := verifyManagedPostgresRestoreFile(target.AuthorizedVolumeDir, file); err != nil {
			return err
		}
	}
	network, err := inspectPostgresRestoreNetwork(ctx, commands, spec)
	if err != nil || network != networkID {
		return invalidReplicationProbe()
	}
	return ctx.Err()
}

func openPostgresReplicationServingRuntime(input PostgresReplicationServingCreateInput, pair postgresReplicationPair,
	target pginstancebackup.RestoreCandidateVolumeTarget,
) (dormantPostgresSpec, []*agentpb.MaterializeFile, error) {
	var zero dormantPostgresSpec
	var runtime *agentpb.BackingInstanceRuntime
	var network string
	var err error
	plan, fence := pair.Plan, input.Private.Fence.Intent.Binding.Serving
	if plan.Mode == backingchange.Direct && input.Managed == nil && input.ManagedInput == (workexecution.Input{}) {
		runtime, err = executionplan.OpenBackingInstanceRuntime(input.RuntimeInput, plan)
		if err == nil {
			network, err = selectedPostgresRestoreNetwork(runtime.GetCompose(), runtime.GetCompose().GetServices()[0])
		}
	} else if plan.Mode == backingchange.Managed && input.Managed != nil && input.Managed.UpstreamNetwork.DockerID == fence.NetworkID &&
		input.Managed.Transition.Before.Upstream == fence.Address {
		runtime, err = executionplan.OpenManagedPostgresPreparation(plan, *input.Managed, input.ManagedInput,
			input.Private.Fence.Probe.Standby.Scope.Attempt.Executor.HostID, input.RuntimeInput)
		if err == nil {
			network, err = networkname.New(input.Managed.UpstreamNetwork.ID)
		}
	} else {
		return zero, nil, invalidReplicationProbe()
	}
	serving, netErr := networkname.New(fence.Network)
	placement := input.Private.Intent.Standby.Created.Placement
	if err != nil || netErr != nil || serving != network || runtime.GetImageReference() != placement.ImageReference {
		return zero, nil, invalidReplicationProbe()
	}
	adopted := pginstancebackup.RestoreCandidateTransfer{
		VolumeID:     target.CandidateVolumeID,
		DockerVolume: targetVolumeName(target),
		DataDevice:   input.Transferred.Data.Device,
		DataInode:    input.Transferred.Data.Inode,
	}
	spec, err := openDormantPostgresRuntimeSpec(
		DormantPostgresRestoreInput{Plan: plan, RuntimeInput: input.RuntimeInput,
			VolumeRoot: target.VolumeRoot, Adopted: adopted},
		runtime,
		network,
	)
	if err != nil || spec.image != placement.ImageID ||
		spec.service.GetComposeName() == pair.Source.Target.ComposeName {
		return zero, nil, invalidReplicationProbe()
	}
	return spec, runtime.GetFiles(), nil
}

func targetVolumeName(target pginstancebackup.RestoreCandidateVolumeTarget) string {
	return "gp_vol_" + strings.ToLower(target.CandidateVolumeID)
}

func inspectPostgresReplicationServingCreated(
	ctx context.Context,
	commands runner.Runner,
	managed *backingchange.ManagedEndpointAuthority,
	spec dormantPostgresSpec,
	id, networkID string,
	hash [sha256.Size]byte,
) (time.Time, error) {
	actual, err := readManagedPostgresStartedContainer(ctx, commands, id)
	if err != nil || actual.Created.IsZero() || actual.Privileged || actual.PublishAllPorts ||
		actual.RestartName != "no" ||
		actual.RestartCount != 0 ||
		len(actual.Bindings) != 0 ||
		len(actual.Networks) != 1 {
		return time.Time{}, invalidReplicationProbe()
	}
	endpoint := actual.Networks[spec.network]
	if endpoint == nil || endpoint.NetworkID != "" && endpoint.NetworkID != networkID {
		return time.Time{}, invalidReplicationProbe()
	}
	if managed != nil &&
		(endpoint.IPAMConfig == nil || endpoint.IPAMConfig.IPv4Address != managed.Transition.After.Upstream.String() ||
			endpoint.IPAMConfig.IPv6Address != "" || len(endpoint.IPAMConfig.LinkLocalIPs) != 0) {
		return time.Time{}, invalidReplicationProbe()
	}
	for _, bindings := range actual.Ports {
		if len(bindings) != 0 {
			return time.Time{}, invalidReplicationProbe()
		}
	}
	dormant := endpoint.dormantPostgresEndpoint
	dormant.NetworkID, dormant.IPAMConfig = endpoint.NetworkID, endpoint.IPAMConfig
	actual.dormantPostgresContainer.Networks = map[string]*dormantPostgresEndpoint{spec.network: &dormant}
	if !neverStartedPostgres(actual.State) ||
		!matchesPostgresRestoreContainer(actual.dormantPostgresContainer, spec, id, hash) {
		return time.Time{}, invalidReplicationProbe()
	}
	if managed == nil {
		if !inactivePostgresNetwork(actual.dormantPostgresContainer, spec) {
			return time.Time{}, invalidReplicationProbe()
		}
	} else {
		expected := map[string]dormantPostgresAttachment{
			spec.network: {address: managed.Transition.After.Upstream, dockerID: networkID},
		}
		if !inactivePostgresAttachments(actual.dormantPostgresContainer, expected) {
			return time.Time{}, invalidReplicationProbe()
		}
	}
	if err := verifyPostgresRestoreAttachments(ctx, commands, spec, id); err != nil {
		return time.Time{}, err
	}
	return actual.Created.UTC(), verifyDormantPostgresManagedVolume(ctx, commands, spec)
}
