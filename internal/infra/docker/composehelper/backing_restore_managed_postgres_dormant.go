package composehelper

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"path/filepath"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingproxy"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

type ManagedPostgresRestoreDormancy struct {
	Reviewed     backingchange.ManagedEndpointAuthority
	Admission    backingchange.ManagedPostgresDormantAdmission
	PriorAbsence []byte `json:"prior_absence,omitempty"`
}

func openManagedPostgresRestoreDormancy(
	request PostgresDormantHelperRequest,
) (dormantPostgresSpec, *agentpb.MaterializeFile, error) {
	var zero dormantPostgresSpec
	input, managed := request.Input, request.Managed
	authority, grant := managed.Reviewed, managed.Admission
	plan := input.Plan
	cutover, err := plan.NewCutover(authority.Plan)
	if err != nil {
		return zero, nil, err
	}
	cutover, err = cutover.Begin(plan)
	if err != nil {
		return zero, nil, err
	}
	expectedStorage := backingchange.PostgresStorageIdentity{
		Device: input.Adopted.DataDevice,
		Inode:  input.Adopted.DataInode,
	}
	if grant.Absent || grant.GrantRevision <= 0 || grant.RecoveryRevision <= grant.GrantRevision ||
		grant.ShutdownRevision <= grant.RecoveryRevision || grant.Revision <= grant.ShutdownRevision ||
		cutover.Pending == nil || *cutover.Pending != grant.Effect || grant.Effect.Step != backingchange.VerifyCandidate ||
		!expectedStorage.Valid() || expectedStorage != grant.Preflight.Storage || grant.Preflight.Plan != authority.Plan ||
		grant.Preflight.Authority != grant.AuthorityInput || grant.AdmittedAt.Before(grant.Preflight.Address.ObservedAt) ||
		!grant.AdmittedAt.Before(request.Deadline) || request.ContainerID != "" && !grant.Replay ||
		backingchange.ValidateManagedPostgresCandidateAddress(plan, authority, grant.Preflight.Address) != nil {
		return zero, nil, invalidPostgresDormantHelper()
	}
	runtime, err := executionplan.OpenManagedPostgresPreparation(
		plan,
		authority,
		grant.AuthorityInput,
		authority.HostID,
		input.RuntimeInput,
	)
	if err != nil {
		return zero, nil, err
	}
	if plan.PriorAbsence != nil {
		missing, err := executionplan.OpenManagedPostgresPredecessorAbsence(
			managed.PriorAbsence,
			plan,
			authority,
			input.VolumeRoot,
		)
		if err != nil || missing.Topology.PrimaryStorage == expectedStorage {
			return zero, nil, invalidPostgresDormantHelper()
		}
	} else if len(managed.PriorAbsence) != 0 {
		return zero, nil, invalidPostgresDormantHelper()
	}
	network, err := networkname.New(authority.UpstreamNetwork.ID)
	if err != nil {
		return zero, nil, err
	}
	spec, err := openDormantPostgresRuntimeSpec(input, runtime, network)
	if err != nil {
		return zero, nil, err
	}
	return spec, runtime.GetFiles()[0], nil
}

// VerifyManagedPostgresRestoreConfiguration checks only the captured generated
// file. Candidate adoption should wait for this readback.
func VerifyManagedPostgresRestoreConfiguration(
	plan backingchange.Plan,
	authority backingchange.ManagedEndpointAuthority,
	reviewed workexecution.Input,
	hostID, volumeRoot string,
	runtimeInput []byte,
) error {
	present, err := InspectManagedPostgresRestoreConfiguration(
		plan,
		authority,
		reviewed,
		hostID,
		volumeRoot,
		runtimeInput,
	)
	if err != nil {
		return err
	}
	if !present {
		return invalidPostgresDormantHelper()
	}
	return nil
}

// InspectManagedPostgresRestoreConfiguration distinguishes confirmed absence
// from an existing foreign or mismatched file without exposing its contents.
func InspectManagedPostgresRestoreConfiguration(
	plan backingchange.Plan,
	authority backingchange.ManagedEndpointAuthority,
	reviewed workexecution.Input,
	hostID, volumeRoot string,
	runtimeInput []byte,
) (bool, error) {
	runtime, err := executionplan.OpenManagedPostgresPreparation(plan, authority, reviewed, hostID, runtimeInput)
	if err != nil {
		return false, err
	}
	directory, err := environmentpath.Derive(
		volumeRoot,
		environmentpath.Scope{ProjectKind: environmentpath.ProjectKindBacking,
			ProjectID: plan.BackingProject, EnvironmentID: plan.Environment},
	)
	if err != nil || directory != runtime.GetCompose().GetAuthorizedVolumeDir() {
		return false, invalidPostgresDormantHelper()
	}
	return inspectManagedPostgresRestoreFile(directory, runtime.GetFiles()[0])
}

func runManagedPostgresRestoreDormancy(
	ctx context.Context,
	commands runner.Runner,
	request PostgresDormantHelperRequest,
) (DormantPostgresRestore, error) {
	var zero DormantPostgresRestore
	spec, file, err := openManagedPostgresRestoreDormancy(request)
	if err != nil {
		return zero, err
	}
	input, managed := request.Input, request.Managed
	directory := spec.artifact.GetAuthorizedVolumeDir()
	if err := verifyManagedPostgresRestoreFile(directory, file); err != nil {
		return zero, err
	}
	if err := verifyDormantPostgresInode(directory, spec.data.GetComposeName(), input.Adopted); err != nil {
		return zero, err
	}
	if err := verifyManagedRestorePriorVolume(ctx, commands, spec, managed.Reviewed); err != nil {
		return zero, err
	}
	bridge, err := inspectPostgresRestoreNetwork(ctx, commands, spec)
	if err != nil {
		return zero, err
	}
	if bridge != managed.Reviewed.UpstreamNetwork.DockerID {
		return zero, foreignDormantPostgresRestore()
	}
	hash, err := dormantPostgresConfigHash(ctx, commands, spec)
	if err != nil {
		return zero, err
	}
	ids, err := listDormantPostgresContainers(ctx, commands, spec)
	if err != nil {
		return zero, err
	}
	if !managed.Admission.Replay {
		if len(ids) != 0 {
			return zero, foreignDormantPostgresRestore()
		}
		if err := confirmManagedRestoreCandidateAddress(
			ctx,
			commands,
			input.Plan,
			*managed,
			input.VolumeRoot,
		); err != nil {
			return zero, err
		}
		ids, err = createDormantPostgresRestore(ctx, commands, spec, hash)
		if err != nil {
			return zero, err
		}
	}
	if len(ids) != 1 || request.ContainerID != "" && ids[0] != request.ContainerID {
		return zero, foreignDormantPostgresRestore()
	}
	if err := inspectManagedRestoreDormantContainer(
		ctx,
		commands,
		spec,
		ids[0],
		hash,
		managed.Reviewed,
		managed.Admission.AdmittedAt,
	); err != nil {
		return zero, err
	}
	if err := verifyDormantPostgresInode(directory, spec.data.GetComposeName(), input.Adopted); err != nil {
		return zero, err
	}
	if err := verifyManagedPostgresRestoreFile(directory, file); err != nil {
		return zero, err
	}
	if err := verifyManagedRestorePriorVolume(ctx, commands, spec, managed.Reviewed); err != nil {
		return zero, err
	}
	return DormantPostgresRestore{
		Input:          input.Plan.CandidateInput,
		ArtifactID:     spec.artifact.GetArtifactId(),
		ContainerID:    ids[0],
		LocalImageID:   spec.image,
		ConfigSHA256:   hash,
		DataVolumeID:   spec.data.GetVolumeId(),
		DataDockerName: spec.data.GetDockerName(),
		DataDevice:     input.Adopted.DataDevice,
		DataInode:      input.Adopted.DataInode,
	}, nil
}

func confirmManagedRestoreCandidateAddress(ctx context.Context, commands runner.Runner, plan backingchange.Plan,
	managed ManagedPostgresRestoreDormancy, volumeRoot string,
) (resultErr error) {
	proxy, err := backingproxy.New(commands)
	if err != nil {
		return err
	}
	defer func() {
		if err := proxy.Close(); err != nil {
			resultErr = errs.WrapJoined(errs.KindRequestFailed, resultErr, err)
		}
	}()
	var proof backingproxy.CandidateAddressObservation
	if plan.PriorAbsence != nil {
		prior, openErr := executionplan.OpenManagedPostgresPredecessorAbsence(
			managed.PriorAbsence,
			plan,
			managed.Reviewed,
			volumeRoot,
		)
		if openErr != nil {
			return openErr
		}
		proof, err = proxy.InspectMissingCandidateAddress(ctx, plan, managed.Reviewed, prior.Topology)
	} else {
		proof, err = proxy.InspectCandidateAddress(ctx, plan, managed.Reviewed)
	}
	if err != nil {
		return err
	}
	admitted := managed.Admission.Preflight.Address
	if proof.ObservedAt.Before(managed.Admission.AdmittedAt) {
		return foreignDormantPostgresRestore()
	}
	proof.ObservedAt = admitted.ObservedAt
	if proof != admitted {
		return foreignDormantPostgresRestore()
	}
	return nil
}

type managedRestoreDormantEndpoint struct {
	dormantPostgresEndpoint
	NetworkID  string
	IPAMConfig *struct {
		IPv4Address  string
		IPv6Address  string
		LinkLocalIPs []string
	}
}

func inspectManagedRestoreDormantContainer(
	ctx context.Context,
	commands runner.Runner,
	spec dormantPostgresSpec,
	id string,
	hash [sha256.Size]byte,
	authority backingchange.ManagedEndpointAuthority,
	createdAfter time.Time,
) error {
	return inspectManagedRestoreDormantContainerCreatedWithin(
		ctx,
		commands,
		spec,
		id,
		hash,
		authority,
		createdAfter,
		time.Now(),
	)
}

func inspectManagedRestoreDormantContainerCreatedWithin(
	ctx context.Context,
	commands runner.Runner,
	spec dormantPostgresSpec,
	id string,
	hash [sha256.Size]byte,
	authority backingchange.ManagedEndpointAuthority,
	createdAfter, createdBefore time.Time,
) error {
	result, err := runEntryCommand(ctx, commands, runner.RunCmdOpts{Name: DockerExecutable,
		Args: []string{"container", "inspect", "--format", dormantManagedContainerFormat, id}})
	if err != nil {
		return err
	}
	defer clear(result.Stdout)
	var actual struct {
		dormantPostgresContainer
		Created         time.Time
		Bindings        map[string][]json.RawMessage
		Privileged      bool
		PublishAllPorts bool
		RestartName     string
		RestartCount    int
	}
	if json.Unmarshal(result.Stdout, &actual) != nil || actual.Created.Before(createdAfter) ||
		!actual.Created.Before(createdBefore) ||
		actual.Privileged || actual.PublishAllPorts || actual.RestartName != "no" ||
		actual.RestartCount != 0 || len(actual.Bindings) != 0 || len(actual.Networks) != 1 {
		return foreignDormantPostgresRestore()
	}
	endpoint := actual.Networks[spec.network]
	address := authority.Transition.After.Upstream
	if endpoint == nil || endpoint.IPAMConfig == nil || endpoint.IPAMConfig.IPv4Address != address.String() {
		return foreignDormantPostgresRestore()
	}
	expected := map[string]dormantPostgresAttachment{
		spec.network: {address: address, dockerID: authority.UpstreamNetwork.DockerID},
	}
	if !neverStartedPostgres(actual.State) || !inactivePostgresAttachments(actual.dormantPostgresContainer, expected) ||
		!matchesPostgresRestoreContainer(actual.dormantPostgresContainer, spec, id, hash) {
		return foreignDormantPostgresRestore()
	}
	if err := verifyPostgresRestoreAttachments(ctx, commands, spec, id); err != nil {
		return err
	}
	return verifyDormantPostgresManagedVolume(ctx, commands, spec)
}

func verifyManagedRestorePriorVolume(ctx context.Context, commands runner.Runner, spec dormantPostgresSpec,
	authority backingchange.ManagedEndpointAuthority,
) error {
	if authority.OriginalAbsence != (workexecution.Input{}) {
		// Transfer validates any retained bind. The independent census
		// reopens its exact scope before candidate Start.
		return ctx.Err()
	}
	priorName := "gp_vol_" + strings.ToLower(authority.Original.VolumeID)
	prior, present, failure, err := inspectManagedComposeVolume(ctx, commands, priorName)
	if err != nil {
		return err
	}
	if !present || failure != nil || prior.Name != priorName || prior.Driver != "local" ||
		len(prior.Options) != 3 || prior.Options["type"] != "none" || prior.Options["o"] != "bind" ||
		prior.Options["device"] != filepath.Join(spec.artifact.AuthorizedVolumeDir, authority.OriginalVolumeKey) ||
		prior.Labels["com.groundplane.managed"] != "true" || prior.Labels["com.groundplane.kind"] != "volume" ||
		prior.Labels["com.groundplane.project-id"] != spec.project || prior.Labels["com.groundplane.environment-id"] != spec.artifact.OwnerId {
		return foreignDormantPostgresRestore()
	}
	return nil
}
