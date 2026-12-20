package composehelper

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/backingcatalog"
	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/entrymaterialization"
	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/infra/docker/mysqlrestorecandidate"
	"github.com/AlanD20/groundplane/internal/infra/entrymaterializer"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"gopkg.in/yaml.v3"
)

type MySQLDormantRestoreInput struct {
	Plan         backingchange.Plan
	RuntimeInput []byte
	VolumeRoot   string
	Origin       mysqlrestorecandidate.Request
	Adopted      mysqlrestorecandidate.StorageTransferEvidence
}

type MySQLDormantStorageVerifier interface {
	VerifyTransferredStorage(
		context.Context,
		mysqlrestorecandidate.Request,
		mysqlrestorecandidate.StorageTransferEvidence,
	) error
	VerifyDormantTransferredStorage(
		context.Context,
		mysqlrestorecandidate.Request,
		mysqlrestorecandidate.StorageTransferEvidence,
		mysqlrestorecandidate.DormantManagedStorage,
	) error
}

type MySQLDormantObservation struct {
	Candidate executionplan.DormantBackingCandidate       `json:"candidate"`
	Binding   mysqlrestorecandidate.DormantManagedStorage `json:"binding"`
}

type dormantMySQLSpec struct {
	artifact *agentpb.ComposeArtifact
	service  *agentpb.ComposeService
	file     *agentpb.MaterializeFile
	image    string
	network  string
	render   uint64
}

// PrepareDormantMySQLRestore binds the exact adopted data to the reviewed
// serving Compose artifact without starting or attaching a network endpoint.
// The caller must own preparation under the active VerifyCandidate grant.
func PrepareDormantMySQLRestore(ctx context.Context, commands runner.Runner, input MySQLDormantRestoreInput,
	storage MySQLDormantStorageVerifier,
) (executionplan.DormantBackingCandidate, error) {
	observed, err := reconcileDormantMySQLRestore(ctx, commands, input, storage, "")
	return observed.Candidate, err
}

// ObserveDormantMySQLRestore rechecks exact config, UUID and the byte-identical
// stopped data before serving admission. It never creates or starts anything.
func ObserveDormantMySQLRestore(ctx context.Context, commands runner.Runner, input MySQLDormantRestoreInput,
	storage MySQLDormantStorageVerifier, recorded executionplan.DormantBackingCandidate,
) (executionplan.DormantBackingCandidate, error) {
	if _, err := recorded.Generation(); err != nil {
		return executionplan.DormantBackingCandidate{}, err
	}
	observed, err := reconcileDormantMySQLRestore(ctx, commands, input, storage, recorded.ContainerID)
	if err != nil {
		return executionplan.DormantBackingCandidate{}, err
	}
	if observed.Candidate != recorded {
		return executionplan.DormantBackingCandidate{}, invalidDormantMySQLRestore()
	}
	return observed.Candidate, nil
}

func reconcileDormantMySQLRestore(ctx context.Context, commands runner.Runner, input MySQLDormantRestoreInput,
	storage MySQLDormantStorageVerifier, recordedID string,
) (MySQLDormantObservation, error) {
	var zero MySQLDormantObservation
	if ctx == nil || commands == nil || storage == nil {
		return zero, invalidDormantMySQLRestore()
	}
	if _, bounded := ctx.Deadline(); !bounded {
		return zero, invalidDormantMySQLRestore()
	}
	spec, err := openDormantMySQLSpec(input)
	if err != nil {
		return zero, err
	}
	if err := verifyDormantMySQLEnvironment(ctx, input.VolumeRoot, spec); err != nil {
		return zero, err
	}
	networkID, err := inspectDirectRestoreNetwork(
		ctx,
		commands,
		spec.network,
		input.Plan.BackingProject,
		input.Plan.Environment,
	)
	if err != nil {
		return zero, err
	}
	configHash, err := dormantDatabaseConfigHash(ctx, commands, spec.artifact, spec.service.ComposeName)
	if err != nil {
		return zero, err
	}
	containers, err := listDormantDatabaseContainers(ctx, commands, spec.artifact.ProjectName, spec.service.ComposeName)
	if err != nil {
		return zero, err
	}
	if len(containers) == 0 && recordedID == "" {
		if err := storage.VerifyTransferredStorage(ctx, input.Origin, input.Adopted); err != nil {
			return zero, err
		}
		containers, err = createDormantMySQLContainer(ctx, commands, spec)
		if err != nil {
			return zero, err
		}
	}
	if len(containers) != 1 || recordedID != "" && containers[0] != recordedID {
		return zero, invalidDormantMySQLRestore()
	}
	binding := mysqlrestorecandidate.DormantManagedStorage{ContainerID: containers[0], PlanID: input.Plan.ID,
		ComposeProject: spec.artifact.ProjectName, ComposeService: spec.service.ComposeName,
		ConsumerNetwork: spec.network, ConsumerNetworkID: networkID, ComposeConfigHash: hex.EncodeToString(configHash[:]),
		ConfigImage: spec.service.GetImageReference(), RenderGeneration: spec.render}
	if err := storage.VerifyDormantTransferredStorage(ctx, input.Origin, input.Adopted, binding); err != nil {
		return zero, err
	}
	if err := verifyDormantMySQLEnvironment(ctx, input.VolumeRoot, spec); err != nil {
		return zero, err
	}
	confirmedNetwork, err := inspectDirectRestoreNetwork(
		ctx,
		commands,
		spec.network,
		input.Plan.BackingProject,
		input.Plan.Environment,
	)
	if err != nil {
		return zero, err
	}
	if confirmedNetwork != networkID {
		return zero, invalidDormantMySQLRestore()
	}
	adopted := input.Adopted.Intent
	result := executionplan.DormantBackingCandidate{
		Input:          input.Plan.CandidateInput,
		ArtifactID:     spec.artifact.ArtifactId,
		ContainerID:    containers[0],
		LocalImageID:   spec.image,
		ConfigSHA256:   configHash,
		DataVolumeID:   input.Plan.CandidateVolume,
		DataDockerName: input.Adopted.DockerVolume,
		DataDevice:     adopted.Device,
		DataInode:      adopted.Inode,
	}
	if _, err := result.Generation(); err != nil {
		return zero, err
	}
	return MySQLDormantObservation{Candidate: result, Binding: binding}, nil
}

func openDormantMySQLSpec(input MySQLDormantRestoreInput) (dormantMySQLSpec, error) {
	var zero dormantMySQLSpec
	plan, adopted, origin := input.Plan, input.Adopted, input.Origin
	intent := adopted.Intent
	if plan.Mode != backingchange.Direct || plan.Operation != backingchange.RestoreInstance ||
		intent.Device == 0 || intent.Inode == 0 || adopted.TreeSHA256 == [sha256.Size]byte{} ||
		origin.ServiceID != plan.Service || origin.PointID != plan.RecoveryPoint ||
		intent.Target.VolumeRoot != input.VolumeRoot || intent.Target.BackingServiceID != plan.BackingProject ||
		intent.Target.EnvironmentID != plan.Environment || intent.Target.CandidateVolumeID != plan.CandidateVolume ||
		intent.Target.PriorVolumeID != plan.PriorVolume || intent.Target.CandidateComposeKey != "db-"+strings.ToLower(plan.CandidateVolume) {
		return zero, invalidDormantMySQLRestore()
	}
	runtime, err := executionplan.OpenBackingInstanceRuntime(input.RuntimeInput, plan)
	if err != nil {
		return zero, err
	}
	artifact := runtime.GetCompose()
	environment, err := environmentpath.Derive(
		input.VolumeRoot,
		environmentpath.Scope{ProjectKind: environmentpath.ProjectKindBacking,
			ProjectID: plan.BackingProject, EnvironmentID: plan.Environment},
	)
	if err != nil || environment != artifact.GetAuthorizedVolumeDir() ||
		environment != intent.Target.AuthorizedVolumeDir ||
		len(artifact.GetVolumes()) != 1 ||
		len(artifact.GetNetworks()) != 0 ||
		len(runtime.GetFiles()) != 1 ||
		!backingcatalog.ValidImage("mysql", "8.4", runtime.GetImageReference()) {
		return zero, invalidDormantMySQLRestore()
	}
	data, service := artifact.GetVolumes()[0], artifact.GetServices()[0]
	image := "sha256:" + hex.EncodeToString(runtime.GetLocalImageIdSha256())
	if data.GetVolumeId() != plan.CandidateVolume || data.GetComposeName() != intent.Target.CandidateComposeKey ||
		data.GetDockerName() != adopted.DockerVolume || origin.ImageReference != runtime.GetImageReference() ||
		origin.ImageID != image || !dormantMySQLMountSealed(artifact, service, data) {
		return zero, invalidDormantMySQLRestore()
	}
	network, err := selectedPostgresRestoreNetwork(artifact, service)
	if err != nil {
		return zero, err
	}
	return dormantMySQLSpec{artifact: artifact, service: service, network: network, file: runtime.GetFiles()[0],
		image: image, render: runtime.GetRenderGeneration()}, nil
}

func dormantMySQLMountSealed(
	artifact *agentpb.ComposeArtifact,
	service *agentpb.ComposeService,
	data *agentpb.ComposeVolume,
) bool {
	var document struct {
		Include  []yaml.Node `yaml:"include"`
		Services map[string]struct {
			Volumes []struct {
				Source, Target, Type string
				ReadOnly             bool `yaml:"read_only"`
				Volume               struct {
					NoCopy  bool `yaml:"nocopy"`
					Subpath string
				}
			}
		}
	}
	if yaml.Unmarshal(artifact.GetCanonicalYaml(), &document) != nil || len(document.Include) != 0 {
		return false
	}
	mounts := document.Services[service.GetComposeName()].Volumes
	return len(mounts) == 1 && mounts[0].Source == data.GetComposeName() && mounts[0].Target == "/var/lib/mysql" &&
		mounts[0].Type == "volume" && !mounts[0].ReadOnly && mounts[0].Volume.NoCopy && mounts[0].Volume.Subpath == ""
}

func verifyDormantMySQLEnvironment(ctx context.Context, volumeRoot string, spec dormantMySQLSpec) error {
	return entrymaterializer.VerifyExistingGeneratedEnvironment(ctx, volumeRoot, spec.artifact.AuthorizedVolumeDir,
		spec.file.GetLength(), entrymaterialization.Digest(spec.file.GetSha256()))
}

func createDormantMySQLContainer(ctx context.Context, commands runner.Runner, spec dormantMySQLSpec) ([]string, error) {
	if err := verifyDormantDatabaseImage(ctx, commands, spec.service.ImageReference, spec.image); err != nil {
		return nil, err
	}
	failure, err := ensureManagedComposeVolumes(ctx, commands, spec.artifact)
	if err != nil {
		return nil, err
	}
	if failure != nil {
		return nil, invalidDormantMySQLRestore()
	}
	result, err := runEntryCompose(ctx, commands, spec.artifact, "up", "--no-start", "--no-deps", "--no-build",
		"--pull", "never", "--no-recreate", "--", spec.service.ComposeName)
	clear(result.Stdout)
	if err != nil {
		return nil, err
	}
	return listDormantDatabaseContainers(ctx, commands, spec.artifact.ProjectName, spec.service.ComposeName)
}

func invalidDormantMySQLRestore() error {
	return errs.New(
		errs.KindStateConflict,
		"MySQL dormant restore differs from its reviewed Compose, unstarted candidate or adopted storage",
	)
}
