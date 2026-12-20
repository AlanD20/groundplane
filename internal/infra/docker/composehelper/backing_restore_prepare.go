package composehelper

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingcatalog"
	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/infra/docker/pginstancebackup"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"gopkg.in/yaml.v3"
)

const postgresRestoreDataTarget = "/var/lib/postgresql/data"

type DormantPostgresRestoreInput struct {
	Plan         backingchange.Plan
	RuntimeInput []byte
	VolumeRoot   string
	Adopted      pginstancebackup.RestoreCandidateTransfer
}

type DormantPostgresRestore = executionplan.DormantBackingCandidate

type dormantPostgresSpec struct {
	artifact          *agentpb.ComposeArtifact
	service           *agentpb.ComposeService
	data              *agentpb.ComposeVolume
	socket            *postgres16protocol.SocketVolume
	tools             string
	image             string
	project           string
	network           string
	planID            string
	render            uint64
	additionalVolumes []executionplan.BackingPostgresVolumeMount
}

// PrepareDormantPostgresRestore creates the reviewed serving container without
// starting PostgreSQL or activating the consumer-facing network attachment.
// Call after configuration and storage adoption are durably acknowledged and
// the caller owns the exclusive preparation effect. Existing candidates are
// inspected in place so a lost create acknowledgement cannot cause replacement.
func PrepareDormantPostgresRestore(
	ctx context.Context,
	taskRunner runner.Runner,
	input DormantPostgresRestoreInput,
) (DormantPostgresRestore, error) {
	return reconcileDormantPostgresRestore(ctx, taskRunner, input, "")
}

// ObserveDormantPostgresRestore reads back the already-recorded exact
// unstarted container without creating, removing or starting anything.
func ObserveDormantPostgresRestore(ctx context.Context, taskRunner runner.Runner, input DormantPostgresRestoreInput,
	containerID string,
) (DormantPostgresRestore, error) {
	if !validComponentContainerID(containerID) {
		return DormantPostgresRestore{}, invalidDormantPostgresRestore()
	}
	return reconcileDormantPostgresRestore(ctx, taskRunner, input, containerID)
}

func reconcileDormantPostgresRestore(ctx context.Context, taskRunner runner.Runner, input DormantPostgresRestoreInput,
	recordedID string,
) (DormantPostgresRestore, error) {
	if ctx == nil || taskRunner == nil {
		return DormantPostgresRestore{}, invalidDormantPostgresRestore()
	}
	if _, bounded := ctx.Deadline(); !bounded {
		return DormantPostgresRestore{}, invalidDormantPostgresRestore()
	}
	if err := ctx.Err(); err != nil {
		return DormantPostgresRestore{}, err
	}
	spec, err := openDormantPostgresSpec(input)
	if err != nil {
		return DormantPostgresRestore{}, err
	}
	if err := verifyDormantPostgresInode(
		spec.artifact.AuthorizedVolumeDir,
		spec.data.ComposeName,
		input.Adopted,
	); err != nil {
		return DormantPostgresRestore{}, err
	}
	if _, err := inspectPostgresRestoreNetwork(ctx, taskRunner, spec); err != nil {
		return DormantPostgresRestore{}, err
	}
	hash, err := dormantPostgresConfigHash(ctx, taskRunner, spec)
	if err != nil {
		return DormantPostgresRestore{}, err
	}
	ids, err := listDormantPostgresContainers(ctx, taskRunner, spec)
	if err != nil {
		return DormantPostgresRestore{}, err
	}
	if len(ids) == 0 && recordedID == "" {
		ids, err = createDormantPostgresRestore(ctx, taskRunner, spec, hash)
		if err != nil {
			return DormantPostgresRestore{}, err
		}
	}
	if len(ids) != 1 || recordedID != "" && ids[0] != recordedID {
		return DormantPostgresRestore{}, foreignDormantPostgresRestore()
	}
	if err := verifyDormantPostgresContainer(ctx, taskRunner, spec, ids[0], hash); err != nil {
		return DormantPostgresRestore{}, err
	}
	if err := verifyDormantPostgresInode(
		spec.artifact.AuthorizedVolumeDir,
		spec.data.ComposeName,
		input.Adopted,
	); err != nil {
		return DormantPostgresRestore{}, err
	}
	return DormantPostgresRestore{
		Input:          input.Plan.CandidateInput,
		ArtifactID:     spec.artifact.ArtifactId,
		ContainerID:    ids[0],
		LocalImageID:   spec.image,
		ConfigSHA256:   hash,
		DataVolumeID:   spec.data.VolumeId,
		DataDockerName: spec.data.DockerName,
		DataDevice:     input.Adopted.DataDevice,
		DataInode:      input.Adopted.DataInode,
	}, nil
}

func openDormantPostgresSpec(input DormantPostgresRestoreInput) (dormantPostgresSpec, error) {
	if input.Plan.Mode != backingchange.Direct ||
		(input.Plan.Operation != backingchange.RestoreInstance && input.Plan.Operation != backingchange.ReplaceWithDatabase) ||
		input.Adopted.DataInode == 0 {
		return dormantPostgresSpec{}, invalidDormantPostgresRestore()
	}
	runtime, err := executionplan.OpenBackingInstanceRuntime(input.RuntimeInput, input.Plan)
	if err != nil {
		return dormantPostgresSpec{}, err
	}
	artifact := runtime.GetCompose()
	network, err := selectedPostgresRestoreNetwork(artifact, artifact.GetServices()[0])
	if err != nil {
		return dormantPostgresSpec{}, err
	}
	return openDormantPostgresRuntimeSpec(input, runtime, network)
}

func openDormantPostgresRuntimeSpec(
	input DormantPostgresRestoreInput,
	runtime *agentpb.BackingInstanceRuntime,
	network string,
) (dormantPostgresSpec, error) {
	artifact := runtime.GetCompose()
	scope, err := environmentpath.Parse(input.VolumeRoot, artifact.AuthorizedVolumeDir)
	if err != nil || scope.ProjectKind != environmentpath.ProjectKindBacking ||
		scope.ProjectID != input.Plan.BackingProject ||
		scope.EnvironmentID != input.Plan.Environment ||
		!backingcatalog.ValidImage("postgres", "16", runtime.ImageReference) ||
		len(artifact.GetServices()) != 1 ||
		input.Adopted.DataInode == 0 ||
		input.Adopted.DataDevice == 0 {
		return dormantPostgresSpec{}, invalidDormantPostgresRestore()
	}
	dataIndex := slices.IndexFunc(artifact.GetVolumes(), func(volume *agentpb.ComposeVolume) bool {
		return volume.GetVolumeId() == input.Plan.CandidateVolume
	})
	if dataIndex < 0 {
		return dormantPostgresSpec{}, invalidDormantPostgresRestore()
	}
	service, data := artifact.Services[0], artifact.Volumes[dataIndex]
	if _, err := executionplan.OpenBackingPostgresTuning(artifact, service); err != nil {
		return dormantPostgresSpec{}, err
	}
	if data.VolumeId != input.Plan.CandidateVolume || data.VolumeId != input.Adopted.VolumeID ||
		data.DockerName != input.Adopted.DockerVolume ||
		data.ComposeName != "db-"+strings.ToLower(data.VolumeId) ||
		len(artifact.Networks) != 0 {
		return dormantPostgresSpec{}, invalidDormantPostgresRestore()
	}
	socket, err := postgres16protocol.SelectSocketVolume(artifact, service)
	if err != nil || socket == nil {
		return dormantPostgresSpec{}, invalidDormantPostgresRestore()
	}
	tools, err := postgres16protocol.ToolsDirectory(service.PostgresToolsImage)
	if err != nil {
		return dormantPostgresSpec{}, err
	}
	spec := dormantPostgresSpec{artifact: artifact, service: service, data: data, socket: socket, tools: tools,
		project: input.Plan.BackingProject, network: network,
		planID: input.Plan.ID, render: runtime.GetRenderGeneration(),
		image: "sha256:" + hex.EncodeToString(runtime.LocalImageIdSha256)}
	if len(artifact.GetVolumes()) > 1 {
		scoped := input.Plan.Operation == backingchange.ReplaceWithDatabase
		if !scoped && input.Plan.Operation != backingchange.RestoreInstance &&
			input.Plan.Operation != backingchange.ChangeRuntime {
			return dormantPostgresSpec{}, invalidDormantPostgresRestore()
		}
		spec.additionalVolumes, err = executionplan.BackingPostgresAdditionalVolumes(
			artifact,
			service,
			data.GetVolumeId(),
		)
		if err != nil {
			return dormantPostgresSpec{}, err
		}
		if scoped &&
			slices.ContainsFunc(spec.additionalVolumes, func(extra executionplan.BackingPostgresVolumeMount) bool {
				return !extra.ReadOnly
			}) {
			return dormantPostgresSpec{}, invalidDormantPostgresRestore()
		}
	}
	if !dormantPostgresMountsSealed(spec) {
		return dormantPostgresSpec{}, invalidDormantPostgresRestore()
	}
	return spec, nil
}

func dormantPostgresMountsSealed(spec dormantPostgresSpec) bool {
	var document struct {
		Include  []yaml.Node `yaml:"include"`
		Services map[string]struct {
			Volumes []struct {
				Target   string `yaml:"target"`
				Source   string `yaml:"source"`
				Type     string `yaml:"type"`
				ReadOnly bool   `yaml:"read_only"`
				Volume   struct {
					NoCopy  bool   `yaml:"nocopy"`
					Subpath string `yaml:"subpath"`
				} `yaml:"volume"`
				Bind struct {
					CreatePath bool `yaml:"create_host_path"`
				} `yaml:"bind"`
			} `yaml:"volumes"`
		} `yaml:"services"`
	}
	if yaml.Unmarshal(spec.artifact.CanonicalYaml, &document) != nil || len(document.Include) != 0 {
		return false
	}
	mounts := document.Services[spec.service.ComposeName].Volumes
	if len(mounts) != 3+len(spec.additionalVolumes) {
		return false
	}
	seen := make(map[string]bool, len(mounts))
	for _, mount := range mounts {
		if seen[mount.Target] || mount.Volume.Subpath != "" || mount.Bind.CreatePath {
			return false
		}
		seen[mount.Target] = true
		switch mount.Target {
		case postgresRestoreDataTarget:
			if mount.Source != spec.data.ComposeName || mount.Type != "volume" || !mount.Volume.NoCopy ||
				mount.ReadOnly {
				return false
			}
		case postgres16protocol.SocketDirectory:
			if mount.Source != postgres16protocol.SocketVolumeComposeName || mount.Type != "volume" ||
				!mount.Volume.NoCopy ||
				mount.ReadOnly {
				return false
			}
		case postgres16protocol.HelperDirectoryPath:
			if mount.Source != spec.tools || mount.Type != "bind" || !mount.ReadOnly {
				return false
			}
		default:
			if !slices.ContainsFunc(spec.additionalVolumes, func(extra executionplan.BackingPostgresVolumeMount) bool {
				return mount.Target == extra.Target && mount.Source == extra.Volume.GetComposeName() &&
					mount.Type == "volume" &&
					mount.Volume.NoCopy &&
					mount.ReadOnly == extra.ReadOnly
			}) {
				return false
			}
		}
	}
	return true
}

func createDormantPostgresRestore(
	ctx context.Context,
	taskRunner runner.Runner,
	spec dormantPostgresSpec,
	hash [sha256.Size]byte,
) ([]string, error) {
	if err := verifyDormantPostgresImage(ctx, taskRunner, spec); err != nil {
		return nil, err
	}
	if err := ensurePostgresSocketVolume(ctx, taskRunner, spec.socket, true); err != nil {
		return nil, err
	}
	if err := verifyPostgresRestoreAttachments(ctx, taskRunner, spec, ""); err != nil {
		return nil, err
	}
	storage := &agentpb.ComposeArtifact{AuthorizedVolumeDir: spec.artifact.GetAuthorizedVolumeDir(),
		ProjectName: spec.artifact.GetProjectName(), Volumes: []*agentpb.ComposeVolume{spec.data}}
	failure, err := ensureManagedComposeVolumes(ctx, taskRunner, storage)
	if err != nil {
		return nil, err
	}
	if failure != nil {
		return nil, foreignDormantPostgresRestore()
	}
	dispatchedAt := time.Now()
	result, err := runEntryCompose(
		ctx,
		taskRunner,
		spec.artifact,
		"up",
		"--no-start",
		"--no-deps",
		"--no-build",
		"--pull",
		"never",
		"--no-recreate",
		"--",
		spec.service.ComposeName,
	)
	clear(result.Stdout)
	if err != nil {
		return nil, err
	}
	ids, err := listDormantPostgresContainers(ctx, taskRunner, spec)
	if err != nil || len(ids) != 1 {
		return ids, err
	}
	if err := installNewDormantPostgresConfig(ctx, spec, ids[0], hash, dispatchedAt); err != nil {
		return nil, err
	}
	return ids, nil
}

func dormantPostgresConfigHash(
	ctx context.Context,
	taskRunner runner.Runner,
	spec dormantPostgresSpec,
) ([sha256.Size]byte, error) {
	return dormantDatabaseConfigHash(ctx, taskRunner, spec.artifact, spec.service.ComposeName)
}

func dormantDatabaseConfigHash(ctx context.Context, taskRunner runner.Runner, artifact *agentpb.ComposeArtifact,
	service string,
) ([sha256.Size]byte, error) {
	result, err := entryConsumerHash(ctx, taskRunner, artifact, service)
	if err != nil {
		return [sha256.Size]byte{}, err
	}
	defer clear(result.Stdout)
	fields := strings.Fields(string(result.Stdout))
	var hash [sha256.Size]byte
	if len(fields) != 2 || fields[0] != service || len(fields[1]) != hex.EncodedLen(len(hash)) {
		return [sha256.Size]byte{}, foreignDormantPostgresRestore()
	}
	if _, err := hex.Decode(hash[:], []byte(fields[1])); err != nil {
		return [sha256.Size]byte{}, foreignDormantPostgresRestore()
	}
	return hash, nil
}

func verifyDormantPostgresManagedVolume(ctx context.Context, taskRunner runner.Runner, spec dormantPostgresSpec) error {
	volume, exists, failure, err := inspectManagedComposeVolume(ctx, taskRunner, spec.data.DockerName)
	if err != nil {
		return err
	}
	device := filepath.Join(spec.artifact.AuthorizedVolumeDir, spec.data.ComposeName)
	if failure != nil || !exists || !managedVolumeMatches(volume, spec.data, device, spec.artifact.ProjectName) {
		return foreignDormantPostgresRestore()
	}
	return ensurePostgresSocketVolume(ctx, taskRunner, spec.socket, false)
}

func invalidDormantPostgresRestore() error {
	return errs.New(
		errs.KindValidationFailed,
		"postgres restore preparation requires its approved Direct runtime and adopted no-copy data volume",
	)
}

func foreignDormantPostgresRestore() error {
	return errs.New(errs.KindStateConflict, "postgres restore container is not the exact unstarted reviewed candidate")
}
