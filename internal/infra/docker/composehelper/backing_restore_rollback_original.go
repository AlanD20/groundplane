package composehelper

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/agentprotocol"
	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/imageref"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workloadimage"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type PostgresRollbackOriginalReadback struct {
	PostgresRollbackFencedPair
	OriginalImageID        string
	OriginalArtifactSHA256 string
}

// ReinspectDirectPostgresRollbackOriginal is a read-only observation under
// the already held rollback lifecycle claim. The caller authenticates the
// accepted FenceCurrent receipt and supplies only its exact observed pair.
func ReinspectDirectPostgresRollbackOriginal(
	ctx context.Context,
	taskRunner runner.Runner,
	input PostgresRollbackInspectionInput,
	originalApplied []byte,
	fenced PostgresRollbackFencedPair,
	agentID string,
) (PostgresRollbackOriginalReadback, error) {
	var zero PostgresRollbackOriginalReadback
	if ctx == nil || taskRunner == nil {
		return zero, invalidPostgresRollbackOriginalReadback()
	}
	if _, bounded := ctx.Deadline(); !bounded {
		return zero, invalidPostgresRollbackOriginalReadback()
	}
	prior, err := validateDirectPostgresRollbackInspection(input)
	if err != nil {
		return zero, err
	}
	artifact, digest, err := reopenPostgresRollbackAppliedArtifact(input, prior, originalApplied)
	if err != nil {
		return zero, err
	}
	socket, err := requirePostgresRollbackServingSocket(artifact)
	if err != nil {
		return zero, err
	}
	observer, err := localPostgresRollbackObserver(agentID, input.Restore.VolumeRoot)
	if err != nil {
		return zero, err
	}
	// The native Agent has the exact VolumeRoot bind. Compose cannot assume the
	// separate pinned helper's tmpfs working directory is mounted here.
	taskRunner = postgresRollbackAgentRunner{Runner: taskRunner}
	return reinspectPostgresRollbackOriginal(ctx, fenced, postgresRollbackOriginalReadbacks{
		// Replay-only reconciliation does not admit or dispatch either Docker action.
		pair: func(ctx context.Context) (PostgresRollbackFencedPair, error) {
			return FenceDirectPostgresRollbackCandidate(ctx, input, true, nil)
		},
		image: func(ctx context.Context) (string, error) {
			if err := inspectPostgresRollbackServingSocket(
				ctx,
				taskRunner,
				prior.Target.ContainerID,
				socket,
			); err != nil {
				return "", err
			}
			return readPostgresRollbackOriginalImage(ctx, taskRunner, prior.Target, artifact)
		},
		topology: func(ctx context.Context) error {
			return readPostgresRollbackClosedTopology(ctx, taskRunner, input, prior, observer, nil)
		},
	}, digest)
}

type postgresRollbackAgentRunner struct{ runner.Runner }

func (local postgresRollbackAgentRunner) Run(ctx context.Context, options runner.RunCmdOpts) (runner.Result, error) {
	if options.Name != DockerExecutable || options.Dir != WorkDirectory || !options.ReplaceEnv {
		return runner.Result{}, invalidPostgresRollbackOriginalReadback()
	}
	options.Dir = "/"
	return local.Runner.Run(ctx, options)
}

type postgresRollbackObserver struct{ AgentID, ContainerID, Hostname, Image, VolumeRoot string }

func localPostgresRollbackObserver(agentID, volumeRoot string) (postgresRollbackObserver, error) {
	hostname, err := os.Hostname()
	image := os.Getenv(agentprotocol.AgentImageEnv)
	if err != nil || hostname == "" || ids.Validate(ids.KindAgent, agentID) != nil || !imageref.IsDigestPinned(image) {
		return postgresRollbackObserver{}, invalidPostgresRollbackOriginalReadback()
	}
	mounts, err := os.Open("/proc/self/mountinfo")
	if err != nil {
		return postgresRollbackObserver{}, invalidPostgresRollbackOriginalReadback()
	}
	defer mounts.Close()
	container, err := postgresRollbackObserverContainer(mounts)
	if err != nil {
		return postgresRollbackObserver{}, err
	}
	return postgresRollbackObserver{
		AgentID:     agentID,
		ContainerID: container,
		Hostname:    hostname,
		Image:       image,
		VolumeRoot:  volumeRoot,
	}, nil
}

type postgresRollbackOriginalReadbacks struct {
	pair     func(context.Context) (PostgresRollbackFencedPair, error)
	image    func(context.Context) (string, error)
	topology func(context.Context) error
}

func reinspectPostgresRollbackOriginal(
	ctx context.Context,
	fenced PostgresRollbackFencedPair,
	read postgresRollbackOriginalReadbacks,
	artifactDigest string,
) (PostgresRollbackOriginalReadback, error) {
	var zero PostgresRollbackOriginalReadback
	if fenced.Original.ContainerID == fenced.Candidate.ContainerID || fenced.OriginalData == fenced.CandidateData ||
		!fenced.OriginalData.Valid() || !fenced.CandidateData.Valid() || !fenced.Original.Fenced() || !fenced.Candidate.Fenced() ||
		fenced.Original.Status != "exited" || fenced.Candidate.Status != "exited" || fenced.Original.ExitCode != 0 || fenced.Candidate.ExitCode != 0 {
		return zero, invalidPostgresRollbackOriginalReadback()
	}
	checkPair := func() error {
		observed, err := read.pair(ctx)
		if err != nil {
			return err
		}
		if !samePostgresRollbackFencedPair(fenced, observed) {
			return invalidPostgresRollbackOriginalReadback()
		}
		return read.topology(ctx)
	}
	if err := checkPair(); err != nil {
		return zero, err
	}
	imageID, err := read.image(ctx)
	if err != nil {
		return zero, err
	}
	if err := checkPair(); err != nil {
		return zero, err
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	return PostgresRollbackOriginalReadback{
		PostgresRollbackFencedPair: fenced,
		OriginalImageID:            imageID,
		OriginalArtifactSHA256:     artifactDigest,
	}, nil
}

func samePostgresRollbackFencedPair(expected, actual PostgresRollbackFencedPair) bool {
	actual.Original.StartedAt, actual.Original.FinishedAt = actual.Original.StartedAt.UTC(), actual.Original.FinishedAt.UTC()
	actual.Candidate.StartedAt, actual.Candidate.FinishedAt = actual.Candidate.StartedAt.UTC(), actual.Candidate.FinishedAt.UTC()
	expected.Original.StartedAt, expected.Original.FinishedAt = expected.Original.StartedAt.UTC(), expected.Original.FinishedAt.UTC()
	expected.Candidate.StartedAt, expected.Candidate.FinishedAt = expected.Candidate.StartedAt.UTC(), expected.Candidate.FinishedAt.UTC()
	return expected == actual
}

func reopenPostgresRollbackAppliedArtifact(input PostgresRollbackInspectionInput, prior backingchange.DirectPredecessor,
	originalApplied []byte,
) (*agentpb.ComposeArtifact, string, error) {
	if len(originalApplied) == 0 || len(originalApplied) > executionplan.MaximumPlanBytes ||
		input.Restore.Plan.PriorRuntime == nil {
		return nil, "", invalidPostgresRollbackOriginalReadback()
	}
	var original agentpb.ComposeArtifact
	if proto.Unmarshal(originalApplied, &original) != nil {
		return nil, "", invalidPostgresRollbackOriginalReadback()
	}
	digest := sha256.Sum256(originalApplied)
	digestText := hex.EncodeToString(digest[:])
	if digestText != prior.AppliedArtifactSHA256 || original.ArtifactId != prior.AppliedArtifactID {
		return nil, "", invalidPostgresRollbackOriginalReadback()
	}
	approved := *input.Restore.Plan.PriorRuntime
	canonical, reference, err := executionplan.CaptureBackingInstancePredecessor(
		approved.ID,
		input.Restore.VolumeRoot,
		executionplan.BackingInstancePredecessorCapture{
			Target:            prior.Target,
			HostID:            prior.HostID,
			ServingRevision:   prior.ServingRevision,
			ConsumerNetworkID: prior.ConsumerNetworkID,
			Applied:           &original,
		},
	)
	if err != nil || input.Restore.Plan.Operation != backingchange.ChangeRuntime && reference != approved ||
		!bytes.Equal(canonical, input.PriorInput) {
		return nil, "", invalidPostgresRollbackOriginalReadback()
	}
	return &original, digestText, nil
}

func readPostgresRollbackOriginalImage(ctx context.Context, taskRunner runner.Runner, target backingchange.FenceTarget,
	artifact *agentpb.ComposeArtifact,
) (string, error) {
	if len(artifact.GetVolumes()) > 1 {
		if err := verifyPostgresRetainedAdditionalVolumes(ctx, taskRunner, artifact, target); err != nil {
			return "", err
		}
	}
	hash, err := dormantPostgresConfigHash(
		ctx,
		taskRunner,
		dormantPostgresSpec{artifact: artifact, service: artifact.Services[0]},
	)
	if err != nil {
		return "", err
	}
	const format = `{"id":{{json .Id}},"image":{{json .Image}},"hash":{{json (index .Config.Labels "com.docker.compose.config-hash")}}}`
	observed, err := runEntryCommand(ctx, taskRunner, runner.RunCmdOpts{Name: DockerExecutable,
		Args: []string{"container", "inspect", "--format", format, target.ContainerID}})
	if err != nil {
		return "", err
	}
	defer clear(observed.Stdout)
	var local struct{ ID, Image, Hash string }
	if json.Unmarshal(observed.Stdout, &local) != nil || local.ID != target.ContainerID ||
		local.Image != target.ImageID ||
		local.Hash != hex.EncodeToString(hash[:]) {
		return "", invalidPostgresRollbackOriginalReadback()
	}
	if err := verifyPostgresRuntimeSettings(ctx, artifact, artifact.Services[0], target.ContainerID); err != nil {
		return "", err
	}
	image, err := runEntryCommand(ctx, taskRunner, runner.RunCmdOpts{Name: DockerExecutable,
		Args: []string{"image", "inspect", "--format", "{{.Id}}", local.Image}})
	if err != nil {
		return "", err
	}
	defer clear(image.Stdout)
	if strings.TrimSpace(string(image.Stdout)) != local.Image {
		return "", invalidPostgresRollbackOriginalReadback()
	}
	return local.Image, nil
}

func invalidPostgresRollbackOriginalReadback() error {
	return errs.New(
		errs.KindStateConflict,
		"PostgreSQL rollback original does not match the retained configuration, image or fenced runtime pair",
	)
}

func readPostgresRollbackClosedTopology(
	ctx context.Context,
	taskRunner runner.Runner,
	input PostgresRollbackInspectionInput,
	prior backingchange.DirectPredecessor,
	observer postgresRollbackObserver,
	activeOriginal *backingfence.PostgresRollbackStartedOriginal,
) error {
	started := input.Serving.Observation.Candidate
	spec, err := openPostgresRollbackCandidateSpec(input)
	if err != nil {
		return err
	}
	consumerName, err := networkname.New(prior.ConsumerNetworkID)
	if err != nil || consumerName != spec.network {
		return invalidPostgresRollbackOriginalReadback()
	}
	oldVolume := "gp_vol_" + strings.ToLower(prior.Target.DataVolumeID)
	originalVolume, err := readPostgresRollbackVolume(
		ctx,
		taskRunner,
		prior.AuthorizedVolumeDirectory,
		prior.Target.DataVolumeKey,
		oldVolume,
	)
	if err != nil {
		return err
	}
	candidateVolume, err := readPostgresRollbackVolume(
		ctx,
		taskRunner,
		prior.AuthorizedVolumeDirectory,
		spec.data.GetComposeName(),
		started.Prepared.DataDockerName,
	)
	if err != nil {
		return err
	}
	list, err := runEntryCommand(ctx, taskRunner, runner.RunCmdOpts{Name: DockerExecutable,
		Args: []string{"container", "ls", "--all", "--quiet", "--no-trunc"}})
	if err != nil {
		return err
	}
	defer clear(list.Stdout)
	ids := strings.Fields(string(list.Stdout))
	const maxContainers = 384
	if len(ids) < 2 || len(ids) > maxContainers {
		return invalidPostgresRollbackOriginalReadback()
	}
	for _, id := range ids {
		if !workloadimage.LocalIDValid("sha256:" + id) {
			return invalidPostgresRollbackOriginalReadback()
		}
	}
	const format = `{"ID":{{json .Id}},"Name":{{json .Name}},` +
		`"AgentID":{{json (index .Config.Labels "com.groundplane.agent-id")}},"Hostname":{{json .Config.Hostname}},` +
		`"Image":{{json .Config.Image}},"Mode":{{json .HostConfig.NetworkMode}},"Running":{{json .State.Running}},` +
		`"Kind":{{json (index .Config.Labels "com.groundplane.kind")}},"Managed":{{json (index .Config.Labels "com.groundplane.managed")}},` +
		`"ProjectID":{{json (index .Config.Labels "com.groundplane.project-id")}},` +
		`"EnvironmentID":{{json (index .Config.Labels "com.groundplane.environment-id")}},` +
		`"ServiceID":{{json (index .Config.Labels "com.groundplane.service-id")}},` +
		`"Networks":{{json .NetworkSettings.Networks}},"Mounts":{{json .Mounts}}}`
	result, err := runEntryCommand(ctx, taskRunner, runner.RunCmdOpts{Name: DockerExecutable,
		Args: append([]string{"container", "inspect", "--format", format}, ids...), CaptureLimitBytes: 1024 * 1024})
	if err != nil {
		return err
	}
	defer clear(result.Stdout)
	var members []postgresRollbackTopologyMember
	for _, line := range bytes.Split(bytes.TrimSpace(result.Stdout), []byte{'\n'}) {
		var member postgresRollbackTopologyMember
		if json.Unmarshal(line, &member) != nil {
			return invalidPostgresRollbackOriginalReadback()
		}
		members = append(members, member)
	}
	if activeOriginal == nil && input.OriginalReplicationFence != nil {
		private := input.OriginalReplicationFence.Intent.Private
		name, err := networkname.New(private.Network)
		if err != nil {
			return err
		}
		for i := range members {
			member := &members[i]
			if member.ID != prior.Target.ContainerID {
				continue
			}
			if endpoint, configured := member.Networks[name]; configured {
				if member.Running || endpoint.NetworkID != private.NetworkID || endpoint.EndpointID != "" ||
					endpoint.IPAddress != "" || endpoint.GlobalIPv6Address != "" || len(member.Networks) != 1 {
					return invalidPostgresRollbackOriginalReadback()
				}
				// The retained, stopped source can still have the exact private
				// bridge configured. It has no endpoint or ability to write.
				delete(member.Networks, name)
			}
		}
	}
	return validatePostgresRollbackTopology(
		ids,
		members,
		prior.Target,
		started,
		consumerName,
		originalVolume,
		candidateVolume,
		observer,
		activeOriginal,
	)
}

type postgresRollbackTopologyMember struct {
	ID, Name, ProjectID, EnvironmentID, ServiceID string
	AgentID, Hostname, Image, Mode, Kind, Managed string
	Running                                       bool
	Networks                                      map[string]struct {
		NetworkID, EndpointID, IPAddress, GlobalIPv6Address string
		Aliases, DNSNames                                   []string
	}
	Mounts []struct {
		Name, Source, Destination, Type string
		RW                              bool
	}
}

type postgresRollbackVolume struct{ Name, Device, Mountpoint, Driver string }

func readPostgresRollbackVolume(
	ctx context.Context,
	taskRunner runner.Runner,
	dir, key, name string,
) (postgresRollbackVolume, error) {
	const format = `{"name":{{json .Name}},"driver":{{json .Driver}},"device":{{json (index .Options "device")}},"mountpoint":{{json .Mountpoint}}}`
	result, err := runEntryCommand(ctx, taskRunner, runner.RunCmdOpts{Name: DockerExecutable,
		Args: []string{"volume", "inspect", "--format", format, name}})
	if err != nil {
		return postgresRollbackVolume{}, err
	}
	defer clear(result.Stdout)
	var observed postgresRollbackVolume
	if json.Unmarshal(result.Stdout, &observed) != nil || observed.Name != name || observed.Driver != "local" ||
		observed.Device != filepath.Join(
			dir,
			key,
		) || !filepath.IsAbs(observed.Mountpoint) || observed.Mountpoint != filepath.Clean(observed.Mountpoint) {
		return postgresRollbackVolume{}, invalidPostgresRollbackOriginalReadback()
	}
	return observed, nil
}

func validatePostgresRollbackTopology(
	ids []string,
	members []postgresRollbackTopologyMember,
	original backingchange.FenceTarget,
	candidate StartedPostgresRestore,
	consumerName string,
	oldVolume, candidateVolume postgresRollbackVolume,
	observer postgresRollbackObserver,
	activeOriginal *backingfence.PostgresRollbackStartedOriginal,
) error {
	if len(members) != len(ids) {
		return invalidPostgresRollbackOriginalReadback()
	}
	seen := make(map[string]bool, len(members))
	if oldVolume.Name == candidateVolume.Name ||
		postgresRollbackOverlapsPath(oldVolume.Device, candidateVolume.Device) ||
		postgresRollbackOverlapsPath(oldVolume.Mountpoint, candidateVolume.Mountpoint) ||
		postgresRollbackOverlapsPath(oldVolume.Mountpoint, candidateVolume.Device) ||
		postgresRollbackOverlapsPath(candidateVolume.Mountpoint, oldVolume.Device) {
		return invalidPostgresRollbackOriginalReadback()
	}
	alias := backingendpoint.New(original.ServiceID)
	observerFound := false
	for index, member := range members {
		if member.ID != ids[index] || seen[member.ID] {
			return invalidPostgresRollbackOriginalReadback()
		}
		seen[member.ID] = true
		exactObserver := exactDormantRetirementObserver(member, observer)
		observerFound = observerFound || exactObserver
		allowed := member.ID == original.ContainerID || member.ID == candidate.Prepared.ContainerID
		if !allowed &&
			(member.ProjectID == original.ProjectID || member.EnvironmentID == original.EnvironmentID || member.ServiceID == original.ServiceID) {
			return invalidPostgresRollbackOriginalReadback()
		}
		if member.ID == original.ContainerID && activeOriginal != nil {
			endpoint, attached := member.Networks[consumerName]
			if activeOriginal.ContainerID != original.ContainerID || !member.Running || len(member.Networks) != 1 ||
				!attached ||
				endpoint.NetworkID != candidate.NetworkID ||
				endpoint.NetworkID != activeOriginal.NetworkID ||
				endpoint.EndpointID != activeOriginal.EndpointID ||
				endpoint.IPAddress != activeOriginal.Address.String() ||
				endpoint.GlobalIPv6Address != "" ||
				!slices.Contains(endpoint.Aliases, alias) {
				return invalidPostgresRollbackOriginalReadback()
			}
		} else if allowed && member.Running {
			return invalidPostgresRollbackOriginalReadback()
		}
		for name, endpoint := range member.Networks {
			if name != consumerName && endpoint.NetworkID != candidate.NetworkID {
				if allowed {
					return invalidPostgresRollbackOriginalReadback()
				}
				continue
			}
			if allowed {
				if member.ID == original.ContainerID && activeOriginal != nil {
					continue
				}
				if endpoint.EndpointID != "" || endpoint.IPAddress != "" || endpoint.GlobalIPv6Address != "" {
					return invalidPostgresRollbackOriginalReadback()
				}
				continue
			}
			if matchesPostgresRollbackAlias(member.Name, alias) {
				return invalidPostgresRollbackOriginalReadback()
			}
			for _, name := range append(endpoint.Aliases, endpoint.DNSNames...) {
				if matchesPostgresRollbackAlias(name, alias) {
					return invalidPostgresRollbackOriginalReadback()
				}
			}
		}
		for _, mount := range member.Mounts {
			if exactObserver && mount.Type == "bind" && mount.RW && mount.Source == observer.VolumeRoot &&
				mount.Destination == observer.VolumeRoot {
				continue
			}
			usesOld := mount.Name == oldVolume.Name || postgresRollbackOverlapsPath(mount.Source, oldVolume.Device) ||
				postgresRollbackOverlapsPath(mount.Source, oldVolume.Mountpoint)
			usesCandidate := mount.Name == candidateVolume.Name ||
				postgresRollbackOverlapsPath(mount.Source, candidateVolume.Device) ||
				postgresRollbackOverlapsPath(mount.Source, candidateVolume.Mountpoint)
			if (allowed || mount.RW) &&
				(usesOld && member.ID != original.ContainerID || usesCandidate && member.ID != candidate.Prepared.ContainerID) {
				return invalidPostgresRollbackOriginalReadback()
			}
		}
	}
	if !observerFound || !seen[original.ContainerID] || !seen[candidate.Prepared.ContainerID] {
		return invalidPostgresRollbackOriginalReadback()
	}
	return nil
}

func matchesPostgresRollbackAlias(value, alias string) bool {
	return strings.EqualFold(strings.TrimSuffix(strings.TrimPrefix(value, "/"), "."), alias)
}

func postgresRollbackOverlapsPath(source, selected string) bool {
	if !filepath.IsAbs(source) {
		return false
	}
	source = filepath.Clean(source)
	return source == selected || strings.HasPrefix(source, strings.TrimSuffix(selected, "/")+"/") ||
		strings.HasPrefix(selected, strings.TrimSuffix(source, "/")+"/")
}
