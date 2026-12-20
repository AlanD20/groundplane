package executionplan

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"path"
	"slices"
	"strconv"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/backingcatalog"
	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/jcs"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
	"gopkg.in/yaml.v3"
)

const maximumBackingPredecessorBytes = 4 * 1024

type BackingInstancePredecessorCapture struct {
	Target            backingchange.FenceTarget
	HostID            string
	ServingRevision   int64
	ConsumerNetworkID string
	Applied           *agentpb.ComposeArtifact
}

// CaptureBackingInstancePredecessor seals observations from the current host
// together with the exact revision and artifact selected by the Controller.
// The applied Compose data mount supplies the immutable volume key. No runtime
// configuration bytes enter the proof or its public-facing review.
func CaptureBackingInstancePredecessor(
	inputID, volumeRoot string,
	capture BackingInstancePredecessorCapture,
) ([]byte, workexecution.Input, error) {
	target, applied := capture.Target, capture.Applied
	if applied.GetOwnerKind() != agentpb.ComposeOwnerKind_COMPOSE_OWNER_KIND_ENVIRONMENT ||
		applied.GetOwnerId() != target.EnvironmentID ||
		len(applied.GetServices()) != 1 ||
		ValidateCapturedArtifact(target.AppliedPlanID, target.RenderGeneration, applied) != nil {
		return nil, workexecution.Input{}, invalidBackingInstancePredecessor()
	}
	service := applied.GetServices()[0]
	if service.GetServiceId() != target.ServiceID || service.GetComposeName() != target.ComposeName ||
		service.GetExpectedReplicas() != 1 ||
		service.GetOwnerComponentId() != "" ||
		(service.GetRole() != agentpb.ComposeServiceRole_COMPOSE_SERVICE_ROLE_UNSPECIFIED &&
			service.GetRole() != agentpb.ComposeServiceRole_COMPOSE_SERVICE_ROLE_RECREATE_SINGLETON) ||
		!predecessorLabelsMatch(service.GetExpectedLabels(), target) ||
		!predecessorLocalImageMatches(service, target) {
		return nil, workexecution.Input{}, invalidBackingInstancePredecessor()
	}
	key, err := capturePredecessorDataKey(target, applied, capture.ConsumerNetworkID, true)
	if err != nil {
		return nil, workexecution.Input{}, err
	}
	target.DataVolumeKey, target.StartedAt = key, target.StartedAt.UTC()
	// Retain the identity of the complete applied artifact, not just its YAML.
	artifactBytes, err := (proto.MarshalOptions{Deterministic: true}).Marshal(applied)
	if err != nil {
		return nil, workexecution.Input{}, errs.Wrap(errs.KindInternal, err)
	}
	digest := sha256.Sum256(artifactBytes)
	clear(artifactBytes)
	proof := backingchange.DirectPredecessor{
		Target: target, HostID: capture.HostID, ServingRevision: capture.ServingRevision,
		AppliedArtifactID: applied.ArtifactId, AppliedArtifactSHA256: hex.EncodeToString(digest[:]),
		ConsumerNetworkID: capture.ConsumerNetworkID, AuthorizedVolumeDirectory: applied.AuthorizedVolumeDir,
	}
	encoded, err := canonicalBackingPredecessor(proof, volumeRoot)
	if err != nil {
		return nil, workexecution.Input{}, err
	}
	reference := instanceRestoreArtifactReference(inputID, encoded)
	if err := reference.Validate(); err != nil {
		return nil, workexecution.Input{}, err
	}
	return encoded, reference, nil
}

func OpenBackingInstancePredecessor(
	encoded []byte,
	plan backingchange.Plan,
	hostID, volumeRoot string,
) (backingchange.DirectPredecessor, error) {
	var proof backingchange.DirectPredecessor
	if plan.Validate() != nil ||
		(plan.Operation != backingchange.RestoreInstance && plan.Operation != backingchange.ReplaceWithDatabase) ||
		plan.Mode != backingchange.Direct ||
		plan.PriorRuntime == nil ||
		len(encoded) == 0 ||
		len(encoded) > maximumBackingPredecessorBytes ||
		instanceRestoreArtifactReference(plan.PriorRuntime.ID, encoded) != *plan.PriorRuntime ||
		json.Unmarshal(encoded, &proof) != nil {
		return backingchange.DirectPredecessor{}, invalidBackingInstancePredecessor()
	}
	canonical, err := canonicalBackingPredecessor(proof, volumeRoot)
	if err != nil || !bytes.Equal(canonical, encoded) || proof.HostID != hostID ||
		proof.Target.ProjectID != plan.BackingProject ||
		proof.Target.EnvironmentID != plan.Environment ||
		proof.Target.ServiceID != plan.Service ||
		proof.Target.DataVolumeID != plan.PriorVolume {
		return backingchange.DirectPredecessor{}, invalidBackingInstancePredecessor()
	}
	return proof, nil
}

func EncodePostgresRollbackOriginalPredecessor(
	proof backingchange.DirectPredecessor,
	volumeRoot string,
) ([]byte, error) {
	return canonicalBackingPredecessor(proof, volumeRoot)
}

func OpenPostgresRollbackOriginalPredecessor(encoded []byte, forward backingchange.Plan, hostID, volumeRoot string,
	expected backingchange.DirectPredecessor, replication *backingchange.PostgresReplicationRuntimePin,
) (backingchange.DirectPredecessor, error) {
	var zero backingchange.DirectPredecessor
	if forward.Validate() != nil || forward.Mode != backingchange.Direct || forward.PriorRuntime == nil ||
		expected.HostID != hostID || expected.Target.Engine != backingchange.Postgres ||
		expected.Target.ProjectID != forward.BackingProject || expected.Target.EnvironmentID != forward.Environment ||
		expected.Target.ServiceID != forward.Service || expected.Target.DataVolumeID != forward.PriorVolume {
		return zero, invalidBackingInstancePredecessor()
	}
	canonical, err := canonicalBackingPredecessor(expected, volumeRoot)
	if err != nil || !bytes.Equal(canonical, encoded) {
		return zero, invalidBackingInstancePredecessor()
	}
	switch forward.Operation {
	case backingchange.RestoreInstance, backingchange.ReplaceWithDatabase:
		if replication == nil &&
			instanceRestoreArtifactReference(forward.PriorRuntime.ID, canonical) == *forward.PriorRuntime {
			return expected, nil
		}
	case backingchange.ChangeRuntime:
		if replication != nil && replication.Target == expected.Target {
			ref, err := replication.Reference(forward.PriorRuntime.ID)
			if err == nil && ref.Runtime == *forward.PriorRuntime && ref.VolumeID == forward.PriorVolume {
				return expected, nil
			}
		}
	}
	return zero, invalidBackingInstancePredecessor()
}

func OpenPostgresRollbackOriginalPredecessorFromVolumeDirectory(
	encoded []byte,
	forward backingchange.Plan,
	hostID, authorityDir string,
	expected backingchange.DirectPredecessor,
	replication *backingchange.PostgresReplicationRuntimePin,
) (backingchange.DirectPredecessor, error) {
	root, err := backingInstanceVolumeRoot(forward, authorityDir)
	if err != nil {
		return backingchange.DirectPredecessor{}, err
	}
	return OpenPostgresRollbackOriginalPredecessor(encoded, forward, hostID, root, expected, replication)
}

func canonicalBackingPredecessor(proof backingchange.DirectPredecessor, volumeRoot string) ([]byte, error) {
	if err := proof.Validate(volumeRoot); err != nil {
		return nil, err
	}
	raw, err := json.Marshal(proof)
	if err != nil {
		return nil, errs.Wrap(errs.KindInternal, err)
	}
	canonical, err := jcs.Canonicalize(raw)
	if err != nil {
		return nil, err
	}
	if len(canonical) > maximumBackingPredecessorBytes {
		return nil, invalidBackingInstancePredecessor()
	}
	return canonical, nil
}

func predecessorLabelsMatch(labels []*agentpb.LabelPair, target backingchange.FenceTarget) bool {
	for _, label := range labels {
		switch label.GetKey() {
		case labelProjectID:
			if label.GetValue() != target.ProjectID {
				return false
			}
		case labelTenantID:
			return false
		}
	}
	return slices.ContainsFunc(labels, func(label *agentpb.LabelPair) bool { return label.GetKey() == labelProjectID })
}

func predecessorLocalImageMatches(service *agentpb.ComposeService, target backingchange.FenceTarget) bool {
	if service.GetImageReference() == target.ImageID {
		return true
	}
	if !validManagedComposeImage(service) {
		return false
	}
	version := "8.4"
	if target.Engine == backingchange.Postgres {
		version = "16"
	}
	selected := service.GetImageRepository() + ":" + service.GetImageSelectedTag() + "@sha256:" + hex.EncodeToString(
		service.GetImageChildDigest(),
	)
	return backingcatalog.ValidImage(string(target.Engine), version, selected) &&
		(target.ImageID == "sha256:"+hex.EncodeToString(service.GetImageConfigDigest()) ||
			target.ImageID == "sha256:"+hex.EncodeToString(service.GetImageChildDigest()))
}

// ValidateDirectBackingStorage checks the applied network alias and managed
// data mount when an independent positive census finds no running predecessor.
// The capture path verifies the observed restart policy separately.
func ValidateDirectBackingStorage(
	target backingchange.FenceTarget,
	applied *agentpb.ComposeArtifact,
	networkID string,
) error {
	_, err := capturePredecessorDataKey(target, applied, networkID, false)
	return err
}

func capturePredecessorDataKey(target backingchange.FenceTarget, applied *agentpb.ComposeArtifact, networkID string,
	requireObservedRestart bool,
) (string, error) {
	var document struct {
		Services map[string]struct {
			Image       string      `yaml:"image"`
			Restart     string      `yaml:"restart"`
			NetworkMode string      `yaml:"network_mode"`
			Ports       []yaml.Node `yaml:"ports"`
			Networks    map[string]struct {
				Aliases []string `yaml:"aliases"`
			} `yaml:"networks"`
			Volumes []struct {
				Type     string `yaml:"type"`
				Source   string `yaml:"source"`
				Target   string `yaml:"target"`
				ReadOnly bool   `yaml:"read_only"`
				Options  struct {
					Subpath string `yaml:"subpath"`
				} `yaml:"volume"`
			} `yaml:"volumes"`
		} `yaml:"services"`
		Networks map[string]struct {
			Name string `yaml:"name"`
		} `yaml:"networks"`
		Volumes map[string]struct {
			Name       string            `yaml:"name"`
			Driver     string            `yaml:"driver"`
			DriverOpts map[string]string `yaml:"driver_opts"`
		} `yaml:"volumes"`
	}
	if yaml.Unmarshal(applied.CanonicalYaml, &document) != nil || len(document.Services) != 1 ||
		len(document.Networks) != 1 {
		return "", invalidBackingInstancePredecessor()
	}
	if target.Engine == backingchange.Postgres {
		if len(applied.GetServices()) != 1 {
			return "", invalidBackingInstancePredecessor()
		}
		if _, err := OpenBackingPostgresTuning(applied, applied.GetServices()[0]); err != nil {
			return "", invalidBackingInstancePredecessor()
		}
	}
	workload := document.Services[target.ComposeName]
	if len(workload.Networks) != 1 || workload.NetworkMode != "" || len(workload.Ports) != 0 ||
		(workload.Image != target.ImageID && workload.Image != applied.Services[0].GetImageReference()) ||
		requireObservedRestart && !predecessorRestartMatches(workload.Restart, target.RestartPolicy) {
		return "", invalidBackingInstancePredecessor()
	}
	network, err := networkname.New(networkID)
	if err != nil {
		return "", err
	}
	for name, attachment := range workload.Networks {
		if document.Networks[name].Name != network ||
			!slices.Contains(attachment.Aliases, backingendpoint.New(target.ServiceID)) {
			return "", invalidBackingInstancePredecessor()
		}
	}
	dataPath := target.Engine.DataPath()
	if dataPath == "" {
		return "", invalidBackingInstancePredecessor()
	}
	key := ""
	for _, mount := range workload.Volumes {
		clean := path.Clean(mount.Target)
		if clean != dataPath {
			if clean == "/" || strings.HasPrefix(clean, dataPath+"/") || strings.HasPrefix(dataPath, clean+"/") {
				return "", invalidBackingInstancePredecessor()
			}
			continue
		}
		if key != "" || mount.Target != dataPath || mount.Source == "" || mount.Type != "volume" || mount.ReadOnly ||
			mount.Options.Subpath != "" {
			return "", invalidBackingInstancePredecessor()
		}
		key = mount.Source
	}
	physicalName := "gp_vol_" + strings.ToLower(target.DataVolumeID)
	volume := document.Volumes[key]
	if key == "" || (target.DataVolumeKey != "" && target.DataVolumeKey != key) || volume.Name != physicalName ||
		volume.Driver != "local" ||
		len(volume.DriverOpts) != 3 ||
		volume.DriverOpts["type"] != "none" ||
		volume.DriverOpts["o"] != "bind" ||
		volume.DriverOpts["device"] != path.Join(applied.AuthorizedVolumeDir, key) ||
		!slices.ContainsFunc(applied.Volumes, func(volume *agentpb.ComposeVolume) bool {
			return volume.GetVolumeId() == target.DataVolumeID && volume.GetComposeName() == key &&
				volume.GetDockerName() == physicalName &&
				predecessorLabelsMatch(volume.GetExpectedLabels(), target)
		}) {
		return "", invalidBackingInstancePredecessor()
	}
	return key, nil
}

func predecessorRestartMatches(value string, policy backingchange.RestartPolicy) bool {
	name, count, hasCount := strings.Cut(value, ":")
	if name == "" {
		name = "no"
	}
	if policy.Name == "" {
		policy.Name = "no"
	}
	if name != policy.Name {
		return false
	}
	if !hasCount {
		return policy.MaximumRetryCount == 0
	}
	maximum, err := strconv.Atoi(count)
	return name == "on-failure" && err == nil && maximum == policy.MaximumRetryCount
}

func invalidBackingInstancePredecessor() error {
	return errs.New(
		errs.KindStateConflict,
		"Direct restore predecessor differs from its sealed applied runtime or storage",
	)
}
