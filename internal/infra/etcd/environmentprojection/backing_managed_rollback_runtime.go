package environmentprojection

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"path"
	"slices"
	"strings"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingruntimefact"
	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"gopkg.in/yaml.v3"
)

const BackingManagedPostgresRollbackServingKind = "backing-change-managed-postgres-rollback-serving"

type BackingManagedPostgresRollbackServingWitness struct {
	Attempt     BackingPostgresRollbackAttempt                          `json:"attempt"`
	Observation executionplan.ManagedPostgresRollbackServingObservation `json:"observation"`
	RecordedAt  time.Time                                               `json:"recorded_at"`
}

func EncodeBackingManagedPostgresRollbackServingWitness(
	witness BackingManagedPostgresRollbackServingWitness,
) ([]byte, error) {
	return recordcodec.Encode(BackingManagedPostgresRollbackServingKind, witness)
}

type BackingManagedPostgresRollbackRuntimeReceipt struct {
	TaskCreatedAt time.Time                                       `json:"task_created_at"`
	Assignment    executionplan.ManagedPostgresRollbackAssignment `json:"assignment"`
}

func NewBackingManagedPostgresRollbackReceipt(
	retainedArtifact []byte,
	managedReleaseSHA256 string,
	terminal workexecution.Attempt,
	checkpoint workexecution.Checkpoint,
	proof BackingManagedPostgresRollbackRuntimeReceipt,
) (*BackingRuntimeReceipt, error) {
	if terminal.FinishedAt == nil {
		return nil, invalidBackingRuntime()
	}
	original := proof.Assignment.Original
	source := BackingRuntimeReceipt{
		ServiceID:            original.ServiceID,
		Adapter:              "postgres",
		ArtifactSHA256:       original.PrimaryArtifactSHA256,
		LocalImageID:         original.Primary.ImageID,
		ManagedReleaseSHA256: managedReleaseSHA256,
		Attempt:              terminal,
		Checkpoint:           checkpoint,
		RenderGeneration:     original.Primary.RenderGeneration,
		AcknowledgedAt:       *terminal.FinishedAt,
		ManagedRollback:      &proof,
	}
	if _, _, err := SelectBackingManagedPostgresRollbackRuntime(source, retainedArtifact); err != nil {
		return nil, err
	}
	return CloneBackingRuntimeReceipt(&source), nil
}

// SelectBackingManagedPostgresRollbackRuntime independently reopens the exact
// native serving receipt and old physical artifact. The logical Service and
// aggregate desired generation do not determine the physical workload labels.
func SelectBackingManagedPostgresRollbackRuntime(
	source BackingRuntimeReceipt,
	retainedArtifact []byte,
) (*agentpb.ComposeArtifact, *agentpb.ComposeService, error) {
	proof, terminal, checkpoint := source.ManagedRollback, source.Attempt, source.Checkpoint
	if proof == nil || backingRuntimeKinds(source) != 1 ||
		source.Adapter != "postgres" || !recordcodec.ValidSHA256(source.ManagedReleaseSHA256) || terminal.Validate() != nil ||
		terminal.Direction != workexecution.Forward || terminal.Executor.Executor != workexecution.Agent || terminal.Outcome != workexecution.Succeeded ||
		terminal.StartedAt == nil || terminal.FinishedAt == nil || terminal.Result == nil || !terminal.FinishedAt.Equal(source.AcknowledgedAt) ||
		!recordcodec.IsCanonicalUTC(proof.TaskCreatedAt) || proof.TaskCreatedAt.After(terminal.AssignedAt) ||
		checkpoint.AttemptID != terminal.ID || checkpoint.Sequence != 5 ||
		checkpoint.StageID != ids.DeriveAt(
			ids.KindStep,
			proof.TaskCreatedAt,
			terminal.TaskID,
			"backing-rollback/"+string(change.VerifyOriginalServing),
		) ||
		!recordcodec.IsCanonicalUTC(checkpoint.RecordedAt) || checkpoint.RecordedAt.Before(*terminal.StartedAt) ||
		checkpoint.RecordedAt.After(source.AcknowledgedAt) {
		return nil, nil, invalidBackingRuntime()
	}
	snapshot, serving := proof.Assignment, proof.Assignment.Serving
	original := snapshot.Original
	if serving == nil || snapshot.ServingProof != checkpoint.Evidence || checkpoint.Evidence != *terminal.Result ||
		source.ServiceID != original.ServiceID || original.HostID != terminal.Executor.HostID ||
		source.RenderGeneration != original.Primary.RenderGeneration || source.LocalImageID != original.Primary.ImageID ||
		source.ArtifactSHA256 != original.PrimaryArtifactSHA256 || checkpoint.RecordedAt.Before(serving.Readback.ObservedAt) {
		return nil, nil, invalidBackingRuntime()
	}
	running := terminal
	running.FinishedAt, running.Result, running.Outcome = nil, nil, ""
	if !executionplan.ValidManagedPostgresRollbackServingRecordTime(running, *serving, checkpoint.RecordedAt) {
		return nil, nil, invalidBackingRuntime()
	}
	wire, err := executionplan.EncodeManagedPostgresRollbackAssignment(running, snapshot)
	if err != nil {
		return nil, nil, err
	}
	defer clear(wire.ManagedPostgresRollback)
	if _, _, err := executionplan.OpenManagedPostgresRollbackAssignment(wire, running.Executor); err != nil {
		return nil, nil, err
	}
	witness := BackingManagedPostgresRollbackServingWitness{
		Attempt: BackingPostgresRollbackAttempt{
			TaskID:    terminal.TaskID,
			WorkID:    terminal.WorkItemID,
			AttemptID: terminal.ID,
			Executor:  terminal.Executor,
		},
		Observation: *serving, RecordedAt: checkpoint.RecordedAt,
	}
	canonical, err := EncodeBackingManagedPostgresRollbackServingWitness(witness)
	defer clear(canonical)
	if err != nil || rollbackRuntimeProof(terminal.Input.ID, canonical) != *terminal.Result {
		return nil, nil, invalidBackingRuntime()
	}
	return openRetainedManagedRollbackArtifact(retainedArtifact, original)
}

func matchesManagedRollbackProjection(
	projection EnvironmentComposeProjection,
	original change.ManagedPostgresTopology,
) bool {
	if len(projection.DesiredServices) != 1 || len(projection.DesiredZones) != 1 || len(projection.Volumes) == 0 ||
		len(projection.VolumeMounts) == 0 || len(projection.Components) != 0 || len(projection.DesiredRoutes) != 0 {
		return false
	}
	service, zone := projection.DesiredServices[0], projection.DesiredZones[0]
	return projection.EnvironmentID == original.Primary.EnvironmentID &&
		projection.RenderGeneration > original.RenderGeneration &&
		service.EnvironmentID == projection.EnvironmentID &&
		service.Desired.ID == original.ServiceID &&
		service.Desired.Adapter == "postgres" &&
		service.Desired.AdapterVersion == "16" &&
		service.BackingNetworkID == original.ConsumerNetwork.ID &&
		zone.EnvironmentID == projection.EnvironmentID &&
		zone.Desired.ID == original.ConsumerNetwork.ID &&
		zone.Desired.OwnerID == original.Primary.ProjectID &&
		slices.ContainsFunc(projection.Volumes, func(volume EnvironmentVolumeIdentity) bool {
			return volume.ID == original.Primary.DataVolumeID && volume.Key == original.Primary.DataVolumeKey
		}) &&
		slices.Contains(projection.VolumeMounts, EnvironmentServiceVolumeMount{
			ServiceID: original.ServiceID, VolumeID: original.Primary.DataVolumeID, Target: change.Postgres.DataPath(),
		})
}

func openRetainedManagedRollbackArtifact(
	raw []byte,
	topology change.ManagedPostgresTopology,
) (*agentpb.ComposeArtifact, *agentpb.ComposeService, error) {
	target := topology.Primary
	digest := sha256.Sum256(raw)
	if hex.EncodeToString(digest[:]) != topology.PrimaryArtifactSHA256 {
		return nil, nil, invalidBackingRuntime()
	}
	artifact, err := executionplan.OpenNativePredecessorArtifact(target.EnvironmentID, raw)
	if err != nil || artifact.GetArtifactId() != topology.PrimaryArtifactID ||
		executionplan.ValidateCapturedArtifact(target.AppliedPlanID, target.RenderGeneration, artifact) != nil {
		return nil, nil, invalidBackingRuntime()
	}
	suffix := "/platform/" + target.ProjectID + "/" + target.EnvironmentID
	root, found := strings.CutSuffix(artifact.GetAuthorizedVolumeDir(), suffix)
	directory, err := environmentpath.Derive(
		root,
		environmentpath.Scope{ProjectKind: environmentpath.ProjectKindBacking,
			ProjectID: target.ProjectID, EnvironmentID: target.EnvironmentID},
	)
	if !found || err != nil || directory != artifact.GetAuthorizedVolumeDir() || len(artifact.GetVolumes()) == 0 {
		return nil, nil, invalidBackingRuntime()
	}
	workload, err := backingruntimefact.Workload(
		artifact,
		target.ServiceID,
		target.AppliedPlanID,
		target.RenderGeneration,
	)
	if err != nil || workload.GetComposeName() != target.ComposeName ||
		workload.GetImageReference() != target.ImageID ||
		!slices.ContainsFunc(workload.GetExpectedLabels(), func(label *agentpb.LabelPair) bool {
			return label.GetKey() == "com.groundplane.project-id" && label.GetValue() == target.ProjectID
		}) {
		return nil, nil, invalidBackingRuntime()
	}
	for _, service := range artifact.GetServices() {
		if service.GetServiceId() == target.ServiceID {
			continue
		}
		proxy := topology.Proxy
		if service.GetServiceId() != proxy.ServiceID || service.GetComposeName() != proxy.ComposeName ||
			proxy.AppliedPlanID != target.AppliedPlanID || proxy.RenderGeneration != target.RenderGeneration {
			return nil, nil, invalidBackingRuntime()
		}
	}
	if _, err := postgres16protocol.ToolsDirectory(workload.GetPostgresToolsImage()); err != nil {
		return nil, nil, err
	}
	socket, err := postgres16protocol.SelectSocketVolume(artifact, workload)
	if err != nil || socket == nil || !matchesRetainedManagedRollbackVolume(artifact, target) {
		return nil, nil, invalidBackingRuntime()
	}
	if len(artifact.GetVolumes()) > 1 {
		known := make(map[string]string, len(artifact.GetVolumes()))
		for _, volume := range artifact.GetVolumes() {
			known[volume.GetVolumeId()] = volume.GetComposeName()
		}
		if _, err := executionplan.BackingPostgresPriorAdditionalVolumes(artifact, workload, target.DataVolumeID, known); err != nil {
			return nil, nil, err
		}
	}
	return artifact, workload, nil
}

func matchesRetainedManagedRollbackVolume(artifact *agentpb.ComposeArtifact, target change.FenceTarget) bool {
	index := slices.IndexFunc(artifact.GetVolumes(), func(volume *agentpb.ComposeVolume) bool {
		return volume.GetVolumeId() == target.DataVolumeID
	})
	if index < 0 {
		return false
	}
	volume := artifact.GetVolumes()[index]
	dockerName := "gp_vol_" + strings.ToLower(target.DataVolumeID)
	if volume.GetVolumeId() != target.DataVolumeID || volume.GetComposeName() != target.DataVolumeKey ||
		volume.GetDockerName() != dockerName ||
		!slices.ContainsFunc(volume.GetExpectedLabels(), func(label *agentpb.LabelPair) bool {
			return label.GetKey() == "com.groundplane.project-id" && label.GetValue() == target.ProjectID
		}) {
		return false
	}
	var document struct {
		Services map[string]struct {
			Volumes []struct {
				Target   string `yaml:"target"`
				Source   string `yaml:"source"`
				Type     string `yaml:"type"`
				ReadOnly bool   `yaml:"read_only"`
				Volume   struct {
					Subpath string `yaml:"subpath"`
				} `yaml:"volume"`
			} `yaml:"volumes"`
		} `yaml:"services"`
		Volumes map[string]struct {
			Name       string            `yaml:"name"`
			Driver     string            `yaml:"driver"`
			External   bool              `yaml:"external"`
			DriverOpts map[string]string `yaml:"driver_opts"`
		} `yaml:"volumes"`
	}
	if yaml.Unmarshal(artifact.GetCanonicalYaml(), &document) != nil {
		return false
	}
	dataPath := change.Postgres.DataPath()
	mounted := false
	for _, mount := range document.Services[target.ComposeName].Volumes {
		clean := path.Clean(mount.Target)
		if clean == dataPath {
			if mounted || mount.Target != dataPath || mount.Source != target.DataVolumeKey || mount.Type != "volume" ||
				mount.ReadOnly || mount.Volume.Subpath != "" {
				return false
			}
			mounted = true
		} else if mount.Source == target.DataVolumeKey || clean == "/" || strings.HasPrefix(clean, dataPath+"/") || strings.HasPrefix(dataPath, clean+"/") {
			return false
		}
	}
	definition := document.Volumes[target.DataVolumeKey]
	return mounted && definition.Name == dockerName && definition.Driver == "local" && !definition.External &&
		len(
			definition.DriverOpts,
		) == 3 && definition.DriverOpts["type"] == "none" && definition.DriverOpts["o"] == "bind" &&
		definition.DriverOpts["device"] == path.Join(artifact.GetAuthorizedVolumeDir(), target.DataVolumeKey)
}

func cloneBackingManagedRollbackRuntimeReceipt(
	source BackingManagedPostgresRollbackRuntimeReceipt,
) BackingManagedPostgresRollbackRuntimeReceipt {
	saved := &source.Assignment
	for _, field := range []**workexecution.Input{&saved.ForwardPlan.RestoreArtifact, &saved.ForwardPlan.PriorRuntime, &saved.ForwardPlan.PriorAbsence} {
		if *field != nil {
			version := **field
			*field = &version
		}
	}
	saved.ForwardCutover.Receipts = slices.Clone(saved.ForwardCutover.Receipts)
	saved.Progress.Receipts = slices.Clone(saved.Progress.Receipts)
	if saved.ForwardCutover.Pending != nil {
		pending := *saved.ForwardCutover.Pending
		saved.ForwardCutover.Pending = &pending
	}
	if saved.Progress.Pending != nil {
		pending := *saved.Progress.Pending
		saved.Progress.Pending = &pending
	}
	if saved.Preflight != nil {
		value := *saved.Preflight
		value.EnvoyReadback = bytes.Clone(value.EnvoyReadback)
		saved.Preflight = &value
	}
	if saved.Fenced != nil {
		value := *saved.Fenced
		saved.Fenced = &value
	}
	if saved.OriginalVerified != nil {
		value := *saved.OriginalVerified
		saved.OriginalVerified = &value
	}
	if saved.Started != nil {
		value := *saved.Started
		saved.Started = &value
	}
	if saved.Switched != nil {
		value := *saved.Switched
		saved.Switched = &value
	}
	if saved.Serving != nil {
		value := *saved.Serving
		saved.Serving = &value
	}
	return source
}
