package backingchange

import (
	"encoding/hex"
	"path"
	"time"

	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workloadimage"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type DatabaseEngine string

const (
	Postgres DatabaseEngine = "postgres"
	MySQL    DatabaseEngine = "mysql"
)

func (engine DatabaseEngine) DataPath() string {
	switch engine {
	case Postgres:
		return "/var/lib/postgresql/data"
	case MySQL:
		return "/var/lib/mysql"
	default:
		return ""
	}
}

// FenceTarget is the exact applied predecessor sealed by the reviewed
// operation. The original restart policy remains available for rollback.
type FenceTarget struct {
	Engine           DatabaseEngine `json:"engine"`
	ContainerID      string         `json:"container_id"`
	ImageID          string         `json:"image_id"`
	StartedAt        time.Time      `json:"started_at"`
	ProjectID        string         `json:"project_id"`
	EnvironmentID    string         `json:"environment_id"`
	ServiceID        string         `json:"service_id"`
	ComposeName      string         `json:"compose_name"`
	AppliedPlanID    string         `json:"applied_plan_id"`
	RenderGeneration uint64         `json:"render_generation"`
	DataVolumeID     string         `json:"data_volume_id"`
	DataVolumeKey    string         `json:"data_volume_key"`
	RestartPolicy    RestartPolicy  `json:"restart_policy"`
}

type RestartPolicy struct {
	Name              string `json:"name"`
	MaximumRetryCount int    `json:"maximum_retry_count"`
}

// PostgresStorageIdentity identifies the exact directory beneath an owned
// Docker bind volume, independently from the reusable Volume name and key.
type PostgresStorageIdentity struct {
	Device uint64 `json:"device"`
	Inode  uint64 `json:"inode"`
}

func (storage PostgresStorageIdentity) Valid() bool { return storage.Device != 0 && storage.Inode != 0 }

func (target FenceTarget) Validate() error {
	if target.Engine.DataPath() == "" || !validFenceDigest(target.ContainerID) ||
		!workloadimage.LocalIDValid(target.ImageID) ||
		target.StartedAt.IsZero() ||
		ids.Validate(ids.KindProject, target.ProjectID) != nil ||
		ids.Validate(ids.KindEnvironment, target.EnvironmentID) != nil ||
		ids.Validate(ids.KindService, target.ServiceID) != nil ||
		ids.Validate(ids.KindPlan, target.AppliedPlanID) != nil ||
		target.RenderGeneration == 0 ||
		!validFenceComposeKey(target.ComposeName) ||
		ids.Validate(ids.KindVolume, target.DataVolumeID) != nil ||
		!validFenceComposeKey(target.DataVolumeKey) ||
		!target.RestartPolicy.valid() {
		return errs.New(
			errs.KindValidationFailed,
			"database fence requires exact applied runtime and storage authority",
		)
	}
	return nil
}

func (policy RestartPolicy) valid() bool {
	switch policy.Name {
	case "", "no", "always", "unless-stopped":
		return policy.MaximumRetryCount == 0
	case "on-failure":
		return policy.MaximumRetryCount >= 0
	default:
		return false
	}
}

// DirectPredecessor is a secret-free proof of the serving runtime captured
// with the exact applied artifact. It stores a digest of that artifact rather
// than carrying runtime environment values or configuration bytes into the proof.
type DirectPredecessor struct {
	Target                    FenceTarget `json:"target"`
	HostID                    string      `json:"host_id"`
	ServingRevision           int64       `json:"serving_revision"`
	AppliedArtifactID         string      `json:"applied_artifact_id"`
	AppliedArtifactSHA256     string      `json:"applied_artifact_sha256"`
	ConsumerNetworkID         string      `json:"consumer_network_id"`
	AuthorizedVolumeDirectory string      `json:"authorized_volume_directory"`
}

func (proof DirectPredecessor) Validate(volumeRoot string) error {
	if proof.Target.Validate() != nil || proof.Target.StartedAt.Location() != time.UTC ||
		ids.Validate(
			ids.KindHost,
			proof.HostID,
		) != nil || proof.ServingRevision <= 0 || proof.ServingRevision > maxExactEndpointEpoch ||
		proof.Target.RenderGeneration > maxExactEndpointEpoch || int64(proof.Target.RestartPolicy.MaximumRetryCount) > maxExactEndpointEpoch ||
		ids.Validate(
			ids.KindConfig,
			proof.AppliedArtifactID,
		) != nil || !validFenceDigest(proof.AppliedArtifactSHA256) ||
		ids.Validate(ids.KindNetwork, proof.ConsumerNetworkID) != nil {
		return errs.New(
			errs.KindValidationFailed,
			"Direct restore requires exact serving predecessor and artifact authority",
		)
	}
	volumeDir, err := environmentpath.Derive(volumeRoot, environmentpath.Scope{
		ProjectKind: environmentpath.ProjectKindBacking, ProjectID: proof.Target.ProjectID, EnvironmentID: proof.Target.EnvironmentID,
	})
	if err != nil {
		return err
	}
	if volumeDir != proof.AuthorizedVolumeDirectory {
		return errs.New(
			errs.KindStateConflict,
			"Direct restore predecessor volume directory differs from its owned scope",
		)
	}
	return nil
}

// DataDirectory returns the captured prior data location only after checking
// it against the Agent's configured volume root and the exact durable owner.
func (proof DirectPredecessor) DataDirectory(volumeRoot string) (string, error) {
	if err := proof.Validate(volumeRoot); err != nil {
		return "", err
	}
	return path.Join(proof.AuthorizedVolumeDirectory, proof.Target.DataVolumeKey), nil
}

func validFenceDigest(value string) bool {
	if len(value) != 64 {
		return false
	}
	decoded, err := hex.DecodeString(value)
	return err == nil && hex.EncodeToString(decoded) == value
}

func validFenceComposeKey(value string) bool {
	if value == "" || value == "." || value == ".." || len(value) > 255 {
		return false
	}
	for index := range len(value) {
		char := value[index]
		if !(char >= '0' && char <= '9' || char >= 'a' && char <= 'z' || char >= 'A' && char <= 'Z' ||
			char == '-' || char == '_' || char == '.') {
			return false
		}
	}
	return true
}
