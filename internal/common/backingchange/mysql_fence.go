package backingchange

import (
	"crypto/sha256"
	"time"

	"github.com/AlanD20/groundplane/internal/common/mysql84protocol"
)

const MaximumMySQLFenceLogPrefix = 8 * 1024 * 1024

// MySQLFenceStorage ties an exact owned bind to the previous MySQL instance.
// The runtime owner reads the UUID under the same retained directory identity.
type MySQLFenceStorage struct {
	Device     uint64 `json:"device"`
	Inode      uint64 `json:"inode"`
	ServerUUID string `json:"server_uuid"`
}

func (storage MySQLFenceStorage) Valid() bool {
	return storage.Device > 0 && storage.Inode > 0 && mysql84protocol.ValidInstanceUUID(storage.ServerUUID)
}

// MySQLFenceLogPrefix identifies the bounded engine log before graceful
// shutdown. Later readback proves the same prefix and a new shutdown event.
type MySQLFenceLogPrefix struct {
	Size   uint32            `json:"size"`
	SHA256 [sha256.Size]byte `json:"sha256"`
}

func (prefix MySQLFenceLogPrefix) Valid() bool {
	return prefix.Size > 0 && prefix.Size <= MaximumMySQLFenceLogPrefix && prefix.SHA256 != ([sha256.Size]byte{})
}

type MySQLFenceAction string

const (
	MySQLFenceDisableRestart  MySQLFenceAction = "disable_restart"
	MySQLFenceRequestShutdown MySQLFenceAction = "request_shutdown"
)

type MySQLFenceActionRequest struct {
	GrantRevision   int64               `json:"grant_revision"`
	Action          MySQLFenceAction    `json:"action"`
	Target          FenceTarget         `json:"target"`
	RestartDisabled bool                `json:"restart_disabled"`
	Storage         MySQLFenceStorage   `json:"storage"`
	EngineLogPrefix MySQLFenceLogPrefix `json:"engine_log_prefix"`
}

func (request MySQLFenceActionRequest) Valid() bool {
	if request.GrantRevision <= 0 || request.Target.Engine != MySQL || request.Target.Validate() != nil ||
		!request.Storage.Valid() {
		return false
	}
	switch request.Action {
	case MySQLFenceDisableRestart:
		return !request.RestartDisabled && request.EngineLogPrefix == (MySQLFenceLogPrefix{})
	case MySQLFenceRequestShutdown:
		return request.RestartDisabled && request.EngineLogPrefix.Valid()
	default:
		return false
	}
}

// MySQLFencePresent proves a clean MySQL shutdown after restart exclusion.
// EngineShutdownSHA256 binds the new, timestamped MySQL completion record in
// the same observed log generation whose prefix was admitted before SIGTERM.
// No engine log or application data leaves the Agent.
type MySQLFencePresent struct {
	ContainerID          string              `json:"container_id"`
	Status               string              `json:"status"`
	RestartDisabled      bool                `json:"restart_disabled"`
	StartedAt            time.Time           `json:"started_at"`
	FinishedAt           time.Time           `json:"finished_at"`
	ExitCode             int                 `json:"exit_code"`
	Storage              MySQLFenceStorage   `json:"storage"`
	EngineLogPrefix      MySQLFenceLogPrefix `json:"engine_log_prefix"`
	EngineShutdownSHA256 [sha256.Size]byte   `json:"engine_shutdown_sha256"`
}

// MySQLFenceAbsence is positive scoped census evidence. It is not used as a
// fallback after a transport failure or a missing originally-live container.
type MySQLFenceAbsence struct {
	ProjectID          string   `json:"project_id"`
	EnvironmentID      string   `json:"environment_id"`
	ServiceID          string   `json:"service_id"`
	PriorContainerID   string   `json:"prior_container_id,omitempty"`
	ConsumerNetworkID  string   `json:"consumer_network_id"`
	ConsumerDockerID   string   `json:"consumer_docker_id"`
	DormantCandidateID string   `json:"dormant_candidate_id"`
	CheckedConsumerIDs []string `json:"checked_consumer_ids,omitempty"`
	CheckedAttachIDs   []string `json:"checked_attach_ids,omitempty"`
	ObservedVolumeIDs  []string `json:"observed_volume_ids"`
}
