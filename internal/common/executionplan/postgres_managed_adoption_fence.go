package executionplan

import (
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

type ManagedPostgresAdoptionFenceActionKind string

const (
	ManagedPostgresAdoptionDisableRestart  ManagedPostgresAdoptionFenceActionKind = "disable_restart"
	ManagedPostgresAdoptionRequestShutdown ManagedPostgresAdoptionFenceActionKind = "request_shutdown"
)

type ManagedPostgresAdoptionFenceAction struct {
	AttemptID        string                                 `json:"attempt_id"`
	WorkInput        workexecution.Input                    `json:"work_input"`
	Approved         workexecution.Input                    `json:"approved"`
	Action           ManagedPostgresAdoptionFenceActionKind `json:"action"`
	Target           backingchange.FenceTarget              `json:"target"`
	Storage          backingchange.PostgresStorageIdentity  `json:"storage"`
	ConsumerDockerID string                                 `json:"consumer_docker_id"`
	EndpointID       string                                 `json:"endpoint_id"`
	PreviousRevision int64                                  `json:"previous_revision"`
}

// ManagedPostgresAdoptionFenceGrant permits a physical mutation only when
// Fresh is returned by the authenticated owner after a successful native CAS.
type ManagedPostgresAdoptionFenceGrant struct {
	Action     ManagedPostgresAdoptionFenceAction
	Revision   int64
	AdmittedAt time.Time
	ExpiresAt  time.Time
	Fresh      bool
}

// ManagedPostgresAdoptionFenceReport identifies a positively observed clean
// exit with restart disabled. The original workspace and PGDATA remain owned.
type ManagedPostgresAdoptionFenceReport struct {
	AttemptID        string                                `json:"attempt_id"`
	WorkInput        workexecution.Input                   `json:"work_input"`
	Approved         workexecution.Input                   `json:"approved"`
	DisableRevision  int64                                 `json:"disable_revision"`
	ShutdownRevision int64                                 `json:"shutdown_revision"`
	ContainerID      string                                `json:"container_id"`
	Storage          backingchange.PostgresStorageIdentity `json:"storage"`
	VolumeID         string                                `json:"volume_id"`
	VolumeKey        string                                `json:"volume_key"`
	ConsumerDockerID string                                `json:"consumer_docker_id"`
	EndpointID       string                                `json:"endpoint_id"`
	StartedAt        time.Time                             `json:"started_at"`
	FinishedAt       time.Time                             `json:"finished_at"`
	ObservedAt       time.Time                             `json:"observed_at"`
	Exited           bool                                  `json:"exited"`
	RestartDisabled  bool                                  `json:"restart_disabled"`
	ExitCode         int                                   `json:"exit_code"`
	AliasVacant      bool                                  `json:"alias_vacant"`
}
