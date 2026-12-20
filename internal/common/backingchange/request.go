package backingchange

import "github.com/AlanD20/groundplane/internal/common/workexecution"

// PostgresRuntimeChangeApplyRoute identifies the protected Backing Project update action.
const PostgresRuntimeChangeApplyRoute = "/backing-services/{project_id}/runtime-changes"

// RestoreInstanceRoute identifies the protected Backing Project restore action.
const RestoreInstanceRoute = "/backing-services/{project_id}/restores"

const DatabaseReplacementApplyRoute = "/backing-services/{project_id}/database-replacements"

// ManagedPostgresAdoptionApplyRoute identifies the protected Backing Project adoption.
const ManagedPostgresAdoptionApplyRoute = "/backing-services/{project_id}/postgres-managed-adoption"

// DatabaseReplacementApplyRequest binds both the candidate plan and the
// operator's separate approval of databases and consumers to exclude.
type DatabaseReplacementApplyRequest struct {
	BackingProjectID    string              `json:"backing_project_id"`
	SourceEnvironmentID string              `json:"source_environment_id"`
	SourceID            string              `json:"source_id"`
	RecoveryPointID     string              `json:"recovery_point_id"`
	Plan                workexecution.Input `json:"plan"`
	Exclusions          workexecution.Input `json:"exclusions"`
	After               []string            `json:"after,omitempty"`
}

// RestoreInstanceApplyRequest is the complete protected operator input. The
// approved review reference binds the engine-specific execution authority.
type RestoreInstanceApplyRequest struct {
	BackingProjectID string                         `json:"backing_project_id"`
	RecoveryPointID  string                         `json:"recovery_point_id"`
	Approval         workexecution.Input            `json:"approval"`
	After            []string                       `json:"after,omitempty"`
	Settings         *PostgresRuntimeChangeSettings `json:"settings,omitempty"`
}

// PostgresRuntimeChangeSettings changes only the candidate's authored
// PostgreSQL runtime. Omitted values keep their acknowledged settings.
type PostgresRuntimeChangeSettings struct {
	Image                    *string                          `json:"image,omitempty"`
	CPUs                     *float64                         `json:"cpus,omitempty"`
	Memory                   *string                          `json:"memory,omitempty"`
	Command                  *[]string                        `json:"command,omitempty"`
	AdditionalVolumes        *[]PostgresAdditionalVolumeMount `json:"additional_volumes,omitempty"`
	ShmSizeMiB               *int                             `json:"shm_size_mib,omitempty"`
	HealthIntervalSeconds    *int                             `json:"health_interval_seconds,omitempty"`
	HealthTimeoutSeconds     *int                             `json:"health_timeout_seconds,omitempty"`
	HealthStartPeriodSeconds *int                             `json:"health_start_period_seconds,omitempty"`
	HealthRetries            *int                             `json:"health_retries,omitempty"`
	Parameters               *string                          `json:"parameters,omitempty"`
	ConfigFile               *string                          `json:"config_file,omitempty"`
}

// PostgresAdditionalVolumeMount selects an existing Backing-owned named Volume.
// The engine's data mount is always managed separately.
type PostgresAdditionalVolumeMount struct {
	VolumeID string `json:"volume_id"`
	Target   string `json:"target"`
	ReadOnly bool   `json:"read_only"`
}

// PostgresRollbackApplyRoute identifies the protected Backing Project rollback action.
const PostgresRollbackApplyRoute = RestoreInstanceRoute + "/{restore_task_id}/rollback"
