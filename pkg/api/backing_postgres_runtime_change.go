package api

import (
	"bytes"
	"encoding/json"
	"slices"
	"unicode/utf8"

	"github.com/AlanD20/groundplane/pkg/errs"
)

type BackingPostgresRuntimeChangeSettings struct {
	Image             *string                            `json:"image,omitempty" maxLength:"256" doc:"Pinned PostgreSQL 16 image; omission preserves the configured image"`
	CPUs              *float64                           `json:"cpus,omitempty" minimum:"0" doc:"CPU limit; omission preserves the configured limit"`
	Memory            *string                            `json:"memory,omitempty" maxLength:"32" doc:"Memory limit; omission preserves the configured limit"`
	Command           *[]string                          `json:"command,omitempty" maxItems:"128" doc:"Ordered command arguments; omission preserves the command and an empty list clears the override"`
	AdditionalVolumes *[]BackingPostgresAdditionalVolume `json:"additional_volumes,omitempty" maxItems:"16" doc:"Additional Backing Service Volume mounts. Omit to keep the current mounts or send an empty list to clear them."`
}

type BackingPostgresRuntimeChangeReviewRequest struct {
	BackingPostgresRuntimeChangeSettings
	Maintenance bool `json:"maintenance" doc:"Acknowledge the maintenance cutover required in Direct mode"`
}

type BackingPostgresRuntimeChangeApplyRequest struct {
	BackingPostgresRuntimeChangeSettings
	Maintenance    bool   `json:"maintenance" doc:"Must match the reviewed maintenance choice"`
	ReviewID       string `json:"review_id" pattern:"^plan_[0-9A-HJKMNP-TV-Z]{26}$"`
	ApprovalSHA256 string `json:"approval_sha256" pattern:"^[0-9a-f]{64}$"`
	TaskRunAfterRequest
}

type BackingPostgresRuntimeChangeReview struct {
	ReviewID                      string                                 `json:"review_id"`
	ApprovalSHA256                string                                 `json:"approval_sha256"`
	BackingProjectID              string                                 `json:"backing_project_id"`
	BackingServiceID              string                                 `json:"backing_service_id"`
	EnvironmentID                 string                                 `json:"environment_id"`
	Mode                          string                                 `json:"mode" enum:"direct,managed"`
	Maintenance                   bool                                   `json:"maintenance"`
	ApplyAvailable                bool                                   `json:"apply_available"`
	ConnectionsReconnectAtCutover bool                                   `json:"connections_reconnect_at_cutover"`
	RollbackRequiresWriteDecision bool                                   `json:"rollback_requires_write_decision"`
	PriorVolumeID                 string                                 `json:"prior_volume_id"`
	CandidateVolumeID             string                                 `json:"candidate_volume_id"`
	AffectedConsumers             []BackingInstanceRestoreConsumer       `json:"affected_consumers" nullable:"false"`
	Config                        BackingPostgresRuntimeChangeConfigDiff `json:"config"`
}

type BackingPostgresRuntimeChangeConfigDiff struct {
	Current  BackingPostgresRuntimeChangeConfig      `json:"current"`
	Proposed BackingPostgresRuntimeChangeConfig      `json:"proposed"`
	Startup  BackingPostgresRuntimeChangeStartupDiff `json:"startup"`
}

type BackingPostgresRuntimeChangeConfig struct {
	Image       string                              `json:"image"`
	CPUs        float64                             `json:"cpus"`
	MemoryBytes int64                               `json:"memory_bytes"`
	Mounts      []BackingPostgresRuntimeChangeMount `json:"mounts" nullable:"false"`
}

type BackingPostgresRuntimeChangeMount struct {
	Kind     string `json:"kind" enum:"data,socket,tools,volume"`
	Target   string `json:"target"`
	VolumeID string `json:"volume_id,omitempty"`
	ReadOnly bool   `json:"read_only"`
}

type BackingPostgresRuntimeChangeStartupDiff struct {
	EntrypointChanged       bool `json:"entrypoint_changed"`
	CommandChanged          bool `json:"command_changed"`
	HealthcheckChanged      bool `json:"healthcheck_changed"`
	WorkingDirectoryChanged bool `json:"working_directory_changed"`
	UserChanged             bool `json:"user_changed"`
}

func (request *BackingPostgresRuntimeChangeReviewRequest) UnmarshalJSON(data []byte) error {
	type wire BackingPostgresRuntimeChangeReviewRequest
	return decodeBackingPostgresRuntimeChangeRequest(data, (*wire)(request))
}

func (request *BackingPostgresRuntimeChangeApplyRequest) UnmarshalJSON(data []byte) error {
	type wire BackingPostgresRuntimeChangeApplyRequest
	return decodeBackingPostgresRuntimeChangeRequest(data, (*wire)(request), "review_id", "approval_sha256", "after")
}

func decodeBackingPostgresRuntimeChangeRequest(data []byte, target any, extraFields ...string) error {
	if !utf8.Valid(data) || rejectDuplicateJSONMembers(data) != nil {
		return invalidBackingPostgresRuntimeChangeBody()
	}
	var fields map[string]json.RawMessage
	if json.Unmarshal(data, &fields) != nil || fields == nil {
		return invalidBackingPostgresRuntimeChangeBody()
	}
	for field, raw := range fields {
		if !slices.Contains(
			[]string{"maintenance", "image", "cpus", "memory", "command", "additional_volumes"},
			field,
		) &&
			!slices.Contains(extraFields, field) ||
			bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
			return invalidBackingPostgresRuntimeChangeBody()
		}
		if field == "command" || field == "after" {
			var items []*string
			if json.Unmarshal(raw, &items) != nil || slices.Contains(items, nil) {
				return invalidBackingPostgresRuntimeChangeBody()
			}
		}
		if field == "additional_volumes" {
			if _, err := ParseBackingPostgresAdditionalVolumes(raw); err != nil {
				return invalidBackingPostgresRuntimeChangeBody()
			}
		}
	}
	if json.Unmarshal(data, target) != nil {
		return invalidBackingPostgresRuntimeChangeBody()
	}
	return nil
}

func invalidBackingPostgresRuntimeChangeBody() error {
	return errs.New(errs.KindMalformedRequest, "PostgreSQL runtime change request has invalid JSON members")
}
