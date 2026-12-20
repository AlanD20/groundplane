package api

import (
	"bytes"
	"encoding/json"
	"slices"
	"unicode/utf8"

	"github.com/AlanD20/groundplane/pkg/errs"
)

// BackingInstanceRestoreReviewRequest selects a whole-instance Recovery Point
// owned by the Backing Service in the path.
type BackingInstanceRestoreReviewRequest struct {
	RecoveryPointID string                                `json:"recovery_point_id" pattern:"^rp_[0-9A-HJKMNP-TV-Z]{26}$"`
	Settings        *BackingPostgresRuntimeChangeSettings `json:"settings,omitempty" doc:"Optional PostgreSQL replacement runtime settings"`
}

type BackingPostgresAdditionalVolume struct {
	VolumeID string `json:"volume_id" pattern:"^vol_[0-9A-HJKMNP-TV-Z]{26}$"`
	Target   string `json:"target"`
	ReadOnly bool   `json:"read_only"`
}

// BackingInstanceRestoreApplyRequest confirms the exact reviewed replacement.
// The same review and prerequisites must accompany an idempotent retry.
type BackingInstanceRestoreApplyRequest struct {
	BackingInstanceRestoreReviewRequest
	ReviewID       string `json:"review_id" pattern:"^plan_[0-9A-HJKMNP-TV-Z]{26}$"`
	ApprovalSHA256 string `json:"approval_sha256" pattern:"^[0-9a-f]{64}$"`
	TaskRunAfterRequest
}

type BackingInstanceRestoreConsumer struct {
	AttachID      string `json:"attach_id"`
	ServiceID     string `json:"service_id"`
	EnvironmentID string `json:"environment_id"`
	ProjectID     string `json:"project_id"`
	TenantID      string `json:"tenant_id"`
}

// BackingInstanceRestoreReview identifies the staged replacement and the scope
// to confirm. Runtime artifacts, credentials and storage paths stay private.
type BackingInstanceRestoreReview struct {
	ReviewID            string                                  `json:"review_id"`
	ApprovalSHA256      string                                  `json:"approval_sha256"`
	BackingProjectID    string                                  `json:"backing_project_id"`
	BackingServiceID    string                                  `json:"backing_service_id"`
	RecoveryPointID     string                                  `json:"recovery_point_id"`
	RecoveryFormat      string                                  `json:"recovery_format"`
	SourceServerVersion string                                  `json:"source_server_version"`
	CandidateImage      string                                  `json:"candidate_image"`
	CandidateVolumeID   string                                  `json:"candidate_volume_id"`
	PriorVolumeID       string                                  `json:"prior_volume_id,omitempty"`
	PrimaryAbsent       bool                                    `json:"primary_absent"`
	Mode                string                                  `json:"mode" enum:"direct,managed"`
	Maintenance         bool                                    `json:"maintenance" doc:"The reviewed Direct restore requires a maintenance cutover"`
	AffectedConsumers   []BackingInstanceRestoreConsumer        `json:"affected_consumers" nullable:"false"`
	Config              *BackingPostgresRuntimeChangeConfigDiff `json:"config,omitempty"`
}

func (request *BackingInstanceRestoreReviewRequest) UnmarshalJSON(data []byte) error {
	type wire BackingInstanceRestoreReviewRequest
	return decodeBackingInstanceRestoreRequest(data, (*wire)(request))
}

func (request *BackingInstanceRestoreApplyRequest) UnmarshalJSON(data []byte) error {
	// Spell out the Review fields so its UnmarshalJSON method is not promoted
	// into the containing Apply request.
	var body struct {
		RecoveryPointID string                                `json:"recovery_point_id"`
		Settings        *BackingPostgresRuntimeChangeSettings `json:"settings"`
		ReviewID        string                                `json:"review_id"`
		ApprovalSHA256  string                                `json:"approval_sha256"`
		TaskRunAfterRequest
	}
	if err := decodeBackingInstanceRestoreRequest(data, &body, "review_id", "approval_sha256", "after"); err != nil {
		return err
	}
	*request = BackingInstanceRestoreApplyRequest{
		BackingInstanceRestoreReviewRequest: BackingInstanceRestoreReviewRequest{
			RecoveryPointID: body.RecoveryPointID,
			Settings:        body.Settings,
		},
		ReviewID: body.ReviewID, ApprovalSHA256: body.ApprovalSHA256, TaskRunAfterRequest: body.TaskRunAfterRequest,
	}
	return nil
}

func decodeBackingInstanceRestoreRequest(data []byte, target any, extraFields ...string) error {
	invalid := errs.New(errs.KindMalformedRequest, "Backing Service instance restore request has invalid JSON members")
	var fields map[string]json.RawMessage
	if !utf8.Valid(data) || rejectDuplicateJSONMembers(data) != nil || json.Unmarshal(data, &fields) != nil ||
		fields == nil {
		return invalid
	}
	if raw, present := fields["settings"]; present {
		var settings map[string]json.RawMessage
		if json.Unmarshal(raw, &settings) != nil || settings == nil {
			return invalid
		}
		for name, value := range settings {
			if !slices.Contains([]string{"image", "cpus", "memory", "command", "additional_volumes"}, name) ||
				bytes.Equal(bytes.TrimSpace(value), []byte("null")) {
				return invalid
			}
			if name == "command" {
				var command []*string
				if json.Unmarshal(value, &command) != nil || slices.Contains(command, nil) {
					return invalid
				}
			}
			if name == "additional_volumes" {
				if _, err := ParseBackingPostgresAdditionalVolumes(value); err != nil {
					return invalid
				}
			}
		}
	}
	for name := range fields {
		if name != "recovery_point_id" && name != "settings" && !slices.Contains(extraFields, name) {
			return invalid
		}
	}
	if json.Unmarshal(data, target) != nil {
		return invalid
	}
	return nil
}

// ParseBackingPostgresAdditionalVolumes also validates the CLI's JSON flag.
func ParseBackingPostgresAdditionalVolumes(data []byte) ([]BackingPostgresAdditionalVolume, error) {
	invalid := errs.New(
		errs.KindMalformedRequest,
		"additional volumes must be a JSON array with volume_id, target, and read_only for each mount",
	)
	var rows []map[string]json.RawMessage
	if !utf8.Valid(data) || rejectDuplicateJSONMembers(data) != nil || json.Unmarshal(data, &rows) != nil ||
		rows == nil {
		return nil, invalid
	}
	for _, row := range rows {
		if len(row) != 3 {
			return nil, invalid
		}
		for _, name := range []string{"volume_id", "target", "read_only"} {
			if value := bytes.TrimSpace(row[name]); len(value) == 0 || bytes.Equal(value, []byte("null")) {
				return nil, invalid
			}
		}
	}
	var mounts []BackingPostgresAdditionalVolume
	if json.Unmarshal(data, &mounts) != nil {
		return nil, invalid
	}
	return mounts, nil
}
