package api

import (
	"bytes"
	"encoding/json"
	"slices"
	"unicode/utf8"

	"github.com/AlanD20/groundplane/pkg/errs"
)

// BackingDatabaseReplacementSource names the Environment-owned Attach point.
// The Backing Service receiving the replacement is selected in the path.
type BackingDatabaseReplacementSource struct {
	SourceEnvironmentID string `json:"source_environment_id" pattern:"^env_[0-9A-HJKMNP-TV-Z]{26}$"`
	SourceID            string `json:"source_id" pattern:"^spt_[0-9A-HJKMNP-TV-Z]{26}$"`
	RecoveryPointID     string `json:"recovery_point_id" pattern:"^rp_[0-9A-HJKMNP-TV-Z]{26}$"`
}

type BackingDatabaseReplacementReviewRequest struct {
	BackingDatabaseReplacementSource
}

type BackingDatabaseReplacementApplyRequest struct {
	BackingDatabaseReplacementSource
	ReviewID          string `json:"review_id" pattern:"^plan_[0-9A-HJKMNP-TV-Z]{26}$"`
	ApprovalSHA256    string `json:"approval_sha256" pattern:"^[0-9a-f]{64}$"`
	ExclusionsID      string `json:"exclusions_id" pattern:"^plan_[0-9A-HJKMNP-TV-Z]{26}$"`
	ExclusionsSHA256  string `json:"exclusions_sha256" pattern:"^[0-9a-f]{64}$"`
	ConfirmExclusions bool   `json:"confirm_exclusions" doc:"Set to true to confirm the reviewed databases and consumer access excluded from the replacement"`
	TaskRunAfterRequest
}

type BackingDatabaseReplacementImpact struct {
	Database                  string   `json:"database"`
	Change                    string   `json:"change" enum:"restore_from_point,remove"`
	InCurrentInventory        bool     `json:"in_current_inventory"`
	RetainedConsumerAttachIDs []string `json:"retained_consumer_attach_ids" nullable:"false"`
	ExcludedConsumerAttachIDs []string `json:"excluded_consumer_attach_ids" nullable:"false"`
}

// BackingDatabaseReplacementReview exposes the exact destructive scope for
// operator confirmation. Credentials and native runtime evidence stay private.
type BackingDatabaseReplacementReview struct {
	BackingDatabaseReplacementSource
	BackingProjectID  string                             `json:"backing_project_id"`
	BackingServiceID  string                             `json:"backing_service_id"`
	SourceTenantID    string                             `json:"source_tenant_id"`
	SourceProjectID   string                             `json:"source_project_id"`
	ReviewID          string                             `json:"review_id"`
	ApprovalSHA256    string                             `json:"approval_sha256"`
	ExclusionsID      string                             `json:"exclusions_id"`
	ExclusionsSHA256  string                             `json:"exclusions_sha256"`
	SelectedDatabase  string                             `json:"selected_database"`
	RecoveryFormat    string                             `json:"recovery_format"`
	CandidateImage    string                             `json:"candidate_image"`
	PriorVolumeID     string                             `json:"prior_volume_id"`
	CandidateVolumeID string                             `json:"candidate_volume_id"`
	Mode              string                             `json:"mode" enum:"direct,managed"`
	Maintenance       bool                               `json:"maintenance" doc:"The reviewed Direct replacement requires a maintenance cutover"`
	ApplyAvailable    bool                               `json:"apply_available"`
	Databases         []BackingDatabaseReplacementImpact `json:"databases" nullable:"false"`
	AffectedConsumers []BackingInstanceRestoreConsumer   `json:"affected_consumers" nullable:"false"`
}

func (request *BackingDatabaseReplacementReviewRequest) UnmarshalJSON(data []byte) error {
	type wire BackingDatabaseReplacementReviewRequest
	return decodeBackingDatabaseReplacementRequest(data, (*wire)(request))
}

func (request *BackingDatabaseReplacementApplyRequest) UnmarshalJSON(data []byte) error {
	type wire BackingDatabaseReplacementApplyRequest
	return decodeBackingDatabaseReplacementRequest(data, (*wire)(request), "review_id", "approval_sha256",
		"exclusions_id", "exclusions_sha256", "confirm_exclusions", "after")
}

func decodeBackingDatabaseReplacementRequest(data []byte, target any, extra ...string) error {
	invalid := errs.New(
		errs.KindMalformedRequest,
		"Backing Service database replacement request has invalid JSON members",
	)
	var fields map[string]json.RawMessage
	if !utf8.Valid(data) || rejectDuplicateJSONMembers(data) != nil || json.Unmarshal(data, &fields) != nil ||
		fields == nil {
		return invalid
	}
	for name, raw := range fields {
		if (name != "source_environment_id" && name != "source_id" && name != "recovery_point_id" && !slices.Contains(extra, name)) ||
			bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
			return invalid
		}
		if name == "after" {
			var prerequisites []*string
			if json.Unmarshal(raw, &prerequisites) != nil || slices.Contains(prerequisites, nil) {
				return invalid
			}
		}
	}
	if json.Unmarshal(data, target) != nil {
		return invalid
	}
	return nil
}
