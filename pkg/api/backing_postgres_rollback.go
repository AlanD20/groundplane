package api

import (
	"encoding/json"
	"slices"

	"github.com/AlanD20/groundplane/pkg/errs"
)

// BackingPostgresRollbackReviewRequest selects the prospective rollback
// treatment for writes made by the replacement.
type BackingPostgresRollbackReviewRequest struct {
	DiscardCandidateWrites bool `json:"discard_candidate_writes,omitempty" doc:"Request a review that may discard writes accepted by the replacement"`
}

// BackingPostgresRollbackApplyRequest repeats the exact consent selected in the
// review. Sending false explicitly confirms a review without data-loss consent.
type BackingPostgresRollbackApplyRequest struct {
	ReviewID               string `json:"review_id" pattern:"^plan_[0-9A-HJKMNP-TV-Z]{26}$"`
	ApprovalSHA256         string `json:"approval_sha256" pattern:"^[0-9a-f]{64}$"`
	DiscardCandidateWrites bool   `json:"discard_candidate_writes" doc:"Explicit consent to discard replacement writes. Must match the reviewed choice"`
	TaskRunAfterRequest
}

type BackingPostgresRollbackReview struct {
	BackingProjectID        string `json:"backing_project_id"`
	RestoreTaskID           string `json:"restore_task_id" doc:"Task ID of the published PostgreSQL restore or runtime change"`
	ReviewID                string `json:"review_id"`
	ApprovalSHA256          string `json:"approval_sha256"`
	ApplyAvailable          bool   `json:"apply_available" doc:"Whether Apply is available for this rollback"`
	CandidateMayHaveWritten bool   `json:"candidate_may_have_written" doc:"A durable write grant means the replacement may have accepted writes"`
	DiscardCandidateWrites  bool   `json:"discard_candidate_writes"`
	OriginalVolumeID        string `json:"original_volume_id"`
	CandidateVolumeID       string `json:"candidate_volume_id"`
	OriginalBlueprintID     string `json:"original_blueprint_id"`
}

func (request *BackingPostgresRollbackReviewRequest) UnmarshalJSON(data []byte) error {
	type wire BackingPostgresRollbackReviewRequest
	return decodeBackingPostgresRollbackRequest(data, (*wire)(request), "discard_candidate_writes")
}

func (request *BackingPostgresRollbackApplyRequest) UnmarshalJSON(data []byte) error {
	type wire BackingPostgresRollbackApplyRequest
	return decodeBackingPostgresRollbackRequest(
		data,
		(*wire)(request),
		"review_id",
		"approval_sha256",
		"discard_candidate_writes",
		"after",
	)
}

// Each field name has exactly one spelling so an aliased member cannot
// overwrite the prospective or confirmed data-loss choice.
func decodeBackingPostgresRollbackRequest(data []byte, target any, allowed ...string) error {
	if err := rejectDuplicateJSONMembers(data); err != nil {
		return errs.New(errs.KindMalformedRequest, "rollback request contains duplicate or malformed JSON members")
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil || fields == nil {
		return errs.New(errs.KindMalformedRequest, "rollback request must be a JSON object")
	}
	for field := range fields {
		if !slices.Contains(allowed, field) {
			return errs.New(errs.KindMalformedRequest, "rollback request contains an unknown member")
		}
	}
	if string(fields["discard_candidate_writes"]) == "null" {
		return errs.New(errs.KindMalformedRequest, "rollback data-loss choice must be a boolean")
	}
	return json.Unmarshal(data, target)
}
