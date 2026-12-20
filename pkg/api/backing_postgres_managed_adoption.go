package api

import (
	"encoding/json"
	"time"

	"github.com/AlanD20/groundplane/pkg/errs"
)

type BackingPostgresManagedAdoptionApplyRequest struct {
	ReviewID       string `json:"review_id" pattern:"^plan_[0-9A-HJKMNP-TV-Z]{26}$"`
	ApprovalSHA256 string `json:"approval_sha256" pattern:"^[0-9a-f]{64}$"`
	TaskRunAfterRequest
}

type BackingPostgresManagedAdoptionReview struct {
	BackingProjectID              string    `json:"backing_project_id"`
	ReviewID                      string    `json:"review_id"`
	ApprovalSHA256                string    `json:"approval_sha256"`
	ExpiresAt                     time.Time `json:"expires_at"`
	StableAlias                   string    `json:"stable_alias"`
	ConsumerCount                 int       `json:"consumer_count"`
	UpstreamSubnet                string    `json:"upstream_subnet"`
	ProxyImage                    string    `json:"proxy_image"`
	ConnectionsReconnectAtCutover bool      `json:"connections_reconnect_at_cutover"`
	ApplyAvailable                bool      `json:"apply_available"`
}

func (request *BackingPostgresManagedAdoptionApplyRequest) UnmarshalJSON(data []byte) error {
	if err := rejectDuplicateJSONMembers(data); err != nil {
		return errs.New(errs.KindMalformedRequest, "adoption request contains duplicate or malformed JSON members")
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil || fields == nil {
		return errs.New(errs.KindMalformedRequest, "adoption request must be a JSON object")
	}
	for field := range fields {
		switch field {
		case "review_id", "approval_sha256", "after":
		default:
			return errs.New(errs.KindMalformedRequest, "adoption request contains an unknown member")
		}
	}
	type wire BackingPostgresManagedAdoptionApplyRequest
	return json.Unmarshal(data, (*wire)(request))
}
