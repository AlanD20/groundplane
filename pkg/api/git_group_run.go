package api

import "time"

type GitGroupSourceSelection struct {
	ServiceID string `json:"service_id"       pattern:"^svc_[0-9A-HJKMNP-TV-Z]{26}$"`
	Commit    string `json:"commit,omitempty" pattern:"^[a-f0-9]{40}$"`
}

type GitGroupRunSelection struct {
	Sources []GitGroupSourceSelection `json:"sources,omitempty" minItems:"2" maxItems:"32"`
}

type GitGroupRunReview struct {
	GroupID         string                 `json:"group_id"       pattern:"^rg_[0-9A-HJKMNP-TV-Z]{26}$"`
	EnvironmentID   string                 `json:"environment_id" pattern:"^env_[0-9A-HJKMNP-TV-Z]{26}$"`
	ReviewID        string                 `json:"review_id"      pattern:"^sha256:[0-9a-f]{64}$"`
	GroupRevision   int64                  `json:"group_revision" minimum:"1"`
	DesiredRevision int64                  `json:"desired_revision" minimum:"1"`
	Sources         []GitGroupReviewSource `json:"sources"        minItems:"2"  maxItems:"32"`
}

type GitGroupReviewSource struct {
	GitGroupReviewedSource
	BindingRevision int64 `json:"binding_revision" minimum:"1"`
}

type GitGroupReviewedSource struct {
	ServiceID string `json:"service_id" pattern:"^svc_[0-9A-HJKMNP-TV-Z]{26}$"`
	Commit    string `json:"commit"     pattern:"^[a-f0-9]{40}$"`
}

type GitGroupRunStart struct {
	Sources  []GitGroupReviewedSource `json:"sources" minItems:"2" maxItems:"32"`
	ReviewID string                   `json:"review_id" pattern:"^sha256:[0-9a-f]{64}$"`
}

type GitGroupRunAccepted struct {
	ID            string `json:"id"             pattern:"^op_[0-9A-HJKMNP-TV-Z]{26}$"`
	GroupID       string `json:"group_id"       pattern:"^rg_[0-9A-HJKMNP-TV-Z]{26}$"`
	EnvironmentID string `json:"environment_id" pattern:"^env_[0-9A-HJKMNP-TV-Z]{26}$"`
}

type GitGroupRunMember struct {
	ServiceID   string `json:"service_id"                   pattern:"^svc_[0-9A-HJKMNP-TV-Z]{26}$"`
	RunID       string `json:"run_id"                       pattern:"^op_[0-9A-HJKMNP-TV-Z]{26}$"`
	Commit      string `json:"commit,omitempty"             pattern:"^[a-f0-9]{40}$"`
	Phase       string `json:"phase,omitempty"`
	FetchTaskID string `json:"fetch_task_id,omitempty"      pattern:"^task_[0-9A-HJKMNP-TV-Z]{26}$"`
	GitHubURL   string `json:"github_url,omitempty" format:"uri"`
}

type GitGroupRunStatus struct {
	GitGroupRunAccepted
	Phase        string              `json:"phase" enum:"enrolling,building,deploying,draining,succeeded,failed"`
	Members      []GitGroupRunMember `json:"members"                  minItems:"2" maxItems:"32"`
	Enrolled     int                 `json:"enrolled"  minimum:"0" maximum:"32"`
	Settled      int                 `json:"settled"   minimum:"0" maximum:"32"`
	NativeTaskID string              `json:"native_task_id,omitempty" pattern:"^task_[0-9A-HJKMNP-TV-Z]{26}$"`
	ErrorCode    string              `json:"error_code,omitempty"`
	CreatedAt    time.Time           `json:"created_at"`
	UpdatedAt    time.Time           `json:"updated_at"`
}

type GitGroupRunStop struct {
	ID           string `json:"id"                        pattern:"^op_[0-9A-HJKMNP-TV-Z]{26}$"`
	NativeTaskID string `json:"native_task_id,omitempty"  pattern:"^task_[0-9A-HJKMNP-TV-Z]{26}$"`
}
