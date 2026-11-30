package api

// ProjectPreviewPreset captures the isolated runtime reviewed for PR previews.
type ProjectPreviewPreset struct {
	Image        string `json:"image"         minLength:"1" maxLength:"512"`
	Port         int    `json:"port"                                        minimum:"1"  maximum:"65535"`
	HealthPath   string `json:"health_path"                                                              pattern:"^/[a-zA-Z0-9._/-]{0,127}$"`
	CPUMillicore int    `json:"cpu_millicore"                               minimum:"1"  maximum:"2000"`
	MemoryMiB    int    `json:"memory_mib"                                  minimum:"16" maximum:"2048"`
}

type ProjectPreviewPolicyRules struct {
	ConnectionScopeKind string `json:"connection_scope_kind"     enum:"tenant,project"`
	ConnectionID        string `json:"connection_id"                                   pattern:"^ghc_[0-9A-HJKMNP-TV-Z]{26}$"`
	RepositoryID        int64  `json:"repository_id"                                                                          minimum:"1"`
	BaseRef             string `json:"base_ref"                                                                                           minLength:"1" maxLength:"255"`
	HostnameSuffix      string `json:"hostname_suffix"                                                                                    minLength:"1" maxLength:"189"`
	CIDRPool            string `json:"cidr_pool"                                                                                          minLength:"1" maxLength:"18"`
	Quota               int    `json:"quota"                                                                                  minimum:"1"                               maximum:"256"`
	WorkflowID          int64  `json:"workflow_id"                                                                            minimum:"1"`
	WorkflowRef         string `json:"workflow_ref"                                                                                       minLength:"1" maxLength:"200"`
	WorkflowCommit      string `json:"workflow_commit"                                 pattern:"^[a-f0-9]{40}$"`
	Dockerfile          string `json:"dockerfile"                                                                                         minLength:"1" maxLength:"250"`
	BuildContext        string `json:"build_context"                                                                                      minLength:"1" maxLength:"250"`
	RunnerLabel         string `json:"runner_label"                                                                                       minLength:"1" maxLength:"100"`
	RunnerGroup         string `json:"runner_group,omitempty"                                                                             minLength:"1" maxLength:"100"`
	RunnerGroupID       int64  `json:"runner_group_id,omitempty"                                                              minimum:"1"`
	// RuntimeSecretNames lists allowed Preview Environment entry names, one per line.
	RuntimeSecretNames string `json:"runtime_secret_names,omitempty" maxLength:"515"`
}

// ProjectPreviewPolicyDraft accepts a retained preset ID or new preset data.
// Apply repeats the canonical ID and any preset contents from the review.
type ProjectPreviewPolicyDraft struct {
	ProjectPreviewPolicyRules
	PresetID string                `json:"preset_id,omitempty" pattern:"^sha256:[a-f0-9]{64}$"`
	Preset   *ProjectPreviewPreset `json:"preset,omitempty"`
}

type ProjectPreviewPolicy struct {
	ProjectPreviewPolicyRules
	PresetID             string                `json:"preset_id"             pattern:"^sha256:[a-f0-9]{64}$"`
	Preset               *ProjectPreviewPreset `json:"preset,omitempty"`
	InstallationID       int64                 `json:"installation_id"                                       minimum:"1"`
	ConnectionGeneration uint64                `json:"connection_generation"                                 minimum:"1"`
}

func (policy ProjectPreviewPolicy) Draft() ProjectPreviewPolicyDraft {
	return ProjectPreviewPolicyDraft{ProjectPreviewPolicyRules: policy.ProjectPreviewPolicyRules,
		PresetID: policy.PresetID, Preset: policy.Preset}
}

type ProjectPreviewPolicyState struct {
	Policy   *ProjectPreviewPolicy `json:"policy,omitempty"`
	Revision int64                 `json:"revision"         minimum:"0"`
}

// ProjectPreviewPolicyReview captures the normalized policy that the
// operator can apply with the exact quoted revision and opaque review ID.
type ProjectPreviewPolicyReview struct {
	Policy   ProjectPreviewPolicy `json:"policy"`
	Revision int64                `json:"revision"  minimum:"0"`
	ReviewID string               `json:"review_id"             minLength:"1" maxLength:"4096"`
}

type ProjectPreviewPolicyApply struct {
	Policy   ProjectPreviewPolicyDraft `json:"policy"`
	ReviewID string                    `json:"review_id" minLength:"1" maxLength:"4096"`
}

// ProjectPreviewSelector identifies an observed PR even after its policy
// is disabled. ScopeKind is resolved against the selected Project.
type ProjectPreviewSelector struct {
	ConnectionScopeKind string
	ConnectionID        string
	InstallationID      int64
	RepositoryID        int64
	PullRequestNumber   int64
}

type ProjectPreviewTask struct {
	ID    string `json:"id"    pattern:"^task_[0-9A-HJKMNP-TV-Z]{26}$"`
	Stage string `json:"stage"`
}

type ProjectPreviewStatus struct {
	PullRequestNumber int64                              `json:"pull_request_number"      minimum:"1"`
	RepositoryID      int64                              `json:"repository_id"            minimum:"1"`
	Generation        uint64                             `json:"generation"               minimum:"1"`
	HeadSHA           string                             `json:"head_sha"                             pattern:"^[a-f0-9]{40}$"`
	Phase             string                             `json:"phase"                                                         enum:"open,closing,cleanup_failed,retired"`
	Stage             string                             `json:"stage,omitempty"`
	StageStatus       string                             `json:"stage_status,omitempty"                                        enum:"pending,completed,failed"`
	EnvironmentID     string                             `json:"environment_id,omitempty"`
	ZoneID            string                             `json:"zone_id,omitempty"`
	ServiceID         string                             `json:"service_id,omitempty"`
	RouteID           string                             `json:"route_id,omitempty"`
	URL               string                             `json:"url,omitempty"`
	Tasks             []ProjectPreviewTask               `json:"tasks"`
	CleanupRetry      *ProjectPreviewCleanupAvailability `json:"cleanup_retry,omitempty"`
}

type ProjectPreviewCleanupAvailability struct {
	Revision int64  `json:"revision" minimum:"1"`
	Stage    string `json:"stage" enum:"withdraw-hostname,delete-environment"`
}

type ProjectPreviewCleanupReview struct {
	ProjectPreviewCleanupAvailability
	Generation   uint64 `json:"generation" minimum:"1"`
	Attempt      uint64 `json:"attempt" minimum:"1"`
	FailedTaskID string `json:"failed_task_id" pattern:"^task_[0-9A-HJKMNP-TV-Z]{26}$"`
	ReviewID     string `json:"review_id" pattern:"^[a-f0-9]{64}$"`
}

type ProjectPreviewCleanupRetryRequest struct {
	ReviewID string `json:"review_id" pattern:"^[a-f0-9]{64}$"`
}

type ProjectPreviewCleanupRetryReceipt struct {
	Generation uint64 `json:"generation" minimum:"1"`
	Attempt    uint64 `json:"attempt" minimum:"1"`
}
