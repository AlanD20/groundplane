package api

// OnFailure is the shared service and release-group failure policy.
type OnFailure string

const (
	OnFailureSwitchBack  OnFailure = "switch_back"
	OnFailureLeaveActive OnFailure = "leave_active"
)

type ReleaseState string

const (
	ReleasePending          ReleaseState = "pending"
	ReleaseRunning          ReleaseState = "running"
	ReleaseCandidateHealthy ReleaseState = "candidate_healthy"
	ReleaseSwitching        ReleaseState = "switching"
	ReleaseServing          ReleaseState = "serving"
	ReleasePostHooks        ReleaseState = "post_hooks"
	ReleaseCompensating     ReleaseState = "compensating"
	ReleaseCompleted        ReleaseState = "completed"
	ReleaseFailed           ReleaseState = "failed"
	ReleaseTimedOut         ReleaseState = "timed_out"
	ReleaseAborted          ReleaseState = "aborted"
	ReleaseRecoveryRequired ReleaseState = "recovery_required"
	ReleaseRecovering       ReleaseState = "recovering"
)

type ReleaseSummary struct {
	ID                       string       `json:"id"`
	EnvironmentID            string       `json:"environment_id"`
	ServiceID                string       `json:"service_id"`
	OperationID              string       `json:"operation_id"`
	OriginatingTaskID        string       `json:"originating_task_id"`
	OperationKind            string       `json:"operation_kind"`
	GroupOperationID         string       `json:"group_operation_id,omitempty"`
	GroupMemberOrdinal       uint32       `json:"group_member_ordinal,omitempty"`
	Image                    string       `json:"image"`
	LocalImageID             string       `json:"local_image_id,omitempty"`
	PromotionSourceReleaseID string       `json:"promotion_source_release_id,omitempty"`
	Tag                      string       `json:"tag"`
	Digest                   string       `json:"digest,omitempty"`
	Strategy                 string       `json:"strategy"`
	Slot                     string       `json:"slot,omitempty"`
	OnFailure                OnFailure    `json:"on_failure"`
	State                    ReleaseState `json:"state"`
	CreatedAt                string       `json:"created_at"`
	CompletedAt              *string      `json:"completed_at,omitempty"`
	Serving                  bool         `json:"serving"`
	CurrentSuccessful        bool         `json:"current_successful"`
}

type ReleaseRollbackMaterial struct {
	Status    string  `json:"status"`
	Revision  uint64  `json:"revision"`
	ExpiredAt *string `json:"expired_at,omitempty"`
}

type ReleaseDetail struct {
	ReleaseSummary
	RollbackSourceReleaseID  string                   `json:"rollback_source_release_id,omitempty"`
	PriorServingReleaseID    string                   `json:"prior_serving_release_id,omitempty"`
	PriorSuccessfulReleaseID string                   `json:"prior_successful_release_id,omitempty"`
	RenderInputDigest        string                   `json:"render_input_digest"`
	RollbackMaterial         *ReleaseRollbackMaterial `json:"rollback_material,omitempty"`
	GitProvenance            *ReleaseGitProvenance    `json:"git_provenance,omitempty"`
}

// ReleaseGitProvenance identifies the verified build and native Tasks that produced a Release.
type ReleaseGitProvenance struct {
	RunID        string `json:"run_id"`
	Commit       string `json:"commit"`
	GitHubURL    string `json:"github_url,omitempty"`
	ImageDigest  string `json:"image_digest"`
	FetchTaskID  string `json:"fetch_task_id,omitempty"`
	DeployTaskID string `json:"deploy_task_id"`
	GroupID      string `json:"group_id,omitempty"`
	GroupRunID   string `json:"group_run_id,omitempty"`
}

// ReleaseGroup coordinates multiple services under one task lock and
// one failure policy — never inferred, always explicit. See
// blueprint.md, "x-gp-release-group".
type ReleaseGroup struct {
	ID            string    `json:"id"`
	EnvironmentID string    `json:"environment_id"`
	Name          string    `json:"name"`
	ServiceIDs    []string  `json:"service_ids"`
	Order         []string  `json:"order"`
	Tag           string    `json:"tag,omitempty"`
	OnFailure     OnFailure `json:"on_failure"`
}

type ReleaseGroupAddRequest struct {
	EnvironmentID string    `json:"environment_id"`
	Name          string    `json:"name"`
	ServiceIDs    []string  `json:"service_ids"`
	Order         []string  `json:"order,omitempty"`
	Tag           string    `json:"tag,omitempty"`
	OnFailure     OnFailure `json:"on_failure,omitempty"`
}

type ReleaseGroupEditRequest struct {
	Name       *string                `json:"name,omitempty"`
	ServiceIDs *[]string              `json:"service_ids,omitempty"`
	Order      *[]string              `json:"order,omitempty"`
	Tag        OptionalNullableString `json:"tag,omitempty"`
	OnFailure  *OnFailure             `json:"on_failure,omitempty"`
}

// --- Ops action request bodies (every action returns a TaskAccepted) ---

type DeployRequest struct {
	After           []string  `json:"after,omitempty"             maxItems:"16" uniqueItems:"true" doc:"Whole Tasks that must fully settle successfully before this action prepares; at most 16 immutable Task IDs"`
	Image           string    `json:"image,omitempty"                                              doc:"Host-local registry reference for this Release only; mutually exclusive with tag"                           maxLength:"512"`
	HostID          string    `json:"host_id,omitempty"                                            doc:"Stable ID of the destination Host for a remote Deploy with an explicit digest-pinned image"                                 pattern:"^host_[0-9A-HJKMNP-TV-Z]{26}$"`
	SourceReleaseID string    `json:"source_release_id,omitempty"                                  doc:"Promote the exact image from a successful Release in a sibling Environment of this Project"                                 pattern:"^dep_[0-9A-HJKMNP-TV-Z]{26}$"`
	Tag             string    `json:"tag,omitempty"`        // omitted => the service's current tag
	Strategy        string    `json:"strategy,omitempty"`   // omitted => the service's declared default
	OnFailure       OnFailure `json:"on_failure,omitempty"` // omitted => "switch_back"
}

type RollbackRequest struct {
	After []string `json:"after,omitempty" maxItems:"16" uniqueItems:"true" doc:"Whole Tasks that must fully settle successfully before this action prepares; at most 16 immutable Task IDs"`
	Tag   string   `json:"tag,omitempty"` // omitted => the pre-selected previous tag
}

type ServiceMoveRequest struct {
	DestinationHostID string   `json:"destination_host_id" pattern:"^host_[0-9A-HJKMNP-TV-Z]{26}$" doc:"Stable ID of the Host that will run the replacement"`
	EdgeHostID        string   `json:"edge_host_id"        pattern:"^host_[0-9A-HJKMNP-TV-Z]{26}$" doc:"Stable ID of the Host serving the current public ingress"`
	SourceReleaseID   string   `json:"source_release_id"   pattern:"^dep_[0-9A-HJKMNP-TV-Z]{26}$"  doc:"Stable ID of the currently serving Release reviewed for this Move"`
	After             []string `json:"after,omitempty"                                             doc:"Whole Tasks that must fully settle successfully before this action prepares; at most 16 immutable Task IDs" maxItems:"16" uniqueItems:"true"`
}

type ReleaseGroupDeployRequest struct {
	After []string `json:"after,omitempty" maxItems:"16" uniqueItems:"true" doc:"Whole Tasks that must fully settle successfully before this action prepares; at most 16 immutable Task IDs"`
	Tag   string   `json:"tag,omitempty"`
}
