package executionplan

import (
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

type ManagedOriginalRetirementObservation struct {
	Candidate       DormantBackingCandidate       `json:"candidate"`
	Fence           PostgresRollbackFencedRuntime `json:"fence"`
	CandidateAbsent bool                          `json:"candidate_absent"`
	VolumeAbsent    bool                          `json:"volume_absent"`
	DirectoryAbsent bool                          `json:"directory_absent"`
	EndpointEpoch   uint64                        `json:"endpoint_epoch"`
	ConfigSHA256    string                        `json:"config_sha256"`
	ObservedAt      time.Time                     `json:"observed_at"`
}

type ManagedOriginalRetirementGrant struct {
	VerifiedRevision     int64     `json:"verified_revision"`
	FenceRevision        int64     `json:"fence_revision"`
	PhaseRevision        int64     `json:"phase_revision"`
	PriorCleanupRevision int64     `json:"prior_cleanup_revision"`
	AdmittedAt           time.Time `json:"admitted_at"`
	ExpiresAt            time.Time `json:"expires_at"`
	Replay               bool      `json:"replay"`
}

type ManagedOriginalRetired struct {
	CleanupRevision int64                                `json:"cleanup_revision"`
	Observation     ManagedOriginalRetirementObservation `json:"observation"`
	Private         InterruptedPostgresCandidateReadback `json:"private"`
}

type ManagedOriginalStartPreflight struct {
	RetiredRevision int64                         `json:"retired_revision"`
	FenceRevision   int64                         `json:"fence_revision"`
	PhaseRevision   int64                         `json:"phase_revision"`
	Fence           PostgresRollbackFencedRuntime `json:"fence"`
	ObservedAt      time.Time                     `json:"observed_at"`
}

type ManagedOriginalStartGrant struct {
	Preflight  ManagedOriginalStartPreflight `json:"preflight"`
	AdmittedBy workexecution.Identity        `json:"admitted_by"`
	AdmittedAt time.Time                     `json:"admitted_at"`
	ExpiresAt  time.Time                     `json:"expires_at"`
	Replay     bool                          `json:"replay"`
}

type ManagedOriginalRunning struct {
	RetiredRevision     int64                                 `json:"retired_revision"`
	StartRevision       int64                                 `json:"start_revision"`
	Topology            backingchange.ManagedPostgresTopology `json:"topology"`
	Evidence            workexecution.Input                   `json:"evidence"`
	ServerVersion       string                                `json:"server_version"`
	PostmasterStartedAt time.Time                             `json:"postmaster_started_at"`
}

type ManagedOriginalPolicyObservation struct {
	RunningRevision     int64                                 `json:"running_revision"`
	Topology            backingchange.ManagedPostgresTopology `json:"topology"`
	Evidence            workexecution.Input                   `json:"evidence"`
	ServerVersion       string                                `json:"server_version"`
	PostmasterStartedAt time.Time                             `json:"postmaster_started_at"`
}

type ManagedOriginalPolicyGrant struct {
	RunningRevision int64                       `json:"running_revision"`
	RunningEvidence workexecution.Input         `json:"running_evidence"`
	Policy          backingchange.RestartPolicy `json:"policy"`
	AdmittedAt      time.Time                   `json:"admitted_at"`
	ExpiresAt       time.Time                   `json:"expires_at"`
	Replay          bool                        `json:"replay"`
}

type ManagedOriginalPolicyReport struct {
	ActionRevision int64                            `json:"action_revision"`
	Observed       ManagedOriginalPolicyObservation `json:"observed"`
}

type ManagedOriginalPublishReport struct {
	PolicyRevision int64                            `json:"policy_revision"`
	Observed       ManagedOriginalPolicyObservation `json:"observed"`
}

type ManagedOriginalRecoveryResume struct {
	Retired         ManagedOriginalRetired      `json:"retired"`
	RetiredRevision int64                       `json:"retired_revision"`
	Start           *ManagedOriginalStartGrant  `json:"start,omitempty"`
	StartRevision   int64                       `json:"start_revision"`
	Running         *ManagedOriginalRunning     `json:"running,omitempty"`
	RunningRevision int64                       `json:"running_revision"`
	Policy          *ManagedOriginalPolicyGrant `json:"policy,omitempty"`
	PolicyAction    int64                       `json:"policy_action"`
	PolicyRevision  int64                       `json:"policy_revision"`
}
