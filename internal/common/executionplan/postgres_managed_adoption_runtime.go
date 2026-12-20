package executionplan

import (
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

// ValidateManagedPostgresAdoptionRuntimeArtifacts reopens the reviewed Work
// witness with the incumbent and both protected candidate artifacts.
func ValidateManagedPostgresAdoptionRuntimeArtifacts(input ManagedPostgresAdoptionAssignment, volumeRoot string) error {
	if !validManagedPostgresAdoptionArtifactWitness(input, volumeRoot) {
		return invalidManagedPostgresAdoptionPlan()
	}
	return nil
}

type ManagedPostgresAdoptionRuntimeActionKind string

const (
	ManagedPostgresAdoptionCreateUpstream       ManagedPostgresAdoptionRuntimeActionKind = "create_upstream"
	ManagedPostgresAdoptionCreateSocket         ManagedPostgresAdoptionRuntimeActionKind = "create_socket"
	ManagedPostgresAdoptionCreatePrimary        ManagedPostgresAdoptionRuntimeActionKind = "create_primary"
	ManagedPostgresAdoptionStartPrimary         ManagedPostgresAdoptionRuntimeActionKind = "start_primary"
	ManagedPostgresAdoptionCreateProxy          ManagedPostgresAdoptionRuntimeActionKind = "create_proxy"
	ManagedPostgresAdoptionStartProxy           ManagedPostgresAdoptionRuntimeActionKind = "start_proxy"
	ManagedPostgresAdoptionEnablePrimaryRestart ManagedPostgresAdoptionRuntimeActionKind = "enable_primary_restart"
	ManagedPostgresAdoptionEnableProxyRestart   ManagedPostgresAdoptionRuntimeActionKind = "enable_proxy_restart"
)

// ManagedPostgresAdoptionRuntimeAction binds one change to the incumbent
// fence and its immediate predecessor. DockerID is set for effects on an
// already recorded container.
type ManagedPostgresAdoptionRuntimeAction struct {
	AttemptID        string                                   `json:"attempt_id"`
	WorkInput        workexecution.Input                      `json:"work_input"`
	Approved         workexecution.Input                      `json:"approved"`
	FenceRevision    int64                                    `json:"fence_revision"`
	FenceEvidence    workexecution.Input                      `json:"fence_evidence"`
	Action           ManagedPostgresAdoptionRuntimeActionKind `json:"action"`
	Target           string                                   `json:"target"`
	PreviousRevision int64                                    `json:"previous_revision"`
	PreviousEvidence workexecution.Input                      `json:"previous_evidence"`
	DockerID         string                                   `json:"docker_id,omitempty"`
}

// Fresh is issued only by the transaction that creates the admission.
// Historical admissions may return their immutable report for readback.
type ManagedPostgresAdoptionRuntimeGrant struct {
	Action     ManagedPostgresAdoptionRuntimeAction  `json:"action"`
	Revision   int64                                 `json:"revision"`
	AdmittedAt time.Time                             `json:"admitted_at"`
	ExpiresAt  time.Time                             `json:"expires_at"`
	Fresh      bool                                  `json:"fresh"`
	Saved      *ManagedPostgresAdoptionRuntimeReport `json:"saved,omitempty"`
}

type ManagedPostgresAdoptionRuntimeReport struct {
	Action        ManagedPostgresAdoptionRuntimeAction `json:"action"`
	GrantRevision int64                                `json:"grant_revision"`
	ObjectID      string                               `json:"object_id"`
	StartedAt     time.Time                            `json:"started_at,omitzero"`
	ObservedAt    time.Time                            `json:"observed_at"`
}
