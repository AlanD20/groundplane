package executionplan

import (
	"net/netip"
	"time"

	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

type ManagedPostgresAdoptionCompensationActionKind string

const (
	ManagedPostgresAdoptionDisableProxyRestart    ManagedPostgresAdoptionCompensationActionKind = "disable_proxy_restart"
	ManagedPostgresAdoptionStopProxy              ManagedPostgresAdoptionCompensationActionKind = "stop_proxy"
	ManagedPostgresAdoptionRemoveProxy            ManagedPostgresAdoptionCompensationActionKind = "remove_proxy"
	ManagedPostgresAdoptionDisablePrimaryRestart  ManagedPostgresAdoptionCompensationActionKind = "disable_primary_restart"
	ManagedPostgresAdoptionStopPrimary            ManagedPostgresAdoptionCompensationActionKind = "stop_primary"
	ManagedPostgresAdoptionRemovePrimary          ManagedPostgresAdoptionCompensationActionKind = "remove_primary"
	ManagedPostgresAdoptionRemoveUpstream         ManagedPostgresAdoptionCompensationActionKind = "remove_upstream"
	ManagedPostgresAdoptionRemoveSocket           ManagedPostgresAdoptionCompensationActionKind = "remove_socket"
	ManagedPostgresAdoptionStartIncumbent         ManagedPostgresAdoptionCompensationActionKind = "start_incumbent"
	ManagedPostgresAdoptionRestoreIncumbentPolicy ManagedPostgresAdoptionCompensationActionKind = "restore_incumbent_restart"
)

// ManagedPostgresAdoptionRuntimeBoundary retains both acknowledged effects and
// the last unacknowledged admission. An absent report never proves absence.
type ManagedPostgresAdoptionRuntimeBoundary struct {
	Grant  ManagedPostgresAdoptionRuntimeGrant   `json:"grant"`
	Report *ManagedPostgresAdoptionRuntimeReport `json:"report,omitempty"`
}

type ManagedPostgresAdoptionRecoveryBoundary struct {
	Disable       *ManagedPostgresAdoptionFenceGrant       `json:"disable"`
	Shutdown      *ManagedPostgresAdoptionFenceGrant       `json:"shutdown,omitempty"`
	FenceReport   ManagedPostgresAdoptionFenceReport       `json:"fence_report,omitzero"`
	FenceEvidence workexecution.Input                      `json:"fence_evidence,omitzero"`
	FenceRevision int64                                    `json:"fence_revision,omitempty"`
	Runtime       []ManagedPostgresAdoptionRuntimeBoundary `json:"runtime,omitempty"`
}

type ManagedPostgresAdoptionCompensationAction struct {
	AttemptID        string                                        `json:"attempt_id"`
	ForwardAttemptID string                                        `json:"forward_attempt_id"`
	WorkInput        workexecution.Input                           `json:"work_input"`
	Approved         workexecution.Input                           `json:"approved"`
	BoundaryRevision int64                                         `json:"boundary_revision"`
	BoundaryEvidence workexecution.Input                           `json:"boundary_evidence"`
	PreviousRevision int64                                         `json:"previous_revision"`
	PreviousEvidence workexecution.Input                           `json:"previous_evidence"`
	Action           ManagedPostgresAdoptionCompensationActionKind `json:"action"`
	Target           string                                        `json:"target"`
	ObjectID         string                                        `json:"object_id,omitempty"`
	StartedAt        time.Time                                     `json:"started_at,omitzero"`
}

type ManagedPostgresAdoptionCompensationGrant struct {
	Action     ManagedPostgresAdoptionCompensationAction  `json:"action"`
	Revision   int64                                      `json:"revision"`
	AdmittedAt time.Time                                  `json:"admitted_at"`
	ExpiresAt  time.Time                                  `json:"expires_at"`
	Fresh      bool                                       `json:"fresh"`
	Saved      *ManagedPostgresAdoptionCompensationReport `json:"saved,omitempty"`
}

type ManagedPostgresAdoptionCompensationReport struct {
	Action          ManagedPostgresAdoptionCompensationAction `json:"action"`
	GrantRevision   int64                                     `json:"grant_revision"`
	ObjectID        string                                    `json:"object_id,omitempty"`
	StartedAt       time.Time                                 `json:"started_at,omitzero"`
	ObservedAt      time.Time                                 `json:"observed_at"`
	Absent          bool                                      `json:"absent,omitempty"`
	Stopped         bool                                      `json:"stopped,omitempty"`
	RestartDisabled bool                                      `json:"restart_disabled,omitempty"`
}

type ManagedPostgresAdoptionCompensationBoundary struct {
	Grant    ManagedPostgresAdoptionCompensationGrant   `json:"grant"`
	Report   *ManagedPostgresAdoptionCompensationReport `json:"report,omitempty"`
	Revision int64                                      `json:"revision,omitempty"`
	Evidence workexecution.Input                        `json:"evidence,omitzero"`
}

// ManagedPostgresAdoptionCompensated attests the exact restored Direct
// incumbent after the terminal compensation receipt.
type ManagedPostgresAdoptionCompensated struct {
	ContainerID        string                                    `json:"container_id"`
	StartedAt          time.Time                                 `json:"started_at"`
	RestartDisabled    bool                                      `json:"restart_disabled"`
	Primary            postgres16protocol.RecoveryCatalogPrimary `json:"primary"`
	ConsumerDockerID   string                                    `json:"consumer_docker_id"`
	ConsumerEndpointID string                                    `json:"consumer_endpoint_id"`
	ConsumerIP         netip.Addr                                `json:"consumer_ip"`
	StableAlias        string                                    `json:"stable_alias"`
	Revision           int64                                     `json:"revision"`
	Evidence           workexecution.Input                       `json:"evidence"`
	ObservedAt         time.Time                                 `json:"observed_at"`
}
