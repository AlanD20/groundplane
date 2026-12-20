package executionplan

import (
	"bytes"
	"encoding/json"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

// The assignment can carry its retained preflight plus the rollback plan and
// the bounded typed checkpoints accumulated after fencing.
const maximumManagedPostgresRollbackAssignmentBytes = ManagedPostgresRollbackPreflightRecordBytes + 128*1024

// ManagedPostgresRollbackAssignment is a read-only projection of admitted
// Managed rollback. Preflight and fence receipts are historical evidence.
// This delivery grants no host mutation.
type ManagedPostgresRollbackAssignment struct {
	Plan                         backingchange.RollbackPlan                     `json:"plan"`
	ForwardPlan                  backingchange.Plan                             `json:"forward_plan"`
	ForwardCutover               backingchange.Cutover                          `json:"forward_cutover"`
	Authority                    backingchange.ManagedPostgresRollbackAuthority `json:"authority"`
	Endpoint                     backingchange.ManagedEndpointAuthority         `json:"endpoint"`
	Current                      backingchange.ManagedPostgresTopology          `json:"current"`
	Original                     backingchange.ManagedPostgresTopology          `json:"original"`
	OriginalFence                PostgresRollbackFencedRuntime                  `json:"original_fence"`
	Progress                     backingchange.RollbackCutover                  `json:"progress"`
	ReadRevision                 int64                                          `json:"read_revision"`
	StateRevision                int64                                          `json:"state_revision"`
	CheckpointRevision           int64                                          `json:"checkpoint_revision,omitempty"`
	PreflightRevision            int64                                          `json:"preflight_revision,omitempty"`
	Preflight                    *ManagedPostgresRollbackPreflightObservation   `json:"preflight,omitempty"`
	FenceRevision                int64                                          `json:"fence_revision,omitempty"`
	FenceProof                   workexecution.Input                            `json:"fence_proof,omitzero"`
	Fenced                       *ManagedPostgresRollbackFencedObservation      `json:"fenced,omitempty"`
	OriginalVerificationRevision int64                                          `json:"original_verification_revision,omitempty"`
	OriginalVerificationProof    workexecution.Input                            `json:"original_verification_proof,omitzero"`
	OriginalVerified             *ManagedPostgresRollbackOriginalObservation    `json:"original_verified,omitempty"`
	StartedRevision              int64                                          `json:"started_revision,omitempty"`
	StartedProof                 workexecution.Input                            `json:"started_proof,omitzero"`
	Started                      *ManagedPostgresRollbackStartedObservation     `json:"started,omitempty"`
	SwitchRevision               int64                                          `json:"switch_revision,omitempty"`
	SwitchProof                  workexecution.Input                            `json:"switch_proof,omitzero"`
	Switched                     *ManagedPostgresRollbackSwitchObservation      `json:"switched,omitempty"`
	ServingRevision              int64                                          `json:"serving_revision,omitempty"`
	ServingProof                 workexecution.Input                            `json:"serving_proof,omitzero"`
	Serving                      *ManagedPostgresRollbackServingObservation     `json:"serving,omitempty"`

	OriginalReplicationCleanup *backingchange.PostgresRollbackReplicationCleanup `json:"original_replication_cleanup,omitempty"`
}

type managedPostgresRollbackAssignmentWire struct {
	ManagedPostgresRollbackAssignment
	StartedAtUnixNano int64 `json:"attempt_started_at_unix_nano,omitempty"`
}

func EncodeManagedPostgresRollbackAssignment(
	attempt workexecution.Attempt,
	snapshot ManagedPostgresRollbackAssignment,
) (
	*agentpb.BackingChangeAssignment, error,
) {
	identity, err := workexecution.EncodeAgentAttempt(attempt)
	if err != nil {
		return nil, err
	}
	encoded, err := canonicalManagedPostgresRollbackAssignment(attempt, snapshot)
	if err != nil {
		return nil, err
	}
	return &agentpb.BackingChangeAssignment{Attempt: identity, ManagedPostgresRollback: encoded}, nil
}

func OpenManagedPostgresRollbackAssignment(wire *agentpb.BackingChangeAssignment, identity workexecution.Identity) (
	workexecution.Attempt, ManagedPostgresRollbackAssignment, error,
) {
	var zero ManagedPostgresRollbackAssignment
	raw := wire.GetManagedPostgresRollback()
	if wire == nil || len(raw) == 0 || len(raw) > maximumManagedPostgresRollbackAssignmentBytes ||
		RejectUnknown(wire) != nil ||
		!proto.Equal(wire, &agentpb.BackingChangeAssignment{Attempt: wire.GetAttempt(), ManagedPostgresRollback: raw}) {
		return workexecution.Attempt{}, zero, invalidBackingChangeDelivery()
	}
	attempt, err := workexecution.DecodeAgentAttempt(wire.GetAttempt(), identity)
	if err != nil {
		return workexecution.Attempt{}, zero, err
	}
	var payload managedPostgresRollbackAssignmentWire
	if json.Unmarshal(raw, &payload) != nil {
		return workexecution.Attempt{}, zero, invalidBackingChangeDelivery()
	}
	if payload.StartedAtUnixNano != 0 {
		started := time.Unix(0, payload.StartedAtUnixNano).UTC()
		attempt.StartedAt = &started
	}
	canonical, err := canonicalManagedPostgresRollbackAssignment(attempt, payload.ManagedPostgresRollbackAssignment)
	if err != nil || !bytes.Equal(canonical, raw) {
		return workexecution.Attempt{}, zero, invalidBackingChangeDelivery()
	}
	return attempt, payload.ManagedPostgresRollbackAssignment, nil
}

func canonicalManagedPostgresRollbackAssignment(
	attempt workexecution.Attempt,
	snapshot ManagedPostgresRollbackAssignment,
) ([]byte, error) {
	if err := validateManagedPostgresRollbackSelection(attempt, snapshot); err != nil {
		return nil, err
	}
	payload := managedPostgresRollbackAssignmentWire{ManagedPostgresRollbackAssignment: snapshot}
	if attempt.StartedAt != nil {
		if !canonicalManagedPostgresRollbackInstant(*attempt.StartedAt) {
			return nil, invalidBackingChangeDelivery()
		}
		payload.StartedAtUnixNano = attempt.StartedAt.UnixNano()
	}
	if snapshot.Fenced != nil {
		if err := validateManagedPostgresRollbackFencedPair(attempt, snapshot, *snapshot.Fenced); err != nil {
			return nil, err
		}
		if snapshot.OriginalVerified != nil {
			if err := validateManagedPostgresRollbackOriginalReadback(
				attempt,
				snapshot,
				*snapshot.OriginalVerified,
			); err != nil {
				return nil, err
			}
		}
		if snapshot.Started != nil {
			if err := validateManagedPostgresRollbackStartedReadback(attempt, snapshot, *snapshot.Started); err != nil {
				return nil, err
			}
		}
		if snapshot.Switched != nil {
			if err := validateManagedPostgresRollbackSwitchReadback(attempt, snapshot, *snapshot.Switched); err != nil {
				return nil, err
			}
		}
		if snapshot.Serving != nil {
			if err := validateManagedPostgresRollbackServingReadback(attempt, snapshot, *snapshot.Serving); err != nil {
				return nil, err
			}
		}
	} else if snapshot.Preflight != nil {
		if _, err := validateManagedPostgresRollbackPreflightObservation(
			attempt,
			snapshot,
			*snapshot.Preflight,
		); err != nil {
			return nil, err
		}
	}
	raw, err := json.Marshal(payload)
	if err != nil || len(raw) > maximumManagedPostgresRollbackAssignmentBytes {
		return nil, invalidBackingChangeDelivery()
	}
	return raw, nil
}

func validateManagedPostgresRollbackSelection(
	attempt workexecution.Attempt,
	snapshot ManagedPostgresRollbackAssignment,
) error {
	original, fenced, progress := snapshot.Original, snapshot.OriginalFence, snapshot.Progress
	if attempt.Validate() != nil || attempt.Direction != workexecution.Forward ||
		attempt.Executor.Executor != workexecution.Agent ||
		attempt.FinishedAt != nil ||
		snapshot.StateRevision <= 0 ||
		snapshot.StateRevision > snapshot.ReadRevision ||
		snapshot.Preflight == nil && snapshot.PreflightRevision != 0 ||
		snapshot.Preflight != nil && (snapshot.PreflightRevision <= snapshot.StateRevision ||
			snapshot.PreflightRevision > snapshot.ReadRevision || attempt.StartedAt == nil) ||
		progress.Pending != nil ||
		len(progress.Receipts) != 0 ||
		progress.Plan != snapshot.Authority.Plan ||
		progress.Validate(snapshot.Plan) != nil ||
		snapshot.Plan.Request.Reconciliation != (workexecution.Input{}) ||
		snapshot.ForwardPlan.PriorRuntime == nil ||
		snapshot.Current != snapshot.Authority.Current ||
		original != snapshot.Authority.Original ||
		!fenced.valid() ||
		!canonicalManagedPostgresRollbackInstant(fenced.StartedAt) ||
		!canonicalManagedPostgresRollbackInstant(fenced.FinishedAt) ||
		fenced.ContainerID != original.Primary.ContainerID ||
		!fenced.StartedAt.Equal(original.Primary.StartedAt) ||
		!fenced.FinishedAt.Equal(snapshot.Authority.OriginalStoppedAt) ||
		fenced.Storage != original.PrimaryStorage {
		return invalidBackingChangeDelivery()
	}
	prior, err := original.Reference(snapshot.ForwardPlan.PriorRuntime.ID)
	if snapshot.ForwardPlan.Operation == backingchange.ChangeRuntime {
		pin, pinErr := snapshot.Authority.Retirement.Isolation.Intent.Original.Reference(
			snapshot.ForwardPlan.PriorRuntime.ID,
		)
		prior, err = pin.Runtime, pinErr
	}
	if err != nil || prior != *snapshot.ForwardPlan.PriorRuntime || prior != snapshot.Endpoint.Original.Runtime {
		return invalidBackingChangeDelivery()
	}
	if snapshot.OriginalReplicationCleanup.ValidateForward(
		snapshot.ForwardPlan.Operation,
		&snapshot.Authority.Retirement.Isolation,
	) != nil {
		return invalidBackingChangeDelivery()
	}
	if !validManagedPostgresRollbackCheckpoint(attempt, snapshot) {
		return invalidBackingChangeDelivery()
	}
	_, err = backingchange.OpenManagedPostgresRollbackAuthority(
		snapshot.Plan,
		snapshot.ForwardPlan,
		snapshot.ForwardCutover,
		snapshot.Endpoint,
		snapshot.Authority,
		attempt.Input,
		attempt.Executor.HostID,
	)
	return err
}

func validManagedPostgresRollbackCheckpoint(
	attempt workexecution.Attempt,
	snapshot ManagedPostgresRollbackAssignment,
) bool {
	latest := snapshot.FenceRevision
	if snapshot.OriginalVerified == nil {
		if snapshot.OriginalVerificationRevision != 0 || snapshot.OriginalVerificationProof != (workexecution.Input{}) {
			return false
		}
	} else {
		if snapshot.Fenced == nil || snapshot.OriginalVerificationRevision <= snapshot.FenceRevision ||
			snapshot.OriginalVerificationRevision <= snapshot.OriginalVerified.Recovery.Revision ||
			snapshot.OriginalVerificationRevision > snapshot.ReadRevision ||
			!validManagedEndpointReference(attempt, snapshot.OriginalVerificationProof) ||
			snapshot.OriginalVerificationProof == snapshot.FenceProof ||
			snapshot.OriginalVerificationProof == snapshot.Fenced.PreflightEvidence {
			return false
		}
		latest = snapshot.OriginalVerificationRevision
	}
	if snapshot.Started == nil {
		if snapshot.StartedRevision != 0 || snapshot.StartedProof != (workexecution.Input{}) {
			return false
		}
	} else {
		if snapshot.Fenced == nil || snapshot.OriginalVerified == nil || snapshot.Started.GrantRevision <= snapshot.OriginalVerificationRevision ||
			snapshot.StartedRevision <= snapshot.Started.GrantRevision || snapshot.StartedRevision <= snapshot.Started.Recovery.Revision ||
			snapshot.StartedRevision > snapshot.ReadRevision ||
			!validManagedEndpointReference(attempt, snapshot.StartedProof) || snapshot.StartedProof == snapshot.OriginalVerificationProof ||
			snapshot.StartedProof == snapshot.FenceProof ||
			snapshot.StartedProof == snapshot.Fenced.PreflightEvidence {
			return false
		}
		latest = snapshot.StartedRevision
	}
	if snapshot.Switched == nil {
		if snapshot.SwitchRevision != 0 || snapshot.SwitchProof != (workexecution.Input{}) {
			return false
		}
	} else {
		switched := snapshot.Switched
		if snapshot.Fenced == nil || snapshot.OriginalVerified == nil || snapshot.Started == nil ||
			switched.GrantRevision <= snapshot.StartedRevision || switched.DispatchRevision <= switched.GrantRevision ||
			snapshot.SwitchRevision <= switched.DispatchRevision || snapshot.SwitchRevision <= switched.Recovery.Revision ||
			snapshot.SwitchRevision > snapshot.ReadRevision ||
			!validManagedEndpointReference(
				attempt,
				snapshot.SwitchProof,
			) || snapshot.SwitchProof == snapshot.StartedProof ||
			snapshot.SwitchProof == snapshot.OriginalVerificationProof || snapshot.SwitchProof == snapshot.FenceProof ||
			snapshot.SwitchProof == snapshot.Fenced.PreflightEvidence {
			return false
		}
		latest = snapshot.SwitchRevision
	}
	if snapshot.Serving == nil {
		if snapshot.ServingRevision != 0 || snapshot.ServingProof != (workexecution.Input{}) {
			return false
		}
	} else {
		serving := snapshot.Serving
		if snapshot.Fenced == nil || snapshot.OriginalVerified == nil || snapshot.Started == nil || snapshot.Switched == nil ||
			serving.GrantRevision <= snapshot.SwitchRevision || serving.DispatchRevision <= serving.GrantRevision ||
			snapshot.ServingRevision <= serving.DispatchRevision || snapshot.ServingRevision <= serving.Recovery.Revision ||
			snapshot.ServingRevision > snapshot.ReadRevision ||
			!validManagedEndpointReference(attempt, snapshot.ServingProof) || snapshot.ServingProof == snapshot.SwitchProof ||
			snapshot.ServingProof == snapshot.StartedProof || snapshot.ServingProof == snapshot.OriginalVerificationProof ||
			snapshot.ServingProof == snapshot.FenceProof ||
			snapshot.ServingProof == snapshot.Fenced.PreflightEvidence {
			return false
		}
		latest = snapshot.ServingRevision
	}
	if snapshot.CheckpointRevision != latest {
		return false
	}
	if snapshot.Fenced == nil {
		return snapshot.FenceRevision == 0 && snapshot.FenceProof == (workexecution.Input{})
	}
	return snapshot.Preflight != nil && attempt.StartedAt != nil &&
		snapshot.FenceRevision <= snapshot.ReadRevision && snapshot.Fenced.GrantRevision > snapshot.PreflightRevision &&
		snapshot.FenceRevision > snapshot.Fenced.Recovery.Revision &&
		snapshot.FenceRevision > snapshot.Fenced.GrantRevision && validManagedEndpointReference(attempt, snapshot.FenceProof) &&
		snapshot.FenceProof != snapshot.Fenced.PreflightEvidence
}
