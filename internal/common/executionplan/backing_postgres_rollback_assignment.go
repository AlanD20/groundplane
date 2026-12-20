package executionplan

import (
	"bytes"
	"encoding/json"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

const maximumPostgresRollbackAssignmentBytes = 64 * 1024

// PostgresRollbackAssignment is the non-secret native rollback projection.
// The outer message identifies the assigned attempt. Progress is retained
// evidence for reconciliation and does not issue new action authority.
type PostgresRollbackAssignment struct {
	ReadRevision             int64                                                    `json:"read_revision"`
	StateRevision            int64                                                    `json:"state_revision"`
	CheckpointRevision       int64                                                    `json:"checkpoint_revision,omitempty"`
	ForwardPlan              backingchange.Plan                                       `json:"forward_plan"`
	ForwardProgress          backingchange.Cutover                                    `json:"forward_progress"`
	Plan                     backingchange.RollbackPlan                               `json:"plan"`
	Progress                 backingchange.RollbackCutover                            `json:"progress"`
	OriginalRuntime          backingchange.DirectPredecessor                          `json:"original_runtime"`
	OriginalReplication      *backingchange.PostgresReplicationRuntimePin             `json:"original_replication,omitempty"`
	OriginalReplicationFence *backingchange.PostgresReplicationWriterFenceObservation `json:"original_replication_fence,omitempty"`
	OriginalFence            PostgresRollbackFencedRuntime                            `json:"original_fence"`
	Serving                  PostgresServingObservation                               `json:"serving"`
	Stages                   PostgresRollbackAssignmentStages                         `json:"stages"`

	OriginalReplicationCleanup *backingchange.PostgresRollbackReplicationCleanup `json:"original_replication_cleanup,omitempty"`
}

type PostgresRollbackAssignmentStages struct {
	FenceGrantRevision           int64                                     `json:"fence_grant_revision,omitempty"`
	DisableRestartRevision       int64                                     `json:"disable_restart_revision,omitempty"`
	ShutdownRevision             int64                                     `json:"shutdown_revision,omitempty"`
	FenceRevision                int64                                     `json:"fence_revision,omitempty"`
	VerifyRevision               int64                                     `json:"verify_revision,omitempty"`
	EnableRevision               int64                                     `json:"enable_revision,omitempty"`
	StartedRevision              int64                                     `json:"started_revision,omitempty"`
	ServingRevision              int64                                     `json:"serving_revision,omitempty"`
	RestartPolicyActionRevision  int64                                     `json:"restart_policy_action_revision,omitempty"`
	RestartPolicyReceiptRevision int64                                     `json:"restart_policy_receipt_revision,omitempty"`
	FenceRecordedAt              time.Time                                 `json:"fence_recorded_at,omitzero"`
	EnableRecordedAt             time.Time                                 `json:"enable_recorded_at,omitzero"`
	StartedRecordedAt            time.Time                                 `json:"started_recorded_at,omitzero"`
	ServingRecordedAt            time.Time                                 `json:"serving_recorded_at,omitzero"`
	Preflight                    *PostgresRollbackPreflight                `json:"preflight,omitempty"`
	Fence                        *PostgresRollbackFenceReport              `json:"fence,omitempty"`
	VerifiedOriginal             *PostgresRollbackOriginalReport           `json:"verified_original,omitempty"`
	EnableOriginal               *PostgresRollbackAssignmentEnableOriginal `json:"enable_original,omitempty"`
	Started                      *PostgresRollbackStartedReport            `json:"started,omitempty"`
	Serving                      *PostgresRollbackServingReport            `json:"serving,omitempty"`
}

type PostgresRollbackAssignmentEnableOriginal struct {
	VerifyRevision int64                          `json:"verify_revision"`
	Observation    PostgresRollbackOriginalReport `json:"observation"`
}

func EncodePostgresRollbackAssignment(attempt workexecution.Attempt, snapshot PostgresRollbackAssignment) (
	*agentpb.BackingChangeAssignment, error,
) {
	if attempt.StartedAt == nil && snapshot.CheckpointRevision != 0 {
		return nil, invalidBackingChangeDelivery()
	}
	identity, err := workexecution.EncodeAgentAttempt(attempt)
	if err != nil {
		return nil, err
	}
	encoded, err := canonicalPostgresRollbackAssignment(attempt, snapshot)
	if err != nil {
		return nil, err
	}
	return &agentpb.BackingChangeAssignment{Attempt: identity, PostgresRollback: encoded}, nil
}

func OpenPostgresRollbackAssignment(message *agentpb.BackingChangeAssignment, identity workexecution.Identity) (
	workexecution.Attempt, PostgresRollbackAssignment, error,
) {
	var zero PostgresRollbackAssignment
	raw := message.GetPostgresRollback()
	if message == nil || len(raw) == 0 || len(raw) > maximumPostgresRollbackAssignmentBytes ||
		RejectUnknown(message) != nil ||
		len(message.GetManagedPostgresRollback()) != 0 ||
		len(message.GetPlan()) != 0 ||
		len(message.GetRestoreArtifact()) != 0 ||
		len(message.GetRuntimeInput()) != 0 ||
		len(message.GetPriorRuntimeInput()) != 0 ||
		len(message.GetCutoverProgress()) != 0 ||
		message.GetPendingGrantRevision() != 0 ||
		len(message.GetPriorAbsenceInput()) != 0 ||
		message.GetVerifiedPostgresCandidate() != nil ||
		message.GetStartedPostgresCandidate() != nil ||
		message.GetStartedPostgresDispatchRevision() != 0 ||
		len(message.GetManagedEndpointAuthority()) != 0 ||
		message.GetManagedEndpointInput() != nil ||
		message.GetVerifiedMysqlFinalData() != nil ||
		message.GetVerifiedMysqlStarted() != nil ||
		message.GetVerifiedMysqlEndpoint() != nil ||
		message.GetVerifiedMysqlServing() != nil {
		return workexecution.Attempt{}, zero, invalidBackingChangeDelivery()
	}
	attempt, err := workexecution.DecodeAgentAttempt(message.GetAttempt(), identity)
	if err != nil {
		return workexecution.Attempt{}, zero, err
	}
	var snapshot PostgresRollbackAssignment
	if err := json.Unmarshal(raw, &snapshot); err != nil {
		return workexecution.Attempt{}, zero, invalidBackingChangeDelivery()
	}
	canonical, err := canonicalPostgresRollbackAssignment(attempt, snapshot)
	if err != nil || !bytes.Equal(canonical, raw) {
		return workexecution.Attempt{}, zero, invalidBackingChangeDelivery()
	}
	return attempt, snapshot, nil
}

func canonicalPostgresRollbackAssignment(
	attempt workexecution.Attempt,
	snapshot PostgresRollbackAssignment,
) ([]byte, error) {
	if err := validatePostgresRollbackAssignment(attempt, snapshot); err != nil {
		return nil, err
	}
	raw, err := json.Marshal(snapshot)
	if err != nil || len(raw) > maximumPostgresRollbackAssignmentBytes {
		return nil, invalidBackingChangeDelivery()
	}
	return raw, nil
}

func validatePostgresRollbackAssignment(attempt workexecution.Attempt, snapshot PostgresRollbackAssignment) error {
	forward, progress, rollback := snapshot.ForwardPlan, snapshot.ForwardProgress, snapshot.Plan
	if attempt.Direction != workexecution.Forward || attempt.Input != snapshot.Progress.Plan ||
		forward.Mode != backingchange.Direct || !backingchange.IsPostgresRollbackSourceOperation(forward.Operation) || forward.PriorRuntime == nil ||
		rollback.Mode != backingchange.Direct || rollback.Request.Reconciliation != (workexecution.Input{}) ||
		len(
			progress.Receipts,
		) != 6 || progress.Pending != nil || progress.Receipts[5].Effect.Step != backingchange.VerifyServing ||
		rollback.ValidateForward(forward, progress) != nil || snapshot.Progress.Validate(rollback) != nil {
		return invalidBackingChangeDelivery()
	}
	original, fenced, serving := snapshot.OriginalRuntime, snapshot.OriginalFence, snapshot.Serving.Candidate
	root, err := backingInstanceVolumeRoot(forward, original.AuthorizedVolumeDirectory)
	if err != nil {
		return err
	}
	sealed, err := canonicalBackingPredecessor(original, root)
	if err != nil ||
		original.HostID != attempt.Executor.HostID || original.Target.Engine != backingchange.Postgres ||
		original.Target.ProjectID != forward.BackingProject || original.Target.EnvironmentID != forward.Environment ||
		original.Target.ServiceID != forward.Service || original.Target.DataVolumeID != forward.PriorVolume ||
		original.ServingRevision > snapshot.ReadRevision {
		return invalidBackingChangeDelivery()
	}
	if _, err := OpenPostgresRollbackOriginalPredecessor(sealed, forward, attempt.Executor.HostID, root, original, snapshot.OriginalReplication); err != nil {
		return err
	}
	if pin := snapshot.OriginalReplication; pin != nil {
		if snapshot.OriginalReplicationFence == nil || pin.Storage != fenced.Storage ||
			snapshot.OriginalReplicationFence.Intent.Original != *pin {
			return invalidBackingChangeDelivery()
		}
		fence, err := snapshot.OriginalReplicationFence.Reference()
		if err != nil || fence != progress.Receipts[1].Proof ||
			snapshot.OriginalReplicationFence.Intent.Standby != progress.Receipts[0].Observed ||
			snapshot.OriginalReplicationFence.Intent.Effect != progress.Receipts[1].Effect {
			return invalidBackingChangeDelivery()
		}
	} else if snapshot.OriginalReplicationFence != nil {
		return invalidBackingChangeDelivery()
	}
	if snapshot.OriginalReplicationCleanup.ValidateForward(
		forward.Operation,
		snapshot.OriginalReplicationFence,
	) != nil {
		return invalidBackingChangeDelivery()
	}
	network, err := networkname.New(original.ConsumerNetworkID)
	if err != nil || network != serving.Network || snapshot.Serving.Validate() != nil || !fenced.valid() ||
		fenced.ContainerID != original.Target.ContainerID || !fenced.StartedAt.Equal(original.Target.StartedAt) ||
		fenced.ContainerID == serving.Prepared.ContainerID ||
		forward.Operation.ReplacesFromRecoveryPoint() && fenced.FinishedAt.After(serving.StartedAt) ||
		forward.Operation == backingchange.ChangeRuntime && fenced.FinishedAt.Before(snapshot.Serving.ObservedAt) ||
		fenced.Storage == (backingchange.PostgresStorageIdentity{Device: serving.Prepared.DataDevice, Inode: serving.Prepared.DataInode}) {
		return invalidBackingChangeDelivery()
	}
	dormant, err := serving.Prepared.Generation()
	if err != nil || serving.Prepared.Input != forward.CandidateInput || dormant != rollback.Candidate ||
		dormant != progress.Receipts[5].Observed {
		return invalidBackingChangeDelivery()
	}
	// A runtime change verifies a private replication standby before enabling
	// a separate serving incarnation. Recovery-point replacements seal the
	// dormant serving generation at the first verification.
	if forward.Operation.ReplacesFromRecoveryPoint() &&
		(dormant != progress.Receipts[0].Observed || dormant.Runtime != progress.Receipts[0].Proof) {
		return invalidBackingChangeDelivery()
	}
	return validatePostgresRollbackAssignmentStages(attempt, snapshot)
}

func validatePostgresRollbackAssignmentStages(
	attempt workexecution.Attempt,
	snapshot PostgresRollbackAssignment,
) error {
	stages, receipts, pending := snapshot.Stages, snapshot.Progress.Receipts, snapshot.Progress.Pending
	if snapshot.StateRevision <= 0 || snapshot.StateRevision > snapshot.ReadRevision || len(receipts) == 4 ||
		len(receipts) > 5 {
		return invalidBackingChangeDelivery()
	}
	if !validPostgresRollbackRestartPolicyRevisions(snapshot) {
		return invalidBackingChangeDelivery()
	}
	if stages.FenceGrantRevision == 0 {
		if stages != (PostgresRollbackAssignmentStages{}) || snapshot.CheckpointRevision != 0 || len(receipts) != 0 ||
			pending != nil {
			return invalidBackingChangeDelivery()
		}
		return nil
	}
	for _, receipt := range receipts {
		if receipt.Proof.ID != snapshot.Progress.Plan.ID {
			return invalidBackingChangeDelivery()
		}
	}
	if snapshot.CheckpointRevision != snapshot.StateRevision || stages.FenceGrantRevision < 0 ||
		stages.FenceGrantRevision > snapshot.StateRevision || stages.Preflight == nil || !stages.Preflight.valid() ||
		stages.Preflight.Original != snapshot.OriginalFence || stages.Preflight.Serving != snapshot.Serving.Candidate ||
		!validRollbackAssignmentInstant(
			stages.Preflight.ObservedAt,
			attempt,
		) || stages.Preflight.ObservedAt.Before(snapshot.Serving.ObservedAt) ||
		stages.DisableRestartRevision != 0 &&
			(stages.DisableRestartRevision <= stages.FenceGrantRevision || stages.DisableRestartRevision > snapshot.ReadRevision) ||
		stages.ShutdownRevision != 0 &&
			(stages.DisableRestartRevision == 0 || stages.ShutdownRevision <= stages.DisableRestartRevision ||
				stages.ShutdownRevision > snapshot.ReadRevision) {
		return invalidBackingChangeDelivery()
	}
	if len(receipts) == 0 {
		if pending == nil || pending.Step != backingchange.FenceCurrent ||
			snapshot.StateRevision != stages.FenceGrantRevision ||
			stages.FenceRevision != 0 ||
			stages.Fence != nil ||
			!stages.FenceRecordedAt.IsZero() ||
			hasRollbackOriginalAssignment(stages) {
			return invalidBackingChangeDelivery()
		}
		return nil
	}
	fence := stages.Fence
	started := snapshot.Serving.Candidate
	if stages.ShutdownRevision == 0 || stages.FenceRevision <= stages.ShutdownRevision ||
		stages.FenceRevision > snapshot.StateRevision ||
		fence == nil ||
		fence.GrantRevision != stages.FenceGrantRevision ||
		fence.Original != snapshot.OriginalFence ||
		!validPostgresRollbackFencePair(fence.Original, fence.Candidate, fence.ObservedAt) ||
		fence.Candidate.ContainerID != started.Prepared.ContainerID ||
		!fence.Candidate.StartedAt.Equal(started.StartedAt) ||
		fence.Candidate.Storage != (backingchange.PostgresStorageIdentity{Device: started.Prepared.DataDevice, Inode: started.Prepared.DataInode}) ||
		fence.Candidate.FinishedAt.Before(stages.Preflight.ObservedAt) ||
		!validRollbackAssignmentInstant(fence.ObservedAt, attempt) ||
		!validRollbackAssignmentInstant(stages.FenceRecordedAt, attempt) ||
		stages.FenceRecordedAt.Before(fence.ObservedAt) {
		return invalidBackingChangeDelivery()
	}
	if len(receipts) == 1 {
		if pending != nil || snapshot.StateRevision != stages.FenceRevision || hasRollbackOriginalAssignment(stages) {
			return invalidBackingChangeDelivery()
		}
		return nil
	}
	return validatePostgresRollbackAssignmentOriginal(attempt, snapshot)
}

func validPostgresRollbackRestartPolicyRevisions(snapshot PostgresRollbackAssignment) bool {
	stages := snapshot.Stages
	actionRevision, receiptRevision := stages.RestartPolicyActionRevision, stages.RestartPolicyReceiptRevision
	if actionRevision == 0 {
		return receiptRevision == 0
	}
	policy := snapshot.OriginalRuntime.Target.RestartPolicy.Name
	return len(snapshot.Progress.Receipts) == 5 && stages.Serving != nil && policy != "" && policy != "no" &&
		actionRevision > stages.ServingRevision && actionRevision <= snapshot.ReadRevision &&
		(receiptRevision == 0 || receiptRevision > actionRevision && receiptRevision <= snapshot.ReadRevision)
}

func hasRollbackOriginalAssignment(stages PostgresRollbackAssignmentStages) bool {
	return stages.VerifyRevision != 0 || stages.VerifiedOriginal != nil ||
		stages.EnableRevision != 0 || stages.EnableOriginal != nil || !stages.EnableRecordedAt.IsZero() ||
		hasRollbackStartedAssignment(stages)
}

func validatePostgresRollbackAssignmentOriginal(
	attempt workexecution.Attempt,
	snapshot PostgresRollbackAssignment,
) error {
	stages, receipts, pending := snapshot.Stages, snapshot.Progress.Receipts, snapshot.Progress.Pending
	verified := stages.VerifiedOriginal
	if stages.VerifyRevision <= stages.FenceRevision || stages.VerifyRevision > snapshot.StateRevision ||
		verified == nil || verified.FenceRevision != stages.FenceRevision ||
		verified.Original != stages.Fence.Original || verified.Candidate != stages.Fence.Candidate ||
		verified.OriginalImageID != snapshot.OriginalRuntime.Target.ImageID ||
		verified.OriginalArtifactSHA256 != snapshot.OriginalRuntime.AppliedArtifactSHA256 ||
		!validRollbackAssignmentInstant(
			verified.ObservedAt,
			attempt,
		) || verified.ObservedAt.Before(stages.FenceRecordedAt) {
		return invalidBackingChangeDelivery()
	}
	if len(receipts) == 2 && pending == nil {
		if snapshot.StateRevision != stages.VerifyRevision || stages.EnableRevision != 0 ||
			stages.EnableOriginal != nil || !stages.EnableRecordedAt.IsZero() || hasRollbackStartedAssignment(stages) {
			return invalidBackingChangeDelivery()
		}
		return nil
	}
	enable := stages.EnableOriginal
	if stages.EnableRevision <= stages.VerifyRevision || stages.EnableRevision > snapshot.StateRevision ||
		enable == nil || enable.VerifyRevision != stages.VerifyRevision {
		return invalidBackingChangeDelivery()
	}
	observed := enable.Observation.ObservedAt
	expected := *verified
	expected.ObservedAt = observed
	if enable.Observation != expected || !validRollbackAssignmentInstant(observed, attempt) ||
		observed.Before(verified.ObservedAt) ||
		!validRollbackAssignmentInstant(stages.EnableRecordedAt, attempt) ||
		stages.EnableRecordedAt.Before(observed) {
		return invalidBackingChangeDelivery()
	}
	if len(receipts) == 2 {
		if pending.Step != backingchange.EnableOriginal || stages.EnableRevision != snapshot.StateRevision ||
			hasRollbackStartedAssignment(stages) {
			return invalidBackingChangeDelivery()
		}
		return nil
	}
	if pending != nil || receipts[2].Effect.Step != backingchange.EnableOriginal ||
		!validPostgresRollbackAssignmentStarted(attempt, snapshot) {
		return invalidBackingChangeDelivery()
	}
	if len(receipts) == 3 {
		if stages.StartedRevision != snapshot.StateRevision || hasRollbackServingAssignment(stages) {
			return invalidBackingChangeDelivery()
		}
		return nil
	}
	if !validPostgresRollbackAssignmentServing(attempt, snapshot) {
		return invalidBackingChangeDelivery()
	}
	return nil
}

func hasRollbackStartedAssignment(stages PostgresRollbackAssignmentStages) bool {
	return stages.StartedRevision != 0 || stages.Started != nil || !stages.StartedRecordedAt.IsZero() ||
		hasRollbackServingAssignment(stages)
}

func validPostgresRollbackAssignmentStarted(attempt workexecution.Attempt, snapshot PostgresRollbackAssignment) bool {
	stages := snapshot.Stages
	started := stages.Started
	if started == nil || stages.StartedRevision <= stages.EnableRevision ||
		stages.StartedRevision > snapshot.StateRevision ||
		started.GrantRevision != stages.EnableRevision ||
		!started.valid(stages.EnableRecordedAt, attempt.Deadline) ||
		!validRollbackAssignmentInstant(started.ObservedAt, attempt) ||
		!validRollbackAssignmentInstant(stages.StartedRecordedAt, attempt) ||
		stages.StartedRecordedAt.Before(started.ObservedAt) {
		return false
	}
	original, serving := started.Original, snapshot.Serving.Candidate
	return original.ContainerID == snapshot.OriginalRuntime.Target.ContainerID &&
		original.LocalImageID == snapshot.OriginalRuntime.Target.ImageID && original.ArtifactSHA256 == snapshot.OriginalRuntime.AppliedArtifactSHA256 &&
		original.Storage == snapshot.OriginalFence.Storage && original.NetworkID == serving.NetworkID && original.EndpointID != serving.EndpointID &&
		original.StartedAt.After(
			snapshot.OriginalFence.FinishedAt,
		) && validRollbackAssignmentInstant(original.StartedAt, attempt) &&
		started.Candidate == stages.Fence.Candidate
}

func hasRollbackServingAssignment(stages PostgresRollbackAssignmentStages) bool {
	return stages.ServingRevision != 0 || stages.Serving != nil || !stages.ServingRecordedAt.IsZero()
}

func validPostgresRollbackAssignmentServing(attempt workexecution.Attempt, snapshot PostgresRollbackAssignment) bool {
	stages, receipts := snapshot.Stages, snapshot.Progress.Receipts
	report := stages.Serving
	started, endpoint, serving := receipts[2], receipts[3], receipts[4]
	if report == nil || stages.ServingRevision <= stages.StartedRevision ||
		stages.ServingRevision != snapshot.StateRevision ||
		report.StartedRevision != stages.StartedRevision ||
		!report.valid(stages.EnableRecordedAt, attempt.Deadline) ||
		report.Original != stages.Started.Original ||
		report.Candidate != stages.Started.Candidate ||
		report.PostmasterStartedAt.Location() != time.UTC ||
		report.CheckedAt.Before(stages.Started.ObservedAt) ||
		!validRollbackAssignmentInstant(report.CheckedAt, attempt) ||
		!validRollbackAssignmentInstant(report.ObservedAt, attempt) ||
		!validRollbackAssignmentInstant(stages.ServingRecordedAt, attempt) ||
		stages.ServingRecordedAt.Before(report.ObservedAt) ||
		stages.ServingRecordedAt.Before(stages.StartedRecordedAt) ||
		endpoint.Effect.Step != backingchange.SwitchToOriginal ||
		serving.Effect.Step != backingchange.VerifyOriginalServing ||
		endpoint.Proof == started.Proof ||
		serving.Proof == started.Proof ||
		endpoint.Proof == serving.Proof ||
		endpoint.Proof == attempt.Input ||
		serving.Proof == attempt.Input {
		return false
	}
	network, err := networkname.New(snapshot.OriginalRuntime.ConsumerNetworkID)
	return err == nil && report.NetworkName == network &&
		report.StableAlias == backingendpoint.New(snapshot.ForwardPlan.Service)
}

func validRollbackAssignmentInstant(at time.Time, attempt workexecution.Attempt) bool {
	start := attempt.AssignedAt
	if attempt.StartedAt != nil {
		start = *attempt.StartedAt
	}
	return postgresRollbackWireInstant(at) && at.Location() == time.UTC && !at.Before(start) &&
		at.Before(attempt.Deadline)
}
