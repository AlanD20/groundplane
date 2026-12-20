package agent

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

const managedPostgresRollbackPreflightKind = "backing_change_managed_postgres_rollback_preflight"

func (session *backingChangeSession) runManagedPostgresRollback(ctx context.Context, attempt workexecution.Attempt,
	saved executionplan.ManagedPostgresRollbackAssignment,
) (workexecution.Attempt, error) {
	var zero workexecution.Attempt
	defer func() {
		if saved.Preflight != nil {
			clear(saved.Preflight.EnvoyReadback)
		}
	}()
	ack, err := session.native.StartAttempt(ctx, attempt)
	if err != nil {
		return zero, err
	}
	started, err := startManagedPostgresRollbackPreflight(ack, attempt, saved)
	if err != nil {
		return zero, err
	}
	attempt.StartedAt = &started
	if err := session.native.journal.BeginBackingChange(ctx, attempt); err != nil {
		return zero, err
	}
	if saved.Serving == nil {
		observe, cancel := context.WithDeadline(ctx, attempt.Deadline)
		defer cancel()
		if err := session.runManagedPostgresRollbackEffects(observe, attempt, &saved); err != nil {
			return zero, err
		}
	}
	if saved.Serving == nil {
		return zero, invalidNativeManagedPostgresRollback()
	}
	if !time.Now().Before(attempt.Deadline) {
		encoded, err := executionplan.EncodeManagedPostgresRollbackAssignment(attempt, saved)
		if err != nil {
			return zero, err
		}
		clear(encoded.GetManagedPostgresRollback())
		return session.native.publishBackingChangeCompletion(ctx, attempt, saved.ServingProof)
	}
	// Only the acknowledged serving checkpoint authorizes retiring the
	// discarded container. Replays must verify retirement before completion.
	retire, cancel := context.WithDeadline(ctx, attempt.Deadline)
	defer cancel()
	if err := composehelper.RetireManagedPostgresRollbackCandidate(retire, session.rollback, composehelper.ManagedPostgresRollbackFenceInput{
		Attempt: attempt, Assignment: saved, VolumeRoot: session.volumeRoot,
	}); err != nil {
		return zero, err
	}
	return session.native.publishBackingChangeCompletion(ctx, attempt, saved.ServingProof)
}

func (session *backingChangeSession) runManagedPostgresRollbackEffects(
	ctx context.Context,
	attempt workexecution.Attempt,
	saved *executionplan.ManagedPostgresRollbackAssignment,
) error {
	if saved.Preflight == nil {
		if err := session.prepareManagedPostgresRollbackPreflight(ctx, attempt, saved); err != nil {
			return err
		}
	} else if _, err := executionplan.ValidateManagedPostgresRollbackPreflight(attempt, *saved, *saved.Preflight); err != nil {
		return err
	}
	if saved.Fenced == nil {
		if err := session.fenceManagedPostgresRollbackCurrent(ctx, attempt, saved); err != nil {
			return err
		}
	}
	if saved.OriginalVerified == nil {
		if err := session.verifyManagedPostgresRollbackOriginal(ctx, attempt, saved); err != nil {
			return err
		}
	}
	if saved.Started == nil {
		if err := session.startManagedPostgresRollbackOriginal(ctx, attempt, saved); err != nil {
			return err
		}
	}
	if saved.Switched == nil {
		if err := session.switchManagedPostgresRollbackOriginal(ctx, attempt, saved); err != nil {
			return err
		}
	}
	return session.verifyManagedPostgresRollbackServing(ctx, attempt, saved)
}

func (session *backingChangeSession) prepareManagedPostgresRollbackPreflight(
	ctx context.Context,
	attempt workexecution.Attempt,
	saved *executionplan.ManagedPostgresRollbackAssignment,
) error {
	seen, err := composehelper.InspectManagedPostgresRollback(
		ctx,
		session.rollback,
		composehelper.ManagedPostgresRollbackPreflight{
			HostID:           attempt.Executor.HostID,
			VolumeRoot:       session.volumeRoot,
			ForwardOperation: saved.ForwardPlan.Operation,
			Retirement:       saved.Authority.Retirement,
			Current:          saved.Current,
			Original:         saved.Original,
			OriginalFence: managedPostgresOriginalFence(
				saved.OriginalFence,
			),
			OriginalStorage: saved.OriginalFence.Storage,
		},
	)
	if err != nil {
		return err
	}
	defer func() {
		// A successful preflight stays in scope until the complete local rollback stage returns.
		if saved.Preflight == nil {
			clear(seen.EnvoyReadback)
		}
	}()
	fence, err := nativePostgresRollbackFenced(seen.Original, seen.OriginalStorage)
	if err != nil || fence != saved.OriginalFence {
		return invalidNativeManagedPostgresRollback()
	}
	observation := executionplan.ManagedPostgresRollbackPreflightObservation{
		CurrentContainerID: seen.Current.ContainerID,
		CurrentStartedAt:   seen.Current.StartedAt.UTC(),
		CurrentStorage:     seen.CurrentStorage,
		OriginalStorage:    seen.OriginalStorage,
		OriginalFence:      fence,
		EnvoyReadback:      seen.EnvoyReadback,
		ObservedAt:         seen.ObservedAt,
	}
	revision, err := session.native.reportManagedPostgresRollbackPreflight(ctx, attempt, *saved, observation)
	if err != nil {
		return err
	}
	saved.Preflight, saved.PreflightRevision, saved.ReadRevision = &observation, revision, revision
	return nil
}

func startManagedPostgresRollbackPreflight(
	ack *agentpb.WorkStartAck,
	attempt workexecution.Attempt,
	saved executionplan.ManagedPostgresRollbackAssignment,
) (time.Time, error) {
	started, reconcile, err := workexecution.DecodeAgentStartAck(ack, attempt)
	if err != nil {
		return time.Time{}, err
	}
	if (saved.Preflight == nil) != (saved.PreflightRevision == 0) ||
		saved.Preflight != nil && (!reconcile || saved.Preflight.ObservedAt.Before(started)) ||
		saved.OriginalVerified != nil && saved.Fenced == nil ||
		saved.OriginalVerified == nil &&
			(saved.OriginalVerificationRevision != 0 || saved.OriginalVerificationProof != (workexecution.Input{})) ||
		saved.Started != nil &&
			saved.OriginalVerified == nil || saved.Started == nil && (saved.StartedRevision != 0 || saved.StartedProof != (workexecution.Input{})) ||
		saved.Switched != nil &&
			saved.Started == nil || saved.Switched == nil && (saved.SwitchRevision != 0 || saved.SwitchProof != (workexecution.Input{})) ||
		saved.Serving != nil &&
			saved.Switched == nil || saved.Serving == nil && (saved.ServingRevision != 0 || saved.ServingProof != (workexecution.Input{})) {
		return time.Time{}, invalidNativeManagedPostgresRollback()
	}
	if saved.Fenced != nil {
		if !reconcile || saved.Preflight == nil || saved.FenceRevision <= saved.PreflightRevision ||
			saved.FenceProof.ID != attempt.Input.ID || saved.FenceProof.Validate() != nil || saved.Fenced.ObservedAt.Before(started) {
			return time.Time{}, invalidNativeManagedPostgresRollback()
		}
		if saved.OriginalVerified != nil {
			if saved.OriginalVerificationRevision <= saved.FenceRevision ||
				saved.OriginalVerificationProof.ID != attempt.Input.ID ||
				saved.OriginalVerificationProof.Validate() != nil ||
				saved.OriginalVerificationProof == saved.FenceProof ||
				saved.OriginalVerified.FenceRevision != saved.FenceRevision ||
				saved.OriginalVerified.FenceProof != saved.FenceProof ||
				saved.OriginalVerified.ObservedAt.Before(saved.Fenced.ObservedAt) {
				return time.Time{}, invalidNativeManagedPostgresRollback()
			}
			if saved.Started != nil {
				if saved.StartedRevision <= saved.OriginalVerificationRevision ||
					saved.StartedProof.ID != attempt.Input.ID ||
					saved.StartedProof.Validate() != nil || saved.StartedProof == saved.OriginalVerificationProof ||
					saved.Started.VerificationRevision != saved.OriginalVerificationRevision || saved.Started.VerificationProof != saved.OriginalVerificationProof ||
					saved.Started.ObservedAt.Before(saved.OriginalVerified.ObservedAt) {
					return time.Time{}, invalidNativeManagedPostgresRollback()
				}
				if saved.Switched != nil {
					if saved.SwitchRevision <= saved.Switched.DispatchRevision ||
						saved.Switched.DispatchRevision <= saved.Switched.GrantRevision ||
						saved.Switched.GrantRevision <= saved.StartedRevision || saved.SwitchProof.ID != attempt.Input.ID ||
						saved.SwitchProof.Validate() != nil || saved.SwitchProof == saved.StartedProof ||
						saved.Switched.StartedRevision != saved.StartedRevision || saved.Switched.StartedProof != saved.StartedProof ||
						saved.Switched.ObservedAt.Before(saved.Started.ObservedAt) {
						return time.Time{}, invalidNativeManagedPostgresRollback()
					}
					if saved.Serving != nil {
						if ack.GetCheckpointSequence() != 5 || saved.ServingRevision != saved.CheckpointRevision ||
							saved.ServingRevision <= saved.Serving.DispatchRevision || saved.Serving.DispatchRevision <= saved.Serving.GrantRevision ||
							saved.Serving.GrantRevision <= saved.SwitchRevision || saved.ServingProof.ID != attempt.Input.ID ||
							saved.ServingProof.Validate() != nil || saved.ServingProof == saved.SwitchProof ||
							saved.Serving.SwitchRevision != saved.SwitchRevision || saved.Serving.SwitchProof != saved.SwitchProof ||
							saved.Serving.Readback.ObservedAt.Before(saved.Switched.ObservedAt) {
							return time.Time{}, invalidNativeManagedPostgresRollback()
						}
					} else if ack.GetCheckpointSequence() != 4 || saved.SwitchRevision != saved.CheckpointRevision {
						return time.Time{}, invalidNativeManagedPostgresRollback()
					}
				} else if ack.GetCheckpointSequence() != 3 || saved.StartedRevision != saved.CheckpointRevision {
					return time.Time{}, invalidNativeManagedPostgresRollback()
				}
			} else if ack.GetCheckpointSequence() != 2 || saved.OriginalVerificationRevision != saved.CheckpointRevision {
				return time.Time{}, invalidNativeManagedPostgresRollback()
			}
		} else if ack.GetCheckpointSequence() != 1 || saved.FenceRevision != saved.CheckpointRevision {
			return time.Time{}, invalidNativeManagedPostgresRollback()
		}
	} else if ack.GetCheckpointSequence() != 0 || saved.FenceRevision != 0 || saved.CheckpointRevision != 0 || saved.FenceProof != (workexecution.Input{}) {
		return time.Time{}, invalidNativeManagedPostgresRollback()
	}
	return started, nil
}

func (exchange *nativeExchange) reportManagedPostgresRollbackPreflight(
	ctx context.Context,
	attempt workexecution.Attempt,
	saved executionplan.ManagedPostgresRollbackAssignment,
	observed executionplan.ManagedPostgresRollbackPreflightObservation,
) (int64, error) {
	if saved.Preflight != nil || saved.PreflightRevision != 0 ||
		!validNativeRollbackObservationTime(attempt, observed.ObservedAt) {
		return 0, invalidNativeManagedPostgresRollback()
	}
	if _, err := executionplan.ValidateManagedPostgresRollbackPreflight(attempt, saved, observed); err != nil {
		return 0, err
	}
	report, err := executionplan.EncodeManagedPostgresRollbackPreflightReport(attempt, observed)
	if err != nil {
		return 0, err
	}
	response, err := exchange.requestPostgresRollback(
		ctx,
		&agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangeManagedPostgresRollbackPreflightReport{
			BackingChangeManagedPostgresRollbackPreflightReport: report,
		}},
		report.GetAttempt(),
		managedPostgresRollbackPreflightKind,
		0,
		report,
	)
	if err != nil {
		return 0, err
	}
	revision, err := executionplan.OpenManagedPostgresRollbackPreflightAck(
		response.GetBackingChangeManagedPostgresRollbackPreflightAck(),
		report,
	)
	if err != nil || revision <= saved.ReadRevision || revision <= saved.StateRevision {
		return 0, invalidNativeManagedPostgresRollback()
	}
	return revision, nil
}

func invalidNativeManagedPostgresRollback() error {
	return errs.New(
		errs.KindStateConflict,
		"Managed PostgreSQL rollback requires its exact retained original, approved replacement and authenticated fence state",
	)
}
