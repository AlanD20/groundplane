package agent

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/agent/backupruntime"
	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

const (
	postgresRollbackPreflightKind = "backing_change_postgres_rollback_preflight"
	postgresRollbackActionKind    = "backing_change_postgres_rollback_fence_action"
	postgresRollbackFenceKind     = "backing_change_postgres_rollback_fence_report"
	postgresRollbackOriginalKind  = "backing_change_postgres_rollback_original_report"
)

func (exchange *nativeExchange) RequestPostgresRollbackFenceGrant(
	ctx context.Context,
	attempt workexecution.Attempt,
	plan backingchange.RollbackPlan,
	progress backingchange.RollbackCutover,
	preflight executionplan.PostgresRollbackPreflight,
) (backupruntime.PostgresRollbackFenceGrant, error) {
	var zero backupruntime.PostgresRollbackFenceGrant
	if !validNativeRollbackObservationTime(attempt, preflight.ObservedAt) || progress.Plan != attempt.Input ||
		progress.Validate(plan) != nil || len(progress.Receipts) != 0 {
		return zero, invalidNativePostgresRollback()
	}
	generation, err := preflight.Serving.Prepared.Generation()
	if err != nil || generation != plan.Candidate {
		return zero, invalidNativePostgresRollback()
	}
	if progress.Pending == nil {
		progress, err = progress.Begin(plan)
		if err != nil {
			return zero, err
		}
	}
	request, err := executionplan.EncodePostgresRollbackPreflight(attempt, preflight)
	if err != nil {
		return zero, err
	}
	response, err := exchange.requestPostgresRollback(
		ctx,
		&agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangePostgresRollbackFencePreflight{
			BackingChangePostgresRollbackFencePreflight: request,
		}},
		request.GetAttempt(),
		postgresRollbackPreflightKind,
		0,
		request,
	)
	if err != nil {
		return zero, err
	}
	revision, replay, err := executionplan.OpenPostgresRollbackFenceGrant(
		response.GetBackingChangePostgresRollbackFenceGrant(),
		request,
		*progress.Pending,
	)
	if err != nil {
		return zero, err
	}
	return backupruntime.PostgresRollbackFenceGrant{
		Attempt:       attempt,
		Cutover:       progress,
		GrantRevision: revision,
		ReplayOnly:    replay,
	}, nil
}

// AdmitPostgresRollbackFenceAction returns true only for newly committed
// admission. The host bridge treats any replay as inspection-only.
func (exchange *nativeExchange) AdmitPostgresRollbackFenceAction(
	ctx context.Context,
	mutation backupruntime.PostgresRollbackFenceMutation,
) (bool, error) {
	target, err := mutation.Candidate.Prepared.Generation()
	expect := backingchange.RollbackEffect{
		Step:     backingchange.FenceCurrent,
		Sequence: 1,
		Plan:     mutation.Attempt.Input,
		Target:   target,
	}
	if err != nil || mutation.Effect != expect || !validNativeRollbackObservationTime(mutation.Attempt, time.Now()) {
		return false, invalidNativePostgresRollback()
	}
	var action agentpb.BackingChangePostgresFenceAction
	switch mutation.Action {
	case backingfence.DisableRestart:
		action = agentpb.BackingChangePostgresFenceAction_BACKING_CHANGE_POSTGRES_FENCE_ACTION_DISABLE_RESTART
	case backingfence.RequestShutdown:
		action = agentpb.BackingChangePostgresFenceAction_BACKING_CHANGE_POSTGRES_FENCE_ACTION_REQUEST_SHUTDOWN
	default:
		return false, invalidNativePostgresRollback()
	}
	request, err := executionplan.EncodePostgresRollbackFenceAction(
		mutation.Attempt,
		executionplan.PostgresRollbackFenceAction{
			GrantRevision: mutation.GrantRevision, Action: action, Candidate: mutation.Candidate,
		},
	)
	if err != nil {
		return false, err
	}
	response, err := exchange.requestPostgresRollback(
		ctx,
		&agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangePostgresRollbackFenceActionRequest{
			BackingChangePostgresRollbackFenceActionRequest: request,
		}},
		request.GetAttempt(),
		postgresRollbackActionKind,
		mutation.GrantRevision,
		request,
	)
	if err != nil {
		return false, err
	}
	_, replay, err := executionplan.OpenPostgresRollbackFenceActionAck(
		response.GetBackingChangePostgresRollbackFenceActionAck(),
		request,
	)
	return err == nil && !replay, err
}

func (exchange *nativeExchange) ReportPostgresRollbackFence(ctx context.Context, attempt workexecution.Attempt,
	observation backupruntime.PostgresRollbackFenceObservation,
) (workexecution.Input, int64, time.Time, error) {
	if !validNativeRollbackObservationTime(attempt, observation.ObservedAt) ||
		observation.Candidate.FinishedAt.Before(*attempt.StartedAt) {
		return workexecution.Input{}, 0, time.Time{}, invalidNativePostgresRollback()
	}
	report, err := nativePostgresRollbackFenceReport(observation)
	if err != nil {
		return workexecution.Input{}, 0, time.Time{}, err
	}
	request, err := executionplan.EncodePostgresRollbackFenceReport(attempt, report)
	if err != nil {
		return workexecution.Input{}, 0, time.Time{}, err
	}
	response, err := exchange.requestPostgresRollback(
		ctx,
		&agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangePostgresRollbackFenceReport{
			BackingChangePostgresRollbackFenceReport: request,
		}},
		request.GetAttempt(),
		postgresRollbackFenceKind,
		observation.GrantRevision,
		request,
	)
	if err != nil {
		return workexecution.Input{}, 0, time.Time{}, err
	}
	return executionplan.OpenPostgresRollbackFenceReceiptAck(
		response.GetBackingChangePostgresRollbackFenceReceiptAck(),
		request,
	)
}

func nativePostgresRollbackFenceReport(observation backupruntime.PostgresRollbackFenceObservation) (
	executionplan.PostgresRollbackFenceReport, error,
) {
	original, err := nativePostgresRollbackFenced(observation.Original, observation.OriginalData)
	if err != nil {
		return executionplan.PostgresRollbackFenceReport{}, err
	}
	candidate, err := nativePostgresRollbackFenced(observation.Candidate, observation.CandidateData)
	if err != nil {
		return executionplan.PostgresRollbackFenceReport{}, err
	}
	return executionplan.PostgresRollbackFenceReport{GrantRevision: observation.GrantRevision,
		Original: original, Candidate: candidate, ObservedAt: observation.ObservedAt}, nil
}

func (exchange *nativeExchange) ReportPostgresRollbackOriginal(ctx context.Context, attempt workexecution.Attempt,
	observation executionplan.PostgresRollbackOriginalReport,
) (workexecution.Input, int64, error) {
	if !validNativeRollbackObservationTime(attempt, observation.ObservedAt) ||
		observation.Candidate.FinishedAt.Before(*attempt.StartedAt) {
		return workexecution.Input{}, 0, invalidNativePostgresRollback()
	}
	request, err := executionplan.EncodePostgresRollbackOriginalReport(attempt, observation)
	if err != nil {
		return workexecution.Input{}, 0, err
	}
	response, err := exchange.requestPostgresRollback(
		ctx,
		&agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangePostgresRollbackOriginalReport{
			BackingChangePostgresRollbackOriginalReport: request,
		}},
		request.GetAttempt(),
		postgresRollbackOriginalKind,
		observation.FenceRevision,
		request,
	)
	if err != nil {
		return workexecution.Input{}, 0, err
	}
	return executionplan.OpenPostgresRollbackOriginalAck(
		response.GetBackingChangePostgresRollbackOriginalAck(),
		request,
	)
}

func (exchange *nativeExchange) requestPostgresRollback(ctx context.Context, envelope *agentpb.AgentMessage,
	identity *agentpb.WorkAttemptIdentity, kind string, revision int64, request proto.Message,
) (*agentpb.ControllerMessage, error) {
	_, key, err := backingChangeProofResponseKey(false, revision, request, "", kind)
	if err != nil {
		return nil, err
	}
	return exchange.request(ctx, envelope, identity, kind, key)
}

func nativePostgresRollbackFenced(observed backingfence.Observation, storage backingchange.PostgresStorageIdentity) (
	executionplan.PostgresRollbackFencedRuntime, error,
) {
	if observed.Status != backingfence.Exited || !observed.Fenced() || observed.ExitCode != 0 || !storage.Valid() {
		return executionplan.PostgresRollbackFencedRuntime{}, invalidNativePostgresRollback()
	}
	return executionplan.PostgresRollbackFencedRuntime{ContainerID: observed.ContainerID,
		StartedAt: observed.StartedAt, FinishedAt: observed.FinishedAt, Storage: storage}, nil
}

func validNativeRollbackObservationTime(attempt workexecution.Attempt, observed time.Time) bool {
	return attempt.StartedAt != nil && attempt.FinishedAt == nil && !observed.Before(*attempt.StartedAt) &&
		observed.Before(attempt.Deadline) && !observed.After(time.Now())
}

func invalidNativePostgresRollback() error {
	return errs.New(
		errs.KindStateConflict,
		"Direct PostgreSQL rollback response differs from its authenticated request or effect",
	)
}
