package backingservices

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func (owner *InstanceRestoreWork) ReportInterruptedOriginalPolicyRequest(ctx context.Context,
	authorization agentregistration.WorkAuthorization, request *agentpb.BackingChangePostgresOriginalPolicyRequest,
) (*agentpb.BackingChangePostgresOriginalPolicyGrant, error) {
	session, err := authorization.Conditions()
	if err != nil {
		return nil, err
	}
	scope, observed, err := executionplan.OpenInterruptedPostgresOriginalPolicyRequest(
		request,
		authorization.Identity(),
	)
	if err != nil {
		return nil, err
	}
	view, err := owner.readInterruptedOriginalAttempt(ctx, scope.Forward)
	if err != nil {
		return nil, err
	}
	prepared, err := owner.changes.PrepareInterruptedPostgresOriginalRecoveryPolicy(
		ctx,
		backingChangeAttemptRef(view.Attempt.Attempt),
		view.Work.ReadRevision,
		authorization.Identity(),
		backingchange.PostgresOriginalRecoveryPolicyRequest{
			RunningRevision: observed.RunningRevision, Original: observed.Original, CandidateAbsent: true, ObservedAt: observed.ObservedAt,
		},
		time.Now().UTC(),
	)
	if err != nil {
		return nil, err
	}
	revision, err := owner.commitInstanceCheckpoint(
		ctx,
		prepared.Change,
		session,
		observed.RunningRevision,
		prepared.ReplayRevision,
	)
	if err != nil {
		return nil, err
	}
	return executionplan.EncodeInterruptedPostgresOriginalPolicyGrant(
		request,
		revision,
		prepared.Policy,
		prepared.RecordedAt,
		prepared.ExpiresAt,
		prepared.ReplayRevision != 0,
	)
}

func (owner *InstanceRestoreWork) ReportInterruptedOriginalPolicy(ctx context.Context,
	authorization agentregistration.WorkAuthorization, report *agentpb.BackingChangePostgresOriginalPolicyReport,
) (*agentpb.BackingChangePostgresOriginalPolicyAck, error) {
	session, err := authorization.Conditions()
	if err != nil {
		return nil, err
	}
	scope, observed, policy, err := executionplan.OpenInterruptedPostgresOriginalPolicyReport(
		report,
		authorization.Identity(),
	)
	if err != nil {
		return nil, err
	}
	view, err := owner.readInterruptedOriginalAttempt(ctx, scope.Forward)
	if err != nil {
		return nil, err
	}
	prepared, err := owner.changes.PrepareInterruptedPostgresOriginalRecoveryPolicyReport(
		ctx,
		backingChangeAttemptRef(view.Attempt.Attempt),
		view.Work.ReadRevision,
		authorization.Identity(),
		backingchange.PostgresOriginalRecoveryPolicyReport{
			PostgresOriginalRecoveryPolicyRequest: backingchange.PostgresOriginalRecoveryPolicyRequest{
				RunningRevision: observed.RunningRevision, Original: observed.Original, CandidateAbsent: true, ObservedAt: observed.ObservedAt,
			},
			ActionRevision: report.GetActionRevision(), Policy: policy,
		},
		time.Now().UTC(),
	)
	if err != nil {
		return nil, err
	}
	revision, err := owner.commitInstanceCheckpoint(
		ctx,
		prepared.Change,
		session,
		report.GetActionRevision(),
		prepared.ReplayRevision,
	)
	if err != nil {
		return nil, err
	}
	if err := owner.finishInterruptedOriginalRestoral(ctx, scope.Forward, authorization.Identity(), session, observed.RunningRevision, revision); err != nil {
		return nil, err
	}
	return executionplan.EncodeInterruptedPostgresOriginalPolicyAck(report, revision)
}

func (owner *InstanceRestoreWork) finishInterruptedOriginalRestoral(ctx context.Context, forward workexecution.Attempt,
	replacement workexecution.Identity, session []keyvalue.Condition, runningRevision, lastReceipt int64,
) error {
	view, err := owner.readInterruptedOriginalAttempt(ctx, forward)
	if err != nil {
		return err
	}
	prepared, err := owner.changes.PrepareInterruptedPostgresOriginalRestoral(
		ctx,
		backingChangeAttemptRef(view.Attempt.Attempt),
		view.Work.ReadRevision,
		replacement,
		runningRevision,
		time.Now().UTC(),
	)
	if err != nil {
		return err
	}
	_, err = owner.commitInstanceCheckpoint(ctx, prepared.Change, session, lastReceipt, prepared.ReplayRevision)
	return err
}

func (owner *InstanceRestoreWork) readInterruptedOriginalPolicyDelivery(
	ctx context.Context,
	ref backingchange.AttemptRef,
	read int64,
	authorization agentregistration.WorkAuthorization,
	session []keyvalue.Condition,
	scope *agentpb.BackingChangePostgresOriginalRecoveryScope,
) (*agentpb.BackingChangePostgresOriginalPolicyDelivery, bool, error) {
	stored, err := owner.changes.ReadInterruptedPostgresOriginalRecoveryPolicy(ctx, ref, read, authorization.Identity())
	if err != nil {
		return nil, false, err
	}
	defer clearOriginalRestartMaterial(stored.InterruptedPostgresOriginalRestartDelivery)
	if originalRecoveryPolicyDisabled(stored.RequiredPolicy.Name) || stored.PolicyReceipt != nil {
		err := owner.finishInterruptedOriginalRestoral(
			ctx,
			stored.Forward,
			authorization.Identity(),
			session,
			stored.RunningRevision,
			max(stored.RunningRevision, stored.PolicyReceiptRevision),
		)
		return nil, true, err
	}
	guards, err := keyvalue.MergeExactGuards(stored.Conditions, session)
	if err != nil {
		return nil, false, err
	}
	if err := owner.changes.ConfirmGrantReplay(ctx, guards); err != nil {
		return nil, false, err
	}
	running, err := executionplan.EncodeInterruptedPostgresOriginalRunningReport(
		scope,
		executionplan.InterruptedPostgresOriginalRunning{
			RetiredRevision: stored.Running.RetiredRevision, StartRevision: stored.Running.StartRevision, Original: stored.Running.Original,
			StableAlias: stored.Running.StableAlias, NetworkName: stored.Running.NetworkName, ServerVersion: stored.Running.ServerVersion,
			PostmasterStartedAt: stored.Running.PostmasterStartedAt, ObservedAt: stored.Running.ObservedAt,
		},
	)
	if err != nil {
		return nil, false, err
	}
	delivery := &agentpb.BackingChangePostgresOriginalPolicyDelivery{
		Running:                   running,
		RunningRevision:           stored.RunningRevision,
		RunningRecordedAtUnixNano: stored.RunningRecordedAt.UnixNano(),
	}
	if issued := stored.IssuedPolicy; issued != nil {
		request, err := executionplan.EncodeInterruptedPostgresOriginalPolicyRequest(
			scope,
			executionplan.InterruptedPostgresOriginalPolicyRequest{
				RunningRevision: issued.Request.RunningRevision, Original: issued.Request.Original, ObservedAt: issued.Request.ObservedAt,
			},
		)
		if err != nil {
			return nil, false, err
		}
		delivery.Issued, err = executionplan.EncodeInterruptedPostgresOriginalPolicyGrant(request, issued.Revision,
			issued.Policy, issued.RecordedAt, issued.ExpiresAt, true)
		if err != nil {
			return nil, false, err
		}
	}
	return delivery, false, nil
}

func originalRecoveryPolicyDisabled(name string) bool { return name == "" || name == "no" }
