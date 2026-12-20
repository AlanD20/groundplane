package backingservices

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	native "github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func (owner *InstanceRestoreWork) prepareInstanceEffectGrant(ctx context.Context, ref native.AttemptRef, revision int64,
	sequence uint64, at time.Time,
) (native.PreparedInstanceGrant, error) {
	state, err := owner.changes.Read(ctx, ref, revision)
	if err != nil {
		return native.PreparedInstanceGrant{}, err
	}
	if state.Plan.Operation == backingchange.ChangeRuntime {
		return owner.preparePostgresReplicationEffectGrant(ctx, ref, revision, state.Plan, sequence, at)
	}
	if sequence > 1 {
		if state.Plan.Mode == backingchange.Managed {
			return owner.changes.PrepareInstanceGrant(ctx, ref, revision, sequence, at)
		}
		inputs, _, err := owner.changes.ReadInstanceInputs(ctx, ref, revision)
		if err != nil {
			return native.PreparedInstanceGrant{}, err
		}
		runtime, err := executionplan.OpenBackingInstanceRuntime(inputs.Runtime, state.Plan)
		if err != nil {
			return native.PreparedInstanceGrant{}, err
		}
		if runtime.GetMysqlRestoreTool() != nil {
			switch sequence {
			case 2:
				return owner.changes.PrepareMySQLFenceGrant(ctx, ref, revision, at)
			case 3:
				return owner.changes.PrepareMySQLFinalDataGrant(ctx, ref, revision, at)
			case 4:
				return owner.changes.PrepareMySQLEnableCandidateGrant(ctx, ref, revision, at)
			case 5:
				return owner.changes.PrepareMySQLDirectEndpointGrant(ctx, ref, revision, at)
			case 6:
				return owner.changes.PrepareMySQLVerifyServingGrant(ctx, ref, revision, at)
			default:
				return native.PreparedInstanceGrant{}, errs.New(
					errs.KindStateConflict,
					"MySQL serving cutover authority is unavailable",
				)
			}
		}
	}
	return owner.changes.PrepareInstanceGrant(ctx, ref, revision, sequence, at)
}

func (owner *InstanceRestoreWork) MySQLFinalData(ctx context.Context, authorization agentregistration.WorkAuthorization,
	request *agentpb.BackingChangeMySQLFinalDataScope,
) (*agentpb.BackingChangeMySQLFinalDataDelivery, error) {
	if owner == nil || ctx == nil {
		return nil, invalidMySQLFinalDataScope()
	}
	if _, err := executionplan.MySQLFinalDataScopeRoute(request); err != nil {
		return nil, err
	}
	session, err := authorization.Conditions()
	if err != nil {
		return nil, err
	}
	view, err := owner.readRunningAttempt(ctx, authorization, request.GetAttempt())
	if err != nil {
		return nil, err
	}
	ref := backingChangeAttemptRef(view.Attempt.Attempt)
	revision := request.GetGrantRevision()
	authority, err := owner.changes.ReadMySQLFinalDataAuthority(
		ctx,
		ref,
		view.Work.ReadRevision,
		revision,
		time.Now().UTC(),
	)
	if err != nil {
		return nil, err
	}
	scope, err := executionplan.EncodeMySQLFinalDataScope(view.Attempt.Attempt, authority.Grant.Effect, revision)
	if err != nil || !proto.Equal(scope, request) {
		return nil, invalidMySQLFinalDataScope()
	}
	delivery, err := authority.FinalDataDelivery(scope)
	if err != nil {
		return nil, err
	}
	conditions, err := keyvalue.MergeExactGuards(authority.Grant.Change.Conditions, session)
	if err != nil {
		return nil, err
	}
	if err := owner.changes.ConfirmGrantReplay(ctx, conditions); err != nil {
		return nil, err
	}
	return delivery, nil
}

func (owner *InstanceRestoreWork) MySQLFinalDataReport(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	request *agentpb.BackingChangeMySQLFinalDataReport,
) (*agentpb.BackingChangeMySQLFinalDataAck, error) {
	if owner == nil || ctx == nil {
		return nil, invalidMySQLFinalDataScope()
	}
	report, err := executionplan.DecodeMySQLFinalDataReport(request)
	if err != nil {
		return nil, err
	}
	session, err := authorization.Conditions()
	if err != nil {
		return nil, err
	}
	scope := request.GetScope()
	view, err := owner.readRunningAttempt(ctx, authorization, scope.GetAttempt())
	if err != nil {
		return nil, err
	}
	ref, readRevision := backingChangeAttemptRef(view.Attempt.Attempt), view.Work.ReadRevision
	state, err := owner.changes.Read(ctx, ref, readRevision)
	if err != nil {
		return nil, err
	}
	var effect = state.Cutover.Pending
	if len(state.Cutover.Receipts) >= 3 {
		effect = &state.Cutover.Receipts[2].Effect
	}
	if effect == nil {
		return nil, invalidMySQLFinalDataScope()
	}
	want, err := executionplan.EncodeMySQLFinalDataScope(view.Attempt.Attempt, *effect, scope.GetGrantRevision())
	if err != nil || !proto.Equal(want, scope) {
		return nil, invalidMySQLFinalDataScope()
	}
	prepared, err := owner.changes.PrepareMySQLFinalDataReceipt(ctx, ref, readRevision, native.MySQLFinalDataRequest{
		GrantRevision: scope.GetGrantRevision(), ObservedAt: report.ObservedAt, FenceProof: report.FenceProof,
		Artifact: report.Artifact, Observation: report.Observation,
	}, time.Now().UTC())
	if err != nil {
		return nil, err
	}
	revision, err := owner.commitInstanceCheckpoint(
		ctx,
		prepared.Change,
		session,
		scope.GetGrantRevision(),
		prepared.ReplayRevision,
	)
	if err != nil {
		return nil, err
	}
	return executionplan.EncodeMySQLFinalDataAck(request, prepared.Receipt, revision)
}

func invalidMySQLFinalDataScope() error {
	return errs.New(
		errs.KindStateConflict,
		"MySQL final-data request requires the authenticated attempt and exact native verification grant",
	)
}
