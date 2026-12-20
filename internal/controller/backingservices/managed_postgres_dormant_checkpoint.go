package backingservices

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// ManagedPostgresDormantDispatch admits the private candidate placement after
// durable recovery and shutdown. It grants no database start or route update.
func (owner *InstanceRestoreWork) ManagedPostgresDormantDispatch(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	request *agentpb.BackingChangeManagedPostgresDormantRequest,
) (*agentpb.BackingChangeManagedPostgresDormantGrant, error) {
	if owner == nil || ctx == nil {
		return nil, invalidManagedEndpointCheckpoint()
	}
	_, expected, preflight, err := executionplan.DecodeManagedPostgresDormantRequest(request, authorization.Identity())
	if err != nil {
		return nil, err
	}
	guards, err := authorization.Conditions()
	if err != nil {
		return nil, err
	}
	view, err := owner.readRunningAttempt(ctx, authorization, request.GetAttempt())
	if err != nil {
		return nil, err
	}
	grantRevision := request.GetGrantRevision()
	ref := backingChangeAttemptRef(view.Attempt.Attempt)
	if request.GetTransfer() {
		return owner.admitManagedPostgresCandidateTransfer(ctx, view, request, expected, guards)
	}
	prepared, err := owner.changes.PrepareManagedPostgresDormantCandidateDispatch(ctx, ref, view.Work.ReadRevision,
		grantRevision, preflight, time.Now().UTC())
	if err != nil {
		return nil, err
	}
	defer keyvalue.ClearMutationValues(prepared.Change.Mutations)
	if expected != prepared.AuthorityInput {
		return nil, errs.New(
			errs.KindStateConflict,
			"Managed PostgreSQL dormant placement differs from its reviewed endpoint",
		)
	}
	revision, err := owner.commitInstanceCheckpoint(
		ctx,
		prepared.Change,
		guards,
		prepared.ShutdownRevision,
		prepared.ReplayRevision,
	)
	if err != nil {
		return nil, err
	}
	return executionplan.EncodeManagedPostgresDormantGrant(request, change.ManagedPostgresDormantAdmission{
		Effect: prepared.Effect, AuthorityInput: prepared.AuthorityInput, Preflight: prepared.Preflight, GrantRevision: grantRevision,
		RecoveryRevision: prepared.RecoveryRevision, ShutdownRevision: prepared.ShutdownRevision, Revision: revision,
		AdmittedAt: prepared.AdmittedAt, Replay: prepared.ReplayRevision != 0, Absent: prepared.Absent,
	})
}

func (owner *InstanceRestoreWork) admitManagedPostgresCandidateTransfer(
	ctx context.Context,
	view workqueue.ResumeView,
	request *agentpb.BackingChangeManagedPostgresDormantRequest,
	expected workexecution.Input,
	guards []keyvalue.Condition,
) (*agentpb.BackingChangeManagedPostgresDormantGrant, error) {
	prepared, err := owner.changes.PrepareManagedPostgresCandidateTransfer(
		ctx,
		backingChangeAttemptRef(view.Attempt.Attempt),
		view.Work.ReadRevision,
		request.GetGrantRevision(),
		time.Now().UTC(),
	)
	if err != nil {
		return nil, err
	}
	defer keyvalue.ClearMutationValues(prepared.Change.Mutations)
	if expected != prepared.AuthorityInput || prepared.GrantRevision != request.GetGrantRevision() {
		return nil, invalidManagedEndpointCheckpoint()
	}
	revision, err := owner.commitInstanceCheckpoint(
		ctx,
		prepared.Change,
		guards,
		prepared.ShutdownRevision,
		prepared.ReplayRevision,
	)
	if err != nil {
		return nil, err
	}
	return executionplan.EncodeManagedPostgresDormantGrant(request, change.ManagedPostgresDormantAdmission{
		Effect: prepared.Effect, AuthorityInput: prepared.AuthorityInput, GrantRevision: prepared.GrantRevision,
		RecoveryRevision: prepared.RecoveryRevision, ShutdownRevision: prepared.ShutdownRevision,
		TransferRevision: revision, Replay: prepared.ReplayRevision != 0,
	})
}
