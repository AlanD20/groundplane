package backingservices

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// AdmitManagedEndpointSwitch is the authenticated Controller boundary for one
// Managed proxy mutation. Transport must use a replay admission only to inspect
// and reconcile the originally selected proxy.
func (owner *InstanceRestoreWork) AdmitManagedEndpointSwitch(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	identity *agentpb.WorkAttemptIdentity,
	grantRevision int64,
	expected workexecution.Input,
) (change.ManagedEndpointAdmission, error) {
	var zero change.ManagedEndpointAdmission
	if owner == nil || ctx == nil || identity == nil || grantRevision <= 0 || expected.Validate() != nil {
		return zero, invalidManagedEndpointCheckpoint()
	}
	guards, err := authorization.Conditions()
	if err != nil {
		return zero, err
	}
	view, err := owner.readRunningAttempt(ctx, authorization, identity)
	if err != nil {
		return zero, err
	}
	prepared, err := owner.changes.PrepareManagedEndpointDispatch(ctx, backingChangeAttemptRef(view.Attempt.Attempt),
		view.Work.ReadRevision, grantRevision, time.Now().UTC())
	if err != nil {
		return zero, err
	}
	if prepared.AuthorityInput != expected {
		return zero, errs.New(
			errs.KindStateConflict,
			"Managed endpoint dispatch differs from the assignment's reviewed topology",
		)
	}
	revision, err := owner.commitInstanceCheckpoint(
		ctx,
		prepared.Change,
		guards,
		grantRevision,
		prepared.ReplayRevision,
	)
	if err != nil {
		return zero, err
	}
	return change.ManagedEndpointAdmission{
		Authority:      prepared.Authority,
		AuthorityInput: prepared.AuthorityInput,
		Effect:         prepared.Effect,
		GrantRevision:  grantRevision,
		Revision:       revision,
		AdmittedAt:     prepared.AdmittedAt,
		Replay:         prepared.ReplayRevision != 0,
	}, nil
}

func (owner *InstanceRestoreWork) ManagedEndpointDispatch(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	request *agentpb.BackingChangeManagedEndpointRequest,
) (*agentpb.BackingChangeManagedEndpointAdmission, error) {
	_, reference, err := executionplan.DecodeManagedEndpointRequest(request, authorization.Identity())
	if err != nil {
		return nil, err
	}
	admission, err := owner.AdmitManagedEndpointSwitch(
		ctx,
		authorization,
		request.GetAttempt(),
		request.GetGrantRevision(),
		reference,
	)
	if err != nil {
		return nil, err
	}
	return executionplan.EncodeManagedEndpointAdmission(request, admission)
}

func (owner *InstanceRestoreWork) ManagedEndpointReport(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	request *agentpb.BackingChangeManagedEndpointReport,
) (*agentpb.BackingChangeManagedEndpointAck, error) {
	_, report, err := executionplan.DecodeManagedEndpointReport(request, authorization.Identity())
	if err != nil {
		return nil, err
	}
	receipt, revision, err := owner.ObserveManagedEndpointSwitch(ctx, authorization, request.GetAttempt(), report)
	if err != nil {
		return nil, err
	}
	return executionplan.EncodeManagedEndpointAck(request, receipt, revision)
}

// ObserveManagedEndpointSwitch credits exact converged readback under the
// active authenticated attempt. Database readiness still needs VerifyServing.
func (owner *InstanceRestoreWork) ObserveManagedEndpointSwitch(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	identity *agentpb.WorkAttemptIdentity,
	report change.ManagedEndpointSwitchReport,
) (change.Receipt, int64, error) {
	var zero change.Receipt
	if owner == nil || ctx == nil || identity == nil || report.GrantRevision <= 0 ||
		report.DispatchRevision <= report.GrantRevision {
		return zero, 0, invalidManagedEndpointCheckpoint()
	}
	guards, err := authorization.Conditions()
	if err != nil {
		return zero, 0, err
	}
	view, err := owner.readRunningAttempt(ctx, authorization, identity)
	if err != nil {
		return zero, 0, err
	}
	prepared, err := owner.changes.PrepareManagedEndpointReceipt(ctx, backingChangeAttemptRef(view.Attempt.Attempt),
		view.Work.ReadRevision, report, time.Now().UTC())
	if err != nil {
		return zero, 0, err
	}
	revision, err := owner.commitInstanceCheckpoint(
		ctx,
		prepared.Change,
		guards,
		report.DispatchRevision,
		prepared.ReplayRevision,
	)
	if err != nil {
		return zero, 0, err
	}
	return prepared.Receipt, revision, nil
}

func invalidManagedEndpointCheckpoint() error {
	return errs.New(
		errs.KindValidationFailed,
		"Managed Backing Service endpoint checkpoint requires an exact authenticated grant",
	)
}
