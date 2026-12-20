package backingservices

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func (owner *InstanceRestoreWork) MySQLFenceCandidate(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	request *agentpb.BackingChangeMySQLFenceCandidateRequest,
) (*agentpb.BackingChangeMySQLFenceCandidateDelivery, error) {
	if owner == nil || ctx == nil {
		return nil, errs.New(
			errs.KindValidationFailed,
			"Backing Service MySQL fence candidate read has no execution scope",
		)
	}
	if _, err := executionplan.MySQLFenceCandidateRoute(request); err != nil {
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
	authority, err := owner.changes.ReadMySQLFenceCandidateAuthority(ctx, backingChangeAttemptRef(view.Attempt.Attempt),
		view.Work.ReadRevision, request.GetGrantRevision(), time.Now().UTC())
	if err != nil {
		return nil, err
	}
	proof := executionplan.MySQLFenceCandidateEvidence{GrantedAt: authority.FenceGranted, Verified: authority.Verified,
		Dormant: authority.Dormant, Launch: authority.Launch, Loader: authority.Loader, Shutdown: authority.Shutdown,
		Stopped: authority.Stopped, Transfer: authority.Transfer, Adopted: authority.Adopted,
		CertificateSHA256: authority.CertificateSHA256, ReviewedConsumers: authority.ReviewedConsumers}
	delivery, err := executionplan.EncodeMySQLFenceCandidateDelivery(
		request,
		authority.Attempt,
		authority.Fence,
		authority.FenceRevision,
		proof,
	)
	if err != nil {
		return nil, err
	}
	conditions, err := keyvalue.MergeExactGuards(authority.Conditions, session)
	if err != nil {
		return nil, err
	}
	if err := owner.changes.ConfirmGrantReplay(ctx, conditions); err != nil {
		return nil, err
	}
	return delivery, nil
}
