package backingservices

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func (service *WorkReports) ConfigureManagedPostgresRestoreFiles(owner *InstanceRestoreWork) error {
	if service == nil || owner == nil || service.managedRestore != nil || owner.queue != service.queue ||
		owner.changes == nil {
		return errs.New(errs.KindInternal, "Managed PostgreSQL restore files require the native Backing Change owner")
	}
	service.managedRestore = owner
	return nil
}

func (service *WorkReports) loadManagedPostgresRestoreFile(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	request *agentpb.BackingProvisionFileRequest,
) (*agentpb.BackingProvisionFileDelivery, error) {
	owner := service.managedRestore
	if owner == nil {
		return nil, invalidBackingDelivery()
	}
	session, err := authorization.Conditions()
	if err != nil {
		return nil, err
	}
	view, err := owner.readRunningAttempt(ctx, authorization, request.GetAttempt())
	if err != nil {
		return nil, err
	}
	attempt := view.Attempt.Attempt
	selected, err := owner.changes.ReadManagedPostgresConfiguration(
		ctx,
		backingChangeAttemptRef(attempt),
		view.Work.ReadRevision,
		request.GetStageId(),
		request.GetDestination(),
		time.Now().UTC(),
	)
	if err != nil {
		return nil, err
	}
	guards, err := backingchange.JoinPostgresCredentialReadConditions(selected.Conditions, session)
	if err != nil {
		return nil, err
	}
	return service.deliverCapturedBackingFile(
		ctx,
		request,
		selected.Record,
		selected.Header,
		selected.Reference,
		selected.Descriptor,
		func() error {
			return service.authorizeCapturedFileRead(ctx, attempt.Deadline, guards)
		},
	)
}
