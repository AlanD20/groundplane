package backingservices

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type CompilePostgresRollbackDesired func(context.Context, workqueue.ResumeView, backingchange.PostgresRollbackSource) (
	environmentprojection.EnvironmentComposeProjection, workqueue.Change, error)

type CompileManagedPostgresRollbackDesired func(context.Context, workqueue.ResumeView, backingchange.ManagedPostgresRollbackSource) (
	environmentprojection.EnvironmentComposeProjection, workqueue.Change, error)

func (owner *InstanceRestoreWork) ConfigureManagedPostgresRollbackDesired(
	compile CompileManagedPostgresRollbackDesired,
) error {
	if owner == nil || compile == nil || owner.managedPostgresRollbackDesired != nil {
		return errs.New(
			errs.KindInternal,
			"Managed PostgreSQL rollback publication owner is missing or already configured",
		)
	}
	owner.managedPostgresRollbackDesired = compile
	return nil
}

func (owner *InstanceRestoreWork) ConfigurePostgresRollbackDesired(compile CompilePostgresRollbackDesired) error {
	if owner == nil || compile == nil || owner.postgresRollbackDesired != nil {
		return errs.New(
			errs.KindInternal,
			"Backing Service rollback publication owner is missing or already configured",
		)
	}
	owner.postgresRollbackDesired = compile
	return nil
}

func (owner *InstanceRestoreWork) settlePostgresRollbackServing(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	view workqueue.ResumeView,
	evidence workexecution.Input,
) error {
	if !view.CanSettleResult() || !view.ActiveAttempt {
		return errs.New(errs.KindStateConflict, "Backing Service rollback serving publication is unavailable")
	}
	mode, err := owner.changes.ReadPostgresRollbackMode(
		ctx,
		backingChangeAttemptRef(view.Attempt.Attempt),
		view.Work.ReadRevision,
	)
	if err != nil {
		return err
	}
	if mode == change.Managed {
		return owner.settleManagedPostgresRollbackServing(ctx, authorization, view, evidence)
	}
	if owner.postgresRollbackDesired == nil {
		return errs.New(errs.KindStateConflict, "Backing Service rollback serving publication is unavailable")
	}
	session, err := authorization.Conditions()
	if err != nil {
		return err
	}
	source, err := owner.changes.ReadPostgresRollbackPublicationSource(ctx, view, evidence)
	if err != nil {
		return err
	}
	defer clear(source.OriginalPostgres.Artifact)
	compiled, desired, err := owner.postgresRollbackDesired(ctx, view, source)
	if err != nil {
		return err
	}
	defer keyvalue.ClearMutationValues(desired.Mutations)
	committed, err := owner.changes.PublishSuccessfulPostgresRollback(
		ctx,
		view,
		evidence,
		compiled,
		desired,
		session,
		time.Now().UTC(),
	)
	keyvalue.ClearValues(committed.FailureReads)
	if err != nil {
		return err
	}
	if !committed.Succeeded {
		return errs.New(
			errs.KindExecutionWriteContention,
			"Backing Service rollback publication changed before settlement; replay the saved result",
		)
	}
	return nil
}

func (owner *InstanceRestoreWork) settleManagedPostgresRollbackServing(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	view workqueue.ResumeView,
	evidence workexecution.Input,
) error {
	if owner.managedPostgresRollbackDesired == nil {
		return errs.New(errs.KindStateConflict, "Managed PostgreSQL rollback serving publication is unavailable")
	}
	session, err := authorization.Conditions()
	if err != nil {
		return err
	}
	source, err := owner.changes.ReadManagedPostgresRollbackPublicationSource(ctx, view, evidence)
	if err != nil {
		return err
	}
	defer clear(source.OriginalPostgres.Artifact)
	defer clear(source.OriginalApplied.ComposeArtifact)
	compiled, desired, err := owner.managedPostgresRollbackDesired(ctx, view, source)
	if err != nil {
		return err
	}
	defer keyvalue.ClearMutationValues(desired.Mutations)
	committed, err := owner.changes.PublishSuccessfulManagedPostgresRollback(
		ctx,
		view,
		evidence,
		compiled,
		desired,
		session,
		time.Now().UTC(),
	)
	keyvalue.ClearValues(committed.FailureReads)
	if err != nil {
		return err
	}
	if !committed.Succeeded {
		return errs.New(
			errs.KindExecutionWriteContention,
			"Managed PostgreSQL rollback publication changed before settlement; replay the saved result",
		)
	}
	return nil
}
