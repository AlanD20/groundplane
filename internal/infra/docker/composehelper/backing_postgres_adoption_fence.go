package composehelper

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type ManagedPostgresAdoptionFenceAction struct {
	AttemptID        string
	WorkInput        workexecution.Input
	Approved         workexecution.Input
	Action           backingfence.Action
	Target           backingchange.FenceTarget
	Storage          backingchange.PostgresStorageIdentity
	ConsumerDockerID string
	EndpointID       string
	PreviousRevision int64
}

type ManagedPostgresAdoptionFenceGrant struct {
	Action     ManagedPostgresAdoptionFenceAction
	Revision   int64
	AdmittedAt time.Time
	ExpiresAt  time.Time
	Fresh      bool
}

// AdmitManagedPostgresAdoptionFence returns Fresh only from the first
// authenticated successful native CAS for the exact action.
type AdmitManagedPostgresAdoptionFence func(context.Context, ManagedPostgresAdoptionFenceAction) (ManagedPostgresAdoptionFenceGrant, error)

type ManagedPostgresAdoptionFenceAdmissions struct {
	Disable, Shutdown ManagedPostgresAdoptionFenceGrant
}

type ManagedPostgresAdoptionFenceObservation struct {
	Custody    ManagedPostgresAdoptionCustody
	Admissions ManagedPostgresAdoptionFenceAdmissions
}

// FenceManagedPostgresAdoptionIncumbent disables restart and shuts down the
// exact Direct PostgreSQL primary. It requires separate durable approvals
// for the two effects and retains the stopped container and its owned volume.
func FenceManagedPostgresAdoptionIncumbent(
	ctx context.Context,
	commands runner.Runner,
	input ManagedPostgresAdoptionCustodyInput,
	admit AdmitManagedPostgresAdoptionFence,
) (result ManagedPostgresAdoptionFenceObservation, resultErr error) {
	if admit == nil {
		return result, invalidManagedPostgresAdoptionCustody()
	}
	bound, err := openManagedAdoptionIncumbent(ctx, commands, input)
	if err != nil {
		return result, err
	}
	defer clear(bound.artifact.CanonicalYaml)
	ctx, cancel := context.WithDeadline(ctx, input.Attempt.Deadline)
	defer cancel()
	executor, err := backingfence.New(input.VolumeRoot)
	if err != nil {
		return result, err
	}
	defer func() {
		if err := executor.Close(); err != nil {
			result = ManagedPostgresAdoptionFenceObservation{}
			resultErr = errs.WrapJoined(errs.KindRequestFailed, resultErr, err)
		}
	}()
	local := postgresRollbackAgentRunner{Runner: commands}
	verify := func(ctx context.Context) error {
		_, err := bound.observe(ctx, local, executor, false)
		return err
	}
	if err := verify(ctx); err != nil {
		return result, err
	}
	primary, err := readPostgresRecoveryCatalogRow[postgres16protocol.RecoveryCatalogPrimary](
		func(query string) ([]byte, error) {
			return runPostgresRecoveryCatalogQuery(ctx, local, bound.prior.Target.ContainerID, query)
		},
		postgresRecoveryCatalogPrimarySQL,
	)
	if err != nil {
		return result, err
	}
	if primary != bound.plan.Preflight.Primary {
		return result, invalidManagedPostgresAdoptionCustody()
	}
	admissions := ManagedPostgresAdoptionFenceAdmissions{}
	granted := func(ctx context.Context, action backingfence.Action, target backingchange.FenceTarget) (bool, error) {
		if target != bound.prior.Target {
			return false, invalidManagedPostgresAdoptionCustody()
		}
		request := bound.fenceAction(action, admissions.Disable.Revision)
		grant, err := admit(ctx, request)
		if err != nil {
			return false, err
		}
		if !validManagedPostgresAdoptionFenceGrant(grant, request, input.Attempt) ||
			grant.Fresh && !grant.usableAt(time.Now().UTC()) {
			return false, invalidManagedPostgresAdoptionCustody()
		}
		switch action {
		case backingfence.DisableRestart:
			admissions.Disable = grant
		case backingfence.RequestShutdown:
			if grant.AdmittedAt.Before(admissions.Disable.AdmittedAt) {
				return false, invalidManagedPostgresAdoptionCustody()
			}
			admissions.Shutdown = grant
		default:
			return false, invalidManagedPostgresAdoptionCustody()
		}
		return grant.Fresh, nil
	}
	verifyBeforeEffect := func(ctx context.Context) error {
		if err := verify(ctx); err != nil {
			return err
		}
		grant := admissions.Disable
		if admissions.Shutdown.Revision != 0 {
			grant = admissions.Shutdown
		}
		if grant.Fresh && !grant.usableAt(time.Now().UTC()) {
			return invalidManagedPostgresAdoptionCustody()
		}
		return nil
	}
	stopped, err := executor.FencePostgresRollback(ctx, bound.prior.Target, granted, verifyBeforeEffect)
	if err != nil {
		return result, err
	}
	custody, err := bound.observeFenced(ctx, local, executor, admissions)
	if err != nil {
		return result, err
	}
	if !samePostgresRollbackObservation(custody.Custody.Original, stopped) {
		return result, invalidManagedPostgresAdoptionCustody()
	}
	return custody, nil
}

// ObserveManagedPostgresAdoptionIncumbentFence reconciles an already-admitted
// shutdown for this Work attempt. It never repeats either Docker effect.
func ObserveManagedPostgresAdoptionIncumbentFence(
	ctx context.Context,
	commands runner.Runner,
	input ManagedPostgresAdoptionCustodyInput,
	admissions ManagedPostgresAdoptionFenceAdmissions,
) (result ManagedPostgresAdoptionFenceObservation, resultErr error) {
	bound, err := openManagedAdoptionIncumbent(ctx, commands, input)
	if err != nil {
		return result, err
	}
	defer clear(bound.artifact.CanonicalYaml)
	ctx, cancel := context.WithDeadline(ctx, input.Attempt.Deadline)
	defer cancel()
	executor, err := backingfence.New(input.VolumeRoot)
	if err != nil {
		return result, err
	}
	defer func() {
		if err := executor.Close(); err != nil {
			result = ManagedPostgresAdoptionFenceObservation{}
			resultErr = errs.WrapJoined(errs.KindRequestFailed, resultErr, err)
		}
	}()
	return bound.observeFenced(ctx, postgresRollbackAgentRunner{Runner: commands}, executor, admissions)
}

func (bound managedAdoptionIncumbent) fenceAction(
	action backingfence.Action,
	previous int64,
) ManagedPostgresAdoptionFenceAction {
	return ManagedPostgresAdoptionFenceAction{AttemptID: bound.input.Attempt.ID, WorkInput: bound.input.Attempt.Input,
		Approved: bound.input.Approved, Action: action, Target: bound.prior.Target, Storage: bound.plan.Preflight.Storage,
		ConsumerDockerID: bound.plan.Preflight.ConsumerDockerID, EndpointID: bound.plan.Preflight.ConsumerEndpointID,
		PreviousRevision: previous}
}

func validManagedPostgresAdoptionFenceGrant(
	grant ManagedPostgresAdoptionFenceGrant,
	want ManagedPostgresAdoptionFenceAction,
	attempt workexecution.Attempt,
) bool {
	return attempt.StartedAt != nil && grant.Action == want && grant.Revision > want.PreviousRevision &&
		grant.AdmittedAt.Location() == time.UTC && grant.ExpiresAt.Location() == time.UTC &&
		!grant.AdmittedAt.Before(*attempt.StartedAt) && grant.AdmittedAt.Before(grant.ExpiresAt) &&
		!grant.ExpiresAt.After(attempt.Deadline)
}

func (bound managedAdoptionIncumbent) observeFenced(
	ctx context.Context,
	commands runner.Runner,
	executor *backingfence.Executor,
	admissions ManagedPostgresAdoptionFenceAdmissions,
) (ManagedPostgresAdoptionFenceObservation, error) {
	var zero ManagedPostgresAdoptionFenceObservation
	attempt, disable, shutdown := bound.input.Attempt, admissions.Disable, admissions.Shutdown
	if !validManagedPostgresAdoptionFenceGrant(disable, bound.fenceAction(backingfence.DisableRestart, 0), attempt) ||
		!validManagedPostgresAdoptionFenceGrant(
			shutdown,
			bound.fenceAction(backingfence.RequestShutdown, disable.Revision),
			attempt,
		) ||
		shutdown.AdmittedAt.Before(disable.AdmittedAt) {
		return zero, invalidManagedPostgresAdoptionCustody()
	}
	custody, err := bound.observe(ctx, commands, executor, true)
	if err != nil {
		return zero, err
	}
	if !withinManagedPostgresAdoptionShutdown(custody.Original, shutdown) {
		return zero, invalidManagedPostgresAdoptionCustody()
	}
	admissions.Disable.Fresh, admissions.Shutdown.Fresh = false, false
	return ManagedPostgresAdoptionFenceObservation{Custody: custody, Admissions: admissions}, nil
}

func withinManagedPostgresAdoptionShutdown(
	original backingfence.Observation,
	grant ManagedPostgresAdoptionFenceGrant,
) bool {
	return grant.usableAt(original.FinishedAt)
}

func (grant ManagedPostgresAdoptionFenceGrant) usableAt(at time.Time) bool {
	return !at.Before(grant.AdmittedAt) && at.Before(grant.ExpiresAt)
}
