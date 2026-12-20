package agent

import (
	"context"
	"crypto/sha256"
	"errors"
	"log/slog"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func (workers *executionWorkers) submitManagedPostgresAdoption(
	wire *agentpb.ManagedPostgresAdoptionAssignment,
	available int,
	logger *slog.Logger,
) error {
	session := workers.backingChanges
	if session == nil || session.native == nil || session.rollback == nil {
		return invalidManagedPostgresAdoptionWorker()
	}
	input, err := executionplan.OpenManagedPostgresAdoptionAssignment(wire, workers.identity, session.volumeRoot)
	if err != nil {
		return err
	}
	owned := false
	defer func() {
		if !owned {
			input.ClearArtifacts()
		}
	}()
	raw, err := (proto.MarshalOptions{Deterministic: true}).Marshal(wire)
	if err != nil {
		return invalidManagedPostgresAdoptionWorker()
	}
	fingerprint := sha256.Sum256(raw)
	clear(raw)

	attempt := input.Attempt
	workers.mu.Lock()
	defer workers.mu.Unlock()
	if workers.closed || workers.ctx.Err() != nil {
		return invalidManagedPostgresAdoptionWorker()
	}
	if active, exists := workers.active[attempt.WorkItemID]; exists {
		if input.Recovery != nil && active.managedPostgresAdoption != nil &&
			workexecution.SameAssignment(active.attempt, attempt) {
			return nil
		}
		if active.managedPostgresAdoption == nil || *active.managedPostgresAdoption != fingerprint {
			return invalidManagedPostgresAdoptionWorker()
		}
		return nil
	}
	if available <= 0 || !workers.canAdmit(attempt.TaskID) {
		return errs.New(errs.KindStateConflict, "Agent execution capacity is exhausted")
	}
	execution, err := workers.ownership.Begin(attempt)
	if err != nil {
		return err
	}
	owned = true
	workers.active[attempt.WorkItemID] = activeExecution{attempt: attempt, managedPostgresAdoption: &fingerprint}
	workers.wait.Add(1)
	go func() {
		defer workers.wait.Done()
		defer input.ClearArtifacts()
		ctx := workers.executionContext(attempt)
		err := session.runManagedPostgresAdoption(ctx, input, workers.ownership.Check)
		if err := errors.Join(err, execution.Close()); err != nil && workers.ctx.Err() == nil && logger != nil {
			logger.WarnContext(ctx, "Managed PostgreSQL adoption requires reconciliation",
				"task", attempt.TaskID, "attempt", attempt.ID, "error", err)
		}
		select {
		case workers.outputs <- executionOutput{attempt: attempt}:
		case <-workers.ctx.Done():
		}
	}()
	return nil
}

func (session *backingChangeSession) runManagedPostgresAdoption(
	ctx context.Context,
	input executionplan.ManagedPostgresAdoptionAssignment,
	confirmClaim func() error,
) error {
	attempt := input.Attempt
	ctx, cancel := context.WithDeadline(ctx, attempt.Deadline)
	defer cancel()
	started, err := session.native.startManagedPostgresAdoption(ctx, attempt)
	if err != nil {
		return err
	}
	if time.Until(started) > 0 {
		if err := waitForNativeStart(ctx, attempt.Deadline, started); err != nil {
			return err
		}
	}
	attempt.StartedAt = &started
	if input.Recovery != nil {
		return session.compensateManagedPostgresAdoption(ctx, input, attempt, confirmClaim)
	}
	raw, approved, err := executionplan.CaptureManagedPostgresAdoptionPlan(input.Plan, session.volumeRoot)
	if err != nil || approved != input.Approved {
		return invalidManagedPostgresAdoptionWorker()
	}
	custody := composehelper.ManagedPostgresAdoptionCustodyInput{
		Attempt: attempt, Approved: approved, Plan: raw, IncumbentArtifact: input.IncumbentArtifact,
		VolumeRoot: session.volumeRoot,
	}
	runtime := composehelper.ManagedPostgresAdoptionRuntimeInput{
		Custody: custody, PrimaryArtifact: input.PrimaryArtifact, ProxyArtifact: input.ProxyArtifact,
		PrimaryReference: input.Primary, ProxyReference: input.Proxy, OwnerHeadRevision: input.OwnerHeadRevision,
		ConfirmClaim: func(ctx context.Context, _ workexecution.Attempt) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			return confirmClaim()
		},
	}
	if err := composehelper.ConfirmManagedPostgresAdoptionRuntimeReady(ctx, session.rollback, runtime); err != nil {
		return err
	}
	if err := confirmClaim(); err != nil {
		return err
	}
	fence, err := composehelper.FenceManagedPostgresAdoptionIncumbent(
		ctx, session.rollback, custody,
		func(ctx context.Context, action composehelper.ManagedPostgresAdoptionFenceAction) (
			composehelper.ManagedPostgresAdoptionFenceGrant, error,
		) {
			if err := confirmClaim(); err != nil {
				return composehelper.ManagedPostgresAdoptionFenceGrant{}, err
			}
			grant, err := session.native.admitManagedPostgresAdoptionFence(ctx, attempt, action)
			if err != nil {
				return composehelper.ManagedPostgresAdoptionFenceGrant{}, err
			}
			if err := confirmClaim(); err != nil {
				return composehelper.ManagedPostgresAdoptionFenceGrant{}, err
			}
			return grant, ctx.Err()
		},
	)
	if err != nil {
		return err
	}
	if err := confirmClaim(); err != nil {
		return err
	}
	view, original := fence.Custody, fence.Custody.Original
	runtime.FenceReport = executionplan.ManagedPostgresAdoptionFenceReport{
		AttemptID: attempt.ID, WorkInput: attempt.Input, Approved: approved,
		DisableRevision: fence.Admissions.Disable.Revision, ShutdownRevision: fence.Admissions.Shutdown.Revision,
		ContainerID: original.ContainerID, Storage: view.Storage, VolumeID: view.VolumeID, VolumeKey: view.VolumeKey,
		ConsumerDockerID: view.ConsumerDockerID, EndpointID: view.EndpointID,
		StartedAt: original.StartedAt, FinishedAt: original.FinishedAt, ObservedAt: view.ObservedAt,
		Exited: original.Status == backingfence.Exited, RestartDisabled: original.RestartDisabled,
		ExitCode: original.ExitCode, AliasVacant: view.AliasVacant,
	}
	runtime.FenceEvidence, runtime.FenceRevision, err = session.native.recordManagedPostgresAdoptionFence(
		ctx,
		attempt,
		runtime.FenceReport,
	)
	if err != nil {
		return err
	}
	return session.applyManagedPostgresAdoptionRuntime(ctx, runtime)
}

func (session *backingChangeSession) applyManagedPostgresAdoptionRuntime(ctx context.Context,
	input composehelper.ManagedPostgresAdoptionRuntimeInput,
) error {
	attempt := input.Custody.Attempt
	observed, err := composehelper.ApplyManagedPostgresAdoptionRuntime(
		ctx,
		session.rollback,
		input,
		func(ctx context.Context, action executionplan.ManagedPostgresAdoptionRuntimeAction) (
			executionplan.ManagedPostgresAdoptionRuntimeGrant, error,
		) {
			return session.native.admitManagedPostgresAdoptionRuntime(ctx, attempt, action)
		},
		func(ctx context.Context, report executionplan.ManagedPostgresAdoptionRuntimeReport) (workexecution.Input, int64, error) {
			return session.native.recordManagedPostgresAdoptionRuntime(ctx, attempt, report)
		},
	)
	if err != nil {
		return err
	}
	defer clear(observed.EnvoyReadback)
	if err := input.ConfirmClaim(ctx, attempt); err != nil {
		return err
	}
	return session.native.completeManagedPostgresAdoptionRuntime(
		ctx,
		attempt,
		executionplan.ManagedPostgresAdoptionCompletion{
			Topology: observed.Topology, Primary: observed.Primary, StableAlias: observed.StableAlias, ProxyArtifact: input.ProxyReference,
			FenceRevision: input.FenceRevision, FenceEvidence: input.FenceEvidence,
			RuntimeRevision: observed.RuntimeRevision, RuntimeEvidence: observed.RuntimeEvidence, EnvoyReadback: observed.EnvoyReadback,
		},
	)
}

func invalidManagedPostgresAdoptionWorker() error {
	return errs.New(
		errs.KindStateConflict,
		"Managed PostgreSQL adoption requires its exact assignment and effect grant",
	)
}
