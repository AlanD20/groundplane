package backingservices

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	backingchangeledger "github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func (owner *InstanceRestoreWork) PrepareInterruptedDormantDelivery(ctx context.Context, view workqueue.ResumeView,
	authorization agentregistration.WorkAuthorization, managedReady bool,
) (*agentpb.BackingChangePostgresInterruptedAdoptedCleanupDelivery, error) {
	if view.Work.Task.Task.Action != workexecution.ActionRestore || view.Checkpoint.Record == nil {
		return nil, nil
	}
	sequence := view.Checkpoint.Record.Sequence
	if sequence < 2 || sequence > 7 || sequence > 2 && !managedReady {
		return nil, nil
	}
	session, err := authorization.Conditions()
	if err != nil {
		return nil, err
	}
	ref := backingChangeAttemptRef(view.Attempt.Attempt)
	snapshot, err := owner.changes.Read(ctx, ref, view.Work.ReadRevision)
	if err != nil {
		return nil, err
	}
	cutover := snapshot.Cutover
	missing := snapshot.Plan.Mode == backingchange.Managed && snapshot.Plan.PriorAbsence != nil
	if (!missing && len(cutover.Receipts) != 1) || len(cutover.Receipts) == 0 ||
		cutover.Receipts[0].Effect.Step != backingchange.VerifyCandidate {
		return nil, nil
	}
	var managedEndpoint *backingchange.ManagedEndpointAuthority
	var managedInput workexecution.Input
	var grant backingchangeledger.PreparedPostgresDormantCleanup
	now := time.Now().UTC()
	switch snapshot.Plan.Mode {
	case backingchange.Direct:
		if sequence != 2 || cutover.Pending != nil {
			return nil, nil
		}
		grant, err = owner.changes.PrepareInterruptedPostgresDormantCleanup(
			ctx,
			ref,
			view.Work.ReadRevision,
			authorization.Identity(),
			now,
		)
	case backingchange.Managed:
		if !managedReady || !missing && sequence > 3 || sequence == 2 && cutover.Pending != nil ||
			sequence == 3 && (cutover.Pending == nil || cutover.Pending.Step != backingchange.FenceOriginal) {
			return nil, nil
		}
		var managed backingchangeledger.PreparedManagedPostgresDormantCleanup
		managed, err = owner.changes.PrepareInterruptedManagedPostgresDormantCleanup(
			ctx,
			ref,
			view.Work.ReadRevision,
			authorization.Identity(),
			now,
		)
		if err == nil && managed.VerifiedRevision == 0 {
			return nil, nil
		}
		grant, managedEndpoint, managedInput = managed.PreparedPostgresDormantCleanup, &managed.Authority, managed.AuthorityInput
	default:
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer clear(grant.RestoreArtifact)
	defer clear(grant.RuntimeInput)
	defer clear(grant.PriorRuntime)
	defer clear(grant.PriorAbsence)
	revision, err := owner.commitInstanceCheckpoint(
		ctx,
		grant.Change,
		session,
		grant.VerifiedRevision,
		grant.ReplayRevision,
	)
	if err != nil {
		return nil, err
	}
	return executionplan.EncodeInterruptedAdoptedPostgresCleanupDelivery(
		executionplan.InterruptedAdoptedPostgresCleanupDelivery{
			InterruptedPostgresCandidateCleanupDelivery: executionplan.InterruptedPostgresCandidateCleanupDelivery{
				Forward: grant.Forward, Replacement: grant.Replacement, Plan: grant.Plan, CandidateGrant: grant.CandidateGrant,
				CandidateGrantRevision: grant.CandidateGrantRevision, CleanupGrantRevision: revision, Launch: grant.Launch,
				LaunchRevision: grant.LaunchRevision, RestoreArtifact: grant.RestoreArtifact, RuntimeInput: grant.RuntimeInput, RecordedAt: grant.RecordedAt,
			},
			Verified: grant.VerifiedCandidate, VerifiedRevision: grant.VerifiedRevision, Dormant: grant.Dormant,
			Shutdown: grant.Shutdown, PriorRuntime: grant.PriorRuntime, PriorAbsence: grant.PriorAbsence,
			ManagedEndpoint: managedEndpoint, ManagedInput: managedInput, ManagedReplay: managedEndpoint != nil && grant.ReplayRevision > 0,
		},
	)
}

func (owner *InstanceRestoreWork) ReportInterruptedDormantCleanup(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	report *agentpb.BackingChangePostgresInterruptedAdoptedCleanupReport,
) (*agentpb.BackingChangePostgresInterruptedAdoptedCleanupAck, error) {
	claimed, readback, err := executionplan.OpenInterruptedAdoptedPostgresCleanupReport(
		report,
		authorization.Identity(),
	)
	if err != nil {
		return nil, err
	}
	view, err := owner.queue.ReadResume(ctx, claimed.TaskID, claimed.WorkItemID, claimed.ID, claimed.Executor)
	if err != nil {
		return nil, err
	}
	if !workexecution.SameAssignment(claimed, view.Attempt.Attempt) ||
		view.Work.Item.Item.Operation != workexecution.BackingChange ||
		view.Work.Task.Task.Action != workexecution.ActionRestore {
		return nil, invalidBackingChangeCompletion()
	}
	ref := backingChangeAttemptRef(view.Attempt.Attempt)
	recovered, err := owner.changes.HasInterruptedPostgresAdoptedObservation(ctx, ref, view.Work.ReadRevision)
	if err != nil {
		return nil, err
	}
	prepare := owner.changes.PrepareInterruptedPostgresDormantResult
	if recovered {
		prepare = owner.changes.PrepareInterruptedPostgresAdoptedResult
	}
	prepared, err := prepare(ctx, ref,
		view.Work.ReadRevision, authorization.Identity(), readback, time.Now().UTC())
	if err != nil {
		return nil, err
	}
	session, err := authorization.Conditions()
	if err != nil {
		keyvalue.ClearMutationValues(prepared.Change.Mutations)
		return nil, err
	}
	revision, err := owner.commitInstanceCheckpoint(
		ctx,
		prepared.Change,
		session,
		readback.CleanupGrantRevision,
		prepared.ReplayRevision,
	)
	if err != nil {
		return nil, err
	}
	return executionplan.EncodeInterruptedAdoptedPostgresCleanupAck(report, revision)
}
