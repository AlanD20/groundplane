package backingservices

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/workdispatch"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	backingrecords "github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type InstanceRestoreWork struct {
	queue                            *workqueue.Repository
	changes                          *backingchange.Repository
	restoreDesired                   CompileInstanceRestoreDesired
	postgresRollbackDesired          CompilePostgresRollbackDesired
	managedPostgresRollbackDesired   CompileManagedPostgresRollbackDesired
	postgresReplicationFenceBackings *backingrecords.Repository
	managedAdoptionFence             *ManagedPostgresAdoptionFenceLedger
	managedAdoptionDesired           compileManagedPostgresAdoptionDesired
}

func NewInstanceRestoreWork(
	queue *workqueue.Repository,
	changes *backingchange.Repository,
) (*InstanceRestoreWork, error) {
	if queue == nil || changes == nil {
		return nil, errs.New(errs.KindInternal, "Backing Service restore delivery is not configured")
	}
	return &InstanceRestoreWork{queue: queue, changes: changes}, nil
}

func (owner *InstanceRestoreWork) LoadWorkAssignment(
	ctx context.Context,
	view workqueue.ResumeView,
) (*agentpb.BackingChangeAssignment, error) {
	return workdispatch.LoadBackingChangeAssignment(ctx, owner.changes, view)
}

func (owner *InstanceRestoreWork) AuthorizeAgentStart(
	ctx context.Context,
	view workqueue.ResumeView,
) (workqueue.Change, error) {
	if view.Work.Item.Item.Operation != workexecution.BackingChange {
		return workqueue.Change{}, errs.New(errs.KindStateConflict, "Backing restore Start names another operation")
	}
	ref := backingChangeAttemptRef(view.Attempt.Attempt)
	if isManagedPostgresAdoptionWork(view) {
		if owner.managedAdoptionFence == nil {
			return workqueue.Change{}, invalidManagedPostgresAdoptionAdmission()
		}
		ledger := owner.managedAdoptionFence
		registration, err := owner.queue.ReadExecutor(ctx, view.Work.Item.Item.Placement)
		if err != nil {
			return workqueue.Change{}, err
		}
		if registration.Revision != view.ExecutorRevision ||
			registration.Record.Identity != view.Attempt.Attempt.Executor ||
			!registration.Record.AllowsManagedPostgresAdoption() {
			return workqueue.Change{}, invalidManagedPostgresAdoptionAdmission()
		}
		if view.Attempt.Attempt.Direction == workexecution.Recovery {
			snapshot, err := ledger.backings.ReadManagedPostgresAdoptionCompensationAssignment(
				ctx,
				owner.queue,
				view,
				ledger.volumeRoot,
			)
			if err != nil {
				return workqueue.Change{}, err
			}
			defer snapshot.Clear()
			return workqueue.Change{Conditions: snapshot.Conditions}, nil
		}
		return ledger.backings.AuthorizeManagedPostgresAdoptionStart(ctx, owner.queue, view, ledger.volumeRoot)
	}
	if view.Work.Task.Task.Action == workexecution.ActionUpdate {
		if owner.restoreDesired == nil || view.Attempt.Attempt.StartedAt != nil {
			return workqueue.Change{}, errs.New(
				errs.KindStateConflict,
				"PostgreSQL runtime change Start requires its serving publication owner and an unstarted attempt",
			)
		}
		snapshot, err := owner.changes.ReadPostgresReplicationAssignment(
			ctx,
			ref,
			view.Work.ReadRevision,
			time.Now().UTC(),
		)
		if err != nil {
			return workqueue.Change{}, err
		}
		defer snapshot.Clear()
		return workqueue.Change{Conditions: snapshot.Conditions}, nil
	}
	if view.Work.Task.Task.Action == workexecution.ActionRollback {
		return owner.changes.PreparePostgresRollbackStart(ctx, ref, view.Work.ReadRevision)
	}
	return owner.changes.PrepareInstanceStart(ctx, ref, view.Work.ReadRevision)
}

// Grant binds the request to the authenticated running attempt, commits new
// authority once, and replays its original revision after exact revalidation.
func (owner *InstanceRestoreWork) Grant(ctx context.Context, authorization agentregistration.WorkAuthorization,
	request *agentpb.BackingChangeGrantRequest,
) (*agentpb.BackingChangeEffectGrant, error) {
	if owner == nil || ctx == nil || request == nil || request.GetEffectSequence() == 0 ||
		executionplan.RejectUnknown(request) != nil {
		return nil, errs.New(errs.KindValidationFailed, "Backing Service effect grant request is invalid")
	}
	guards, err := authorization.Conditions()
	if err != nil {
		return nil, err
	}
	view, err := owner.readRunningAttempt(ctx, authorization, request.GetAttempt())
	if err != nil {
		return nil, err
	}
	attempt := view.Attempt.Attempt
	prepared, err := owner.prepareInstanceEffectGrant(ctx, backingChangeAttemptRef(attempt), view.Work.ReadRevision,
		request.GetEffectSequence(), time.Now().UTC())
	if err != nil {
		return nil, err
	}
	defer keyvalue.ClearMutationValues(prepared.Change.Mutations)
	prepared.Change.Conditions, err = keyvalue.MergeExactGuards(prepared.Change.Conditions, guards)
	if err != nil {
		return nil, err
	}
	if prepared.ReplayRevision > 0 {
		if err := owner.changes.ConfirmGrantReplay(ctx, prepared.Change.Conditions); err != nil {
			return nil, err
		}
		return executionplan.EncodeBackingChangeEffectGrant(attempt, prepared.Effect, prepared.ReplayRevision, true)
	}
	committed, err := owner.queue.Commit(ctx, prepared.Change)
	keyvalue.ClearValues(committed.FailureReads)
	if err != nil {
		return nil, err
	}
	if !committed.Succeeded || committed.Revision <= 0 {
		return nil, errs.New(
			errs.KindStateConflict,
			"Backing Service authority changed before the effect grant committed",
		)
	}
	return executionplan.EncodeBackingChangeEffectGrant(attempt, prepared.Effect, committed.Revision, false)
}

func (owner *InstanceRestoreWork) CandidateLaunch(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	request *agentpb.BackingChangeLaunchRequest,
) (*agentpb.BackingChangeLaunchAck, error) {
	if owner == nil || ctx == nil || request == nil || executionplan.RejectUnknown(request) != nil {
		return nil, errs.New(errs.KindValidationFailed, "Backing Service candidate launch request is invalid")
	}
	session, err := authorization.Conditions()
	if err != nil {
		return nil, err
	}
	view, err := owner.readRunningAttempt(ctx, authorization, request.GetAttempt())
	if err != nil {
		return nil, err
	}
	prepared, err := owner.changes.PrepareCandidateLaunch(ctx, backingChangeAttemptRef(view.Attempt.Attempt),
		view.Work.ReadRevision, request, time.Now().UTC())
	if err != nil {
		return nil, err
	}
	defer keyvalue.ClearMutationValues(prepared.Change.Mutations)
	prepared.Change.Conditions, err = keyvalue.MergeExactGuards(prepared.Change.Conditions, session)
	if err != nil {
		return nil, err
	}
	launchRevision := prepared.LaunchRevision
	if len(prepared.Change.Mutations) == 0 {
		if err := owner.changes.ConfirmGrantReplay(ctx, prepared.Change.Conditions); err != nil {
			return nil, err
		}
	} else {
		committed, err := owner.queue.Commit(ctx, prepared.Change)
		keyvalue.ClearValues(committed.FailureReads)
		if err != nil {
			return nil, err
		}
		if !committed.Succeeded || committed.Revision <= request.GetGrantRevision() {
			return nil, errs.New(errs.KindStateConflict, "Backing Service candidate authority changed before launch was committed")
		}
		launchRevision = committed.Revision
	}
	return &agentpb.BackingChangeLaunchAck{
		Attempt: proto.CloneOf(
			request.GetAttempt(),
		), EffectSequence: request.GetEffectSequence(), GrantRevision: request.GetGrantRevision(),
		Launch: prepared.Launch, LaunchRevision: launchRevision, Lookup: request.GetLookup(),
	}, nil
}

func (owner *InstanceRestoreWork) readRunningAttempt(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	identity *agentpb.WorkAttemptIdentity,
) (workqueue.ResumeView, error) {
	claimed, err := workexecution.DecodeAgentAttempt(identity, authorization.Identity())
	if err != nil {
		return workqueue.ResumeView{}, err
	}
	return owner.readClaimedRunningAttempt(ctx, claimed)
}

func (owner *InstanceRestoreWork) readClaimedRunningAttempt(
	ctx context.Context,
	claimed workexecution.Attempt,
) (workqueue.ResumeView, error) {
	view, err := owner.queue.ReadResume(ctx, claimed.TaskID, claimed.WorkItemID, claimed.ID, claimed.Executor)
	if err != nil {
		return workqueue.ResumeView{}, err
	}
	if !view.CurrentExecutor || !view.ActiveAttempt || !workexecution.SameAssignment(claimed, view.Attempt.Attempt) ||
		view.Attempt.Attempt.StartedAt == nil || view.Work.Item.Item.Operation != workexecution.BackingChange {
		return workqueue.ResumeView{}, errs.New(
			errs.KindStateConflict,
			"Backing Service effect request belongs to another or unstarted assignment",
		)
	}
	return view, nil
}

func backingChangeAttemptRef(attempt workexecution.Attempt) backingchange.AttemptRef {
	return backingchange.AttemptRef{
		TaskID:    attempt.TaskID,
		WorkID:    attempt.WorkItemID,
		AttemptID: attempt.ID,
		Executor:  attempt.Executor,
	}
}
