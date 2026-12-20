package backingservices

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	backingrecords "github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func isManagedPostgresAdoptionWork(view workqueue.ResumeView) bool {
	task, item := view.Work.Task.Task, view.Work.Item.Item
	return task.Action == workexecution.ActionUpdate && item.Operation == workexecution.BackingChange &&
		item.ID == backingrecords.ManagedPostgresAdoptionWorkID(task)
}

func (owner *InstanceRestoreWork) ConfigureManagedPostgresAdoption(
	backings *backingrecords.Repository,
	volumeRoot string,
) error {
	if owner == nil || owner.managedAdoptionFence != nil {
		return invalidManagedPostgresAdoptionAdmission()
	}
	ledger, err := NewManagedPostgresAdoptionFenceLedger(owner.queue, backings, volumeRoot)
	if err != nil {
		return err
	}
	owner.managedAdoptionFence = ledger
	return nil
}

func (owner *InstanceRestoreWork) LoadManagedPostgresAdoptionAssignment(ctx context.Context,
	view workqueue.ResumeView,
) (*agentpb.ManagedPostgresAdoptionAssignment, error) {
	if owner == nil || owner.managedAdoptionFence == nil || !isManagedPostgresAdoptionWork(view) {
		return nil, invalidManagedPostgresAdoptionAdmission()
	}
	ledger := owner.managedAdoptionFence
	if view.Attempt.Attempt.Direction == workexecution.Recovery {
		return owner.loadManagedPostgresAdoptionRecoveryAssignment(ctx, view)
	}
	approved, err := ledger.backings.ReadManagedPostgresAdoptionAssignment(ctx, owner.queue, view, ledger.volumeRoot)
	if err != nil {
		return nil, err
	}
	defer approved.Clear()
	primary, proxy, err := compileManagedPostgresAdoptionDelivery(approved, ledger.volumeRoot)
	if err != nil {
		return nil, err
	}
	defer clear(primary)
	defer clear(proxy)
	key := blueprints.EnvironmentBlueprintHeadKey(view.Work.Task.Task.Scope.EnvironmentID)
	var head int64
	for _, condition := range approved.Conditions {
		if condition.Key == key {
			head = condition.ModRevision
			break
		}
	}
	return executionplan.EncodeManagedPostgresAdoptionAssignment(executionplan.ManagedPostgresAdoptionAssignment{
		Attempt: view.Attempt.Attempt, Plan: approved.Plan, Approved: approved.Approved,
		Primary: workexecution.Input(approved.Artifacts.Primary), Proxy: workexecution.Input(approved.Artifacts.Proxy),
		IncumbentArtifact: approved.IncumbentArtifact, PrimaryArtifact: primary, ProxyArtifact: proxy,
		OwnerHeadRevision: head,
	}, ledger.volumeRoot)
}

func (owner *InstanceRestoreWork) loadManagedPostgresAdoptionRecoveryAssignment(
	ctx context.Context,
	view workqueue.ResumeView,
) (*agentpb.ManagedPostgresAdoptionAssignment, error) {
	ledger := owner.managedAdoptionFence
	snapshot, err := ledger.backings.ReadManagedPostgresAdoptionCompensationAssignment(
		ctx,
		ledger.queue,
		view,
		ledger.volumeRoot,
	)
	if err != nil {
		return nil, err
	}
	defer snapshot.Clear()
	primary, proxy, err := compileManagedPostgresAdoptionDelivery(
		snapshot.ManagedPostgresAdoptionAssignmentSnapshot,
		ledger.volumeRoot,
	)
	if err != nil {
		return nil, err
	}
	defer clear(primary)
	defer clear(proxy)
	return executionplan.EncodeManagedPostgresAdoptionAssignment(executionplan.ManagedPostgresAdoptionAssignment{
		Attempt: view.Attempt.Attempt, Plan: snapshot.Plan, Approved: snapshot.Approved,
		Primary: workexecution.Input(snapshot.Artifacts.Primary), Proxy: workexecution.Input(snapshot.Artifacts.Proxy),
		IncumbentArtifact: snapshot.IncumbentArtifact, PrimaryArtifact: primary, ProxyArtifact: proxy,
		OwnerHeadRevision: snapshot.OwnerHeadRevision, Recovery: &snapshot.Recovery,
	}, ledger.volumeRoot)
}

func compileManagedPostgresAdoptionDelivery(
	approved backingrecords.ManagedPostgresAdoptionAssignmentSnapshot,
	volumeRoot string,
) ([]byte, []byte, error) {
	plan, ref, err := executionplan.CaptureManagedPostgresAdoptionPlan(approved.Plan, volumeRoot)
	defer clear(plan)
	if err != nil || ref != approved.Approved {
		return nil, nil, invalidManagedPostgresAdoptionAdmission()
	}
	var incumbent agentpb.ComposeArtifact
	defer func() { clear(incumbent.CanonicalYaml) }()
	if proto.Unmarshal(approved.IncumbentArtifact, &incumbent) != nil {
		return nil, nil, invalidManagedPostgresAdoptionAdmission()
	}
	compiled, err := CompileManagedPostgresAdoptionArtifacts(plan, ref, &incumbent, volumeRoot)
	if err != nil {
		return nil, nil, err
	}
	defer clear(compiled.Primary.CanonicalYaml)
	defer clear(compiled.Proxy.CanonicalYaml)
	if compiled.Witness != approved.Artifacts {
		return nil, nil, invalidManagedPostgresAdoptionAdmission()
	}
	marshal := proto.MarshalOptions{Deterministic: true}
	primary, err := marshal.Marshal(compiled.Primary)
	if err != nil {
		return nil, nil, err
	}
	proxy, err := marshal.Marshal(compiled.Proxy)
	if err != nil {
		clear(primary)
		return nil, nil, err
	}
	return primary, proxy, nil
}

func (owner *InstanceRestoreWork) ReconcileManagedPostgresAdoption(ctx context.Context, view workqueue.ResumeView,
	auth agentregistration.WorkAuthorization,
) error {
	if owner == nil || owner.managedAdoptionFence == nil || !isManagedPostgresAdoptionWork(view) {
		return invalidManagedPostgresAdoptionAdmission()
	}
	ledger := owner.managedAdoptionFence
	at := time.Now().UTC()
	var change workqueue.Change
	var err error
	switch {
	case view.Attempt.Attempt.Direction == workexecution.Recovery:
		change, err = ledger.backings.PrepareManagedPostgresAdoptionCompensationTakeover(
			ctx, ledger.queue, view, auth, ledger.volumeRoot, at)
	case view.Checkpoint.Record == nil:
		change, err = ledger.backings.PrepareManagedPostgresAdoptionBeforeEffects(
			ctx,
			ledger.queue,
			view,
			auth,
			ledger.volumeRoot,
			at,
		)
	default:
		change, err = ledger.backings.PrepareManagedPostgresAdoptionRecovery(
			ctx,
			ledger.queue,
			view,
			auth,
			ledger.volumeRoot,
			at,
		)
	}
	if err != nil {
		return err
	}
	defer keyvalue.ClearMutationValues(change.Mutations)
	if len(change.Mutations) == 0 {
		return nil
	}
	result, err := ledger.queue.Commit(ctx, change)
	keyvalue.ClearValues(result.FailureReads)
	if err != nil {
		return err
	}
	if !result.Succeeded {
		return invalidManagedPostgresAdoptionAdmission()
	}
	return nil
}

func (owner *InstanceRestoreWork) ValidateManagedPostgresAdoptionStartRequest(ctx context.Context,
	authorization agentregistration.WorkAuthorization, attempt workexecution.Attempt,
) error {
	if owner == nil || owner.managedAdoptionFence == nil || authorization.Identity() != attempt.Executor {
		return invalidManagedPostgresAdoptionAdmission()
	}
	view, err := owner.queue.ReadResume(ctx, attempt.TaskID, attempt.WorkItemID, attempt.ID, attempt.Executor)
	if err != nil {
		return err
	}
	if !view.CurrentExecutor || !view.ActiveAttempt || !workexecution.SameAssignment(attempt, view.Attempt.Attempt) ||
		!isManagedPostgresAdoptionWork(view) || !view.Work.Task.Task.PublicationComplete {
		return invalidManagedPostgresAdoptionAdmission()
	}
	return nil
}

func (owner *InstanceRestoreWork) ManagedPostgresAdoptionFence(ctx context.Context,
	auth agentregistration.WorkAuthorization, request *agentpb.ManagedPostgresAdoptionFenceRequest,
) (*agentpb.ManagedPostgresAdoptionFenceReply, error) {
	if owner == nil || owner.managedAdoptionFence == nil {
		return nil, invalidManagedPostgresAdoptionAdmission()
	}
	ledger := owner.managedAdoptionFence
	if len(request.GetAction()) > 0 {
		attempt, action, err := executionplan.OpenManagedPostgresAdoptionFenceAction(request, auth.Identity())
		if err != nil {
			return nil, err
		}
		ref := backingrecords.ManagedPostgresAdoptionAttempt{
			TaskID:    attempt.TaskID,
			WorkID:    attempt.WorkItemID,
			AttemptID: attempt.ID,
		}
		grant, err := ledger.Admit(ctx, auth, ref, action)
		if err != nil {
			return nil, err
		}
		return executionplan.EncodeManagedPostgresAdoptionFenceGrant(request, grant)
	}
	attempt, report, err := executionplan.OpenManagedPostgresAdoptionFenceReport(request, auth.Identity())
	if err != nil {
		return nil, err
	}
	ref := backingrecords.ManagedPostgresAdoptionAttempt{
		TaskID:    attempt.TaskID,
		WorkID:    attempt.WorkItemID,
		AttemptID: attempt.ID,
	}
	evidence, revision, err := ledger.Record(ctx, auth, ref, report)
	if err != nil {
		return nil, err
	}
	return executionplan.EncodeManagedPostgresAdoptionFenceReceipt(request, evidence, revision)
}
