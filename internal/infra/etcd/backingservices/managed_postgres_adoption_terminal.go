package backingservices

import (
	"context"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

// PrepareManagedPostgresAdoptionTaskFinish binds Task settlement to the exact
// publication, compensation, or no-effects record written with Work settlement.
func (repository *Repository) PrepareManagedPostgresAdoptionTaskFinish(ctx context.Context, queue *workqueue.Repository,
	finished workqueue.FinishedWork,
) (workqueue.Change, error) {
	task := finished.Task.Task
	if !task.PublicationComplete || task.Action != workexecution.ActionUpdate || task.ExpectedItems != 1 ||
		len(finished.Items) != 1 {
		return workqueue.Change{}, invalidManagedPostgresAdoptionWork()
	}
	item := finished.Items[0]
	if item.Item.ID != ManagedPostgresAdoptionWorkID(task) || item.Item.Phase != workexecution.Settled ||
		item.Item.Input == nil || item.Item.Result == nil || item.Item.ActiveAttemptID != "" || item.Item.Operation != workexecution.BackingChange {
		return workqueue.Change{}, invalidManagedPostgresAdoptionWork()
	}
	guards := []keyvalue.Condition{{Key: workqueue.TaskKey(task.ID), ModRevision: finished.Task.Revision},
		{Key: workqueue.ItemKey(item.Item.ID), ModRevision: item.Revision},
		{Key: ManagedPostgresAdoptionReservationKey(task.Scope.ProjectID)}}
	if item.Item.AttemptNumber == 0 {
		view := workqueue.View{Task: finished.Task, Item: item, ReadRevision: finished.ReadRevision}
		revoked, err := queue.UnassignedRevocationConditions(ctx, view)
		if err != nil {
			return workqueue.Change{}, err
		}
		guards = append(guards, revoked...)
		guards = append(guards, keyvalue.Condition{Key: ManagedPostgresInstallationKey(task.Scope.ProjectID)})
		for _, key := range managedAdoptionFenceKeys(item.Item.ID) {
			guards = append(guards, keyvalue.Condition{Key: key})
		}
		return workqueue.Change{Conditions: guards}, nil
	}
	view, saved, err := queue.ReadAttempt(ctx, task.ID, item.Item.ID, item.Item.AttemptNumber, finished.ReadRevision)
	if err != nil {
		return workqueue.Change{}, err
	}
	attempt := saved.Attempt
	if view.Task.Revision != finished.Task.Revision || view.Item.Revision != item.Revision ||
		saved.Revision != item.Revision ||
		attempt.FinishedAt == nil ||
		attempt.Result == nil ||
		attempt.Input != *item.Item.Input {
		return workqueue.Change{}, invalidManagedPostgresAdoptionWork()
	}
	guards = append(guards, keyvalue.Condition{Key: workqueue.AttemptKey(attempt.ID), ModRevision: saved.Revision})
	if item.Item.Outcome == workexecution.Succeeded {
		_, publication, err := repository.readManagedPostgresAdoptionPublication(
			ctx,
			attempt,
			finished.ReadRevision,
			saved.Revision,
		)
		if err != nil {
			return workqueue.Change{}, err
		}
		if *item.Item.Result != *attempt.Result || item.Item.Cleanup != workexecution.CleanupNone {
			return workqueue.Change{}, invalidManagedPostgresAdoptionWork()
		}
		return workqueue.Change{Conditions: append(guards, publication)}, nil
	}
	proof, err := repository.readManagedPostgresAdoptionTerminalRecovery(ctx, view, saved)
	if err != nil {
		return workqueue.Change{}, err
	}
	guards = append(guards, proof, keyvalue.Condition{Key: ManagedPostgresInstallationKey(task.Scope.ProjectID)})
	return workqueue.Change{Conditions: guards}, nil
}

func (repository *Repository) readManagedPostgresAdoptionTerminalRecovery(ctx context.Context, view workqueue.View,
	saved workqueue.AttemptSnapshot,
) (keyvalue.Condition, error) {
	attempt, item := saved.Attempt, view.Item.Item
	var key string
	switch attempt.Direction {
	case workexecution.Forward:
		if item.Cleanup != workexecution.CleanupNone || attempt.Outcome != item.Outcome ||
			*item.Result != *attempt.Result {
			return keyvalue.Condition{}, invalidManagedPostgresAdoptionWork()
		}
		key = ManagedPostgresAdoptionWorkKey(item.ID) + "/no-effects"
	case workexecution.Recovery:
		if item.Cleanup != workexecution.CleanupComplete || attempt.Outcome != workexecution.Succeeded ||
			item.CleanupResult == nil || *item.CleanupResult != *attempt.Result {
			return keyvalue.Condition{}, invalidManagedPostgresAdoptionWork()
		}
		key = managedAdoptionCompensatedKey(item.ID)
	default:
		return keyvalue.Condition{}, invalidManagedPostgresAdoptionWork()
	}
	rows, err := readManagedAdoptionFenceRows(ctx, repository, view.ReadRevision, key)
	if err != nil {
		return keyvalue.Condition{}, err
	}
	defer keyvalue.ClearValues(rows)
	row := rows[0]
	if row == nil || row.Version != 1 || row.ModRevision != saved.Revision ||
		managedAdoptionFenceEvidence(attempt.Input, row.Value) != *attempt.Result {
		return keyvalue.Condition{}, invalidManagedPostgresAdoptionWork()
	}
	if attempt.Direction == workexecution.Recovery {
		proof, err := recordcodec.Decode[managedAdoptionCompensatedReceipt](row.Value, managedAdoptionCompensatedKind)
		if err != nil || proof.RecoveryAttemptID != attempt.ID || !proof.RecordedAt.Equal(*attempt.FinishedAt) {
			return keyvalue.Condition{}, invalidManagedPostgresAdoptionWork()
		}
	} else {
		proof, err := recordcodec.Decode[managedAdoptionBeforeEffectsProof](row.Value, "managed-postgres-adoption-no-effects")
		if err != nil || proof.AttemptID != attempt.ID || !proof.At.Equal(*attempt.FinishedAt) {
			return keyvalue.Condition{}, invalidManagedPostgresAdoptionWork()
		}
	}
	return keyvalue.Condition{Key: key, ModRevision: row.ModRevision}, nil
}

func (repository *Repository) replayManagedPostgresAdoptionCompletion(ctx context.Context,
	auth agentregistration.WorkAuthorization, view workqueue.ResumeView, observed ManagedPostgresAdoptionCompletion,
) (workqueue.Change, workexecution.Input, error) {
	var zero workqueue.Change
	var noEvidence workexecution.Input
	attempt, item := view.Attempt.Attempt, view.Work.Item.Item
	guards, err := auth.Conditions()
	if err != nil {
		return zero, noEvidence, err
	}
	if !view.CurrentExecutor ||
		!slices.Contains(guards, keyvalue.Condition{Key: workqueue.ExecutorKey(attempt.Executor),
			ModRevision: view.ExecutorRevision}) ||
		view.ActiveAttempt ||
		item.Phase != workexecution.Settled ||
		item.Outcome != workexecution.Succeeded ||
		item.Result == nil ||
		attempt.Result == nil ||
		*item.Result != *attempt.Result ||
		item.Operation != workexecution.BackingChange ||
		item.ID != ManagedPostgresAdoptionWorkID(view.Work.Task.Task) ||
		view.Work.Item.Revision != view.Attempt.Revision ||
		view.Checkpoint.Record == nil ||
		view.Checkpoint.Record.Evidence != observed.RuntimeEvidence ||
		view.Checkpoint.Revision != observed.RuntimeRevision {
		return zero, noEvidence, invalidManagedPostgresAdoptionWork()
	}
	stored, guard, err := repository.readManagedPostgresAdoptionPublication(
		ctx,
		attempt,
		view.Work.ReadRevision,
		view.Attempt.Revision,
	)
	if err != nil {
		return zero, noEvidence, err
	}
	proof, err := observed.Reference(attempt.Input)
	topology, topologyErr := backingchange.CaptureManagedPostgresInstallationEvidence(
		observed.Topology,
		attempt.Input.ID,
		observed.EnvoyReadback,
	)
	if err != nil || topologyErr != nil || proof != stored.Proof.PublicationEvidence || topology != *attempt.Result ||
		managedPromotionSHA(observed.EnvoyReadback) != stored.EnvoySHA256 {
		return zero, noEvidence, invalidManagedPostgresAdoptionWork()
	}
	guards, err = joinManagedAdoptionFenceGuards(guards, []keyvalue.Condition{guard,
		{Key: workqueue.ItemKey(item.ID), ModRevision: view.Work.Item.Revision},
		{Key: workqueue.AttemptKey(attempt.ID), ModRevision: view.Attempt.Revision},
		{Key: workqueue.CheckpointKey(attempt.ID), ModRevision: view.Checkpoint.Revision},
	})
	return workqueue.Change{Conditions: guards}, *attempt.Result, err
}

func (repository *Repository) readManagedPostgresAdoptionInstallation(ctx context.Context, owner BackupOwner,
	snapshot ManagedPostgresInstallationSnapshot,
) (ManagedPostgresInstallationSnapshot, error) {
	var zero ManagedPostgresInstallationSnapshot
	source := snapshot.Installation
	attempt, topology := source.InstalledBy, source.Topology
	if snapshot.Version != 1 || source.AdoptionTaskID != attempt.TaskID || owner.Adapter != "postgres" ||
		owner.AdapterVersion != "16" ||
		!managedOwnerHead(owner, snapshot.Revision) ||
		topology.OwnerHeadRevision >= snapshot.Revision ||
		topology.RenderGeneration != owner.RenderGeneration ||
		topology.ServiceID != owner.ServiceID ||
		topology.Primary.ProjectID != owner.ProjectID ||
		topology.Primary.EnvironmentID != owner.EnvironmentID ||
		topology.ConsumerNetwork.ID != owner.BackingNetworkID ||
		!owner.OwnsRetainedVolume(topology.Primary.DataVolumeID, topology.Primary.DataVolumeKey) {
		return zero, invalidManagedPostgresInstallation()
	}
	saved, guard, err := repository.readManagedPostgresAdoptionPublication(
		ctx,
		attempt,
		snapshot.ReadRevision,
		snapshot.Revision,
	)
	if err != nil || saved.Proof.Topology != topology {
		return zero, invalidManagedPostgresInstallation()
	}
	holder, fenceGuards, err := repository.readManagedPostgresAdoptionHolder(ctx, saved, snapshot.ReadRevision)
	if err != nil {
		return zero, err
	}
	snapshot.Reference = *attempt.Result
	snapshot.AdoptionHolder = &holder
	snapshot.Conditions = append(append(snapshot.Conditions, guard), fenceGuards...)
	return snapshot, nil
}

func (repository *Repository) readManagedPostgresAdoptionPublication(ctx context.Context, attempt workexecution.Attempt,
	readRevision, committed int64,
) (managedPostgresAdoptionPublication, keyvalue.Condition, error) {
	var zero managedPostgresAdoptionPublication
	var noGuard keyvalue.Condition
	if committed <= 0 || readRevision < committed || attempt.Validate() != nil || attempt.StartedAt == nil ||
		attempt.FinishedAt == nil || attempt.Result == nil || attempt.Outcome != workexecution.Succeeded ||
		attempt.Direction != workexecution.Forward || attempt.Executor.Executor != workexecution.Agent {
		return zero, noGuard, invalidManagedPostgresAdoptionWork()
	}
	key := ManagedPostgresAdoptionPublicationKey(attempt.WorkItemID)
	rows, err := readManagedAdoptionFenceRows(ctx, repository, readRevision, key)
	if err != nil {
		return zero, noGuard, err
	}
	defer keyvalue.ClearValues(rows)
	row := rows[0]
	if row == nil || row.Version != 1 || row.ModRevision != committed {
		return zero, noGuard, invalidManagedPostgresAdoptionWork()
	}
	saved, err := recordcodec.Decode[managedPostgresAdoptionPublication](
		row.Value,
		managedPostgresAdoptionPublicationKind,
	)
	if err != nil || !matchesManagedPostgresPromotionAttempt(saved.Terminal, attempt) ||
		!recordcodec.ValidSHA256(saved.EnvoySHA256) {
		return zero, noGuard, invalidManagedPostgresAdoptionWork()
	}
	topology := saved.Proof.Topology
	evidence, err := saved.Proof.Reference(attempt.Input)
	ref, refErr := topology.Reference(attempt.Input.ID)
	if err != nil || refErr != nil || evidence != saved.Proof.PublicationEvidence || ref != *attempt.Result ||
		saved.Proof.RuntimeRevision >= committed || topology.HostID != attempt.Executor.HostID ||
		topology.ObservedAt.Before(*attempt.StartedAt) || topology.ObservedAt.After(*attempt.FinishedAt) ||
		!validManagedAdoptionProxyArtifact(topology, saved.Proof.ProxyArtifact, saved.ProxyArtifact) {
		return zero, noGuard, invalidManagedPostgresAdoptionWork()
	}
	return saved, keyvalue.Condition{Key: key, ModRevision: committed}, nil
}
