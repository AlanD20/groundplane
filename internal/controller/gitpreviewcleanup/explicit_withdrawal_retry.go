package gitpreviewcleanup

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/gitpreview"
	"github.com/AlanD20/groundplane/internal/controller/gitpreviewpublication"
	"github.com/AlanD20/groundplane/internal/controller/publicingressoperator"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/publicingress"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

// PrepareExplicitWithdrawalRetry proves the retained native Apply is settled.
// An Attention Work item or unresolved Host remains with ordinary Task recovery.
func (edge *Edge) PrepareExplicitWithdrawalRetry(
	ctx context.Context, state gitpreview.State, task workqueue.TaskSnapshot, at int64,
) (gitpreview.ExplicitCleanupProof, error) {
	var empty gitpreview.ExplicitCleanupProof
	if task.Task.Action != publicingressoperator.TaskAction {
		return empty, nil
	}
	publication, err := gitpreviewpublication.ReadOwnership(
		ctx,
		edge.store,
		state.LifecycleKey(),
		at,
	)
	if err != nil || publication.Revision == 0 {
		return empty, err
	}
	owned := publication.Record
	if owned.Generation != state.Generation || owned.Hostname != state.Profile.Hostname ||
		owned.EnvironmentID != state.EnvironmentID || owned.RouteID != state.RouteID ||
		owned.ServiceID != state.ServiceID {
		return empty, conflict(
			"failed preview withdrawal no longer has exact publication ownership",
		)
	}
	key := withdrawalKey(state.LifecycleKey())
	journal, err := readWithdrawal(ctx, edge.store, key, at)
	if err != nil || journal.Revision == 0 {
		return empty, err
	}
	if journal.Record.TaskID != task.Task.ID || journal.Record.Attempt != state.CleanupAttempt {
		return empty, nil
	}
	exact, err := ReadWithdrawalTask(ctx, edge.store, edge.queue, state, owned, at)
	if err != nil || exact.Revision == 0 {
		return empty, err
	}
	if exact.Revision != task.Revision || task.Task.ExpectedItems != 1 ||
		task.Task.Intent.ID != ids.DeriveAt(
			ids.KindPlan,
			task.Task.CreatedAt,
			task.Task.ID,
			publicingressoperator.ApplyKind,
		) {
		return empty, conflict("failed preview withdrawal has no exact Apply Work")
	}
	workID := ids.DeriveAt(
		ids.KindWorkItem,
		task.Task.CreatedAt,
		task.Task.ID,
		publicingressoperator.ApplyKind,
	)
	work, err := edge.queue.ReadWork(ctx, task.Task.ID, workID, at)
	if err != nil {
		return empty, err
	}
	item := work.Item.Item
	if item.Phase != workexecution.Settled || item.ActiveAttemptID != "" || item.Result == nil ||
		item.Outcome == workexecution.Succeeded || item.Operation != workexecution.PublicIngress ||
		item.TargetID != owned.HostID || item.TaskID != task.Task.ID || work.Task.Revision != task.Revision {
		return empty, nil
	}
	host, err := edge.ingress.ReadAt(ctx, owned.HostID, at)
	if err != nil || host.Pending != nil || host.Move != nil || host.GitRefresh != nil {
		return empty, err
	}
	claim, err := publicingress.ReadHostnameClaim(ctx, edge.store, owned.Hostname, at)
	if err != nil {
		return empty, err
	}
	if _, err := withdrawalDraft(edgeState{revision: at, host: host, claim: claim}, journal.Record.Endpoint); err != nil {
		return empty, err
	}
	return gitpreview.ExplicitCleanupProof{
		Stage: gitpreview.StageWithdrawHostname,
		Conditions: []keyvalue.Condition{
			{Key: key, ModRevision: journal.Revision},
			{
				Key:         gitpreviewpublication.OwnershipKey(state.LifecycleKey()),
				ModRevision: publication.Revision,
			},
			{Key: workqueue.TaskKey(task.Task.ID), ModRevision: task.Revision},
			{Key: workqueue.ItemKey(workID), ModRevision: work.Item.Revision},
			{Key: publicingress.Key(owned.HostID), ModRevision: host.Revision},
			claim.Guard,
		},
	}, nil
}
