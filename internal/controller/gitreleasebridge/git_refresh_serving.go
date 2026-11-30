package gitreleasebridge

import (
	"context"
	"encoding/hex"

	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/core/release"
	"github.com/AlanD20/groundplane/internal/infra/etcd"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	storage "github.com/AlanD20/groundplane/internal/infra/etcd/publicingress"
	"github.com/AlanD20/groundplane/internal/infra/etcd/releases"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/internal/infra/serviceruntimerecord"
)

func (service *Service) gitRefreshServingConditions(
	ctx context.Context, snapshot workqueue.TaskSnapshot, revision int64,
	preparation etcd.DirectReleasePreparation, state storage.State,
) ([]keyvalue.Condition, error) {
	task, hold, intent := snapshot.Task, preparation.GitRefresh.Reservation, preparation.Intent
	work, err := service.queue.ReadWork(
		ctx,
		task.ID,
		preparation.Configuration.WorkItemID,
		revision,
	)
	if err != nil {
		return nil, err
	}
	item := work.Item.Item
	if work.ReadRevision != revision || work.Task.Revision != snapshot.Revision ||
		item.Operation != workexecution.Release ||
		item.TargetID != hold.ServiceID ||
		item.Placement != preparation.Configuration.Placement ||
		!successfulGitRefreshWork(item) {
		return nil, gitRefreshEvidenceConflict("Git Deploy has no exact successful Release Work")
	}
	serving, err := service.ledger.ResolveServing(ctx, hold.EnvironmentID, hold.ServiceID, revision)
	if err != nil {
		return nil, err
	}
	if serving.Revision != revision || serving.Intent != intent || serving.Projection.ServingReleaseID != intent.ID ||
		serving.ProjectionRevision <= 0 ||
		serving.ProjectionRevision > revision ||
		serving.IntentRevision <= 0 ||
		serving.IntentRevision > revision {
		return nil, gitRefreshEvidenceConflict(
			"Git Deploy's replacement Release no longer serves the Service",
		)
	}
	runtimes, err := service.ledger.LoadAcknowledgedServiceRuntimesAtRevision(
		ctx, hold.EnvironmentID, []string{hold.ServiceID}, revision,
	)
	if err != nil {
		return nil, err
	}
	runtime := runtimes[0]
	defer clear(runtime.Record.Runtime.CurrentArtifact)
	defer clear(runtime.Record.Runtime.RetainedPriorArtifact)
	source := runtime.Record.Source
	proxyDigest := runtime.Record.Runtime.ProxyConfigSHA256
	if runtime.ReadRevision != revision || runtime.Revision <= 0 || runtime.Revision > revision ||
		runtime.Record.Runtime.ReleaseID != intent.ID || source.Executor != preparation.Remote.Executor ||
		source.TaskID != task.ID || source.WorkItemID != item.ID || source.Input != *item.Input ||
		source.Checkpoint.Evidence != *item.Result ||
		runtime.Record.Configuration == nil || *runtime.Record.Configuration != preparation.Configuration.Current ||
		len(
			proxyDigest,
		) != 32 || !gitRefreshRoutesServe(state, hold, ingressexecution.Receipt(*state.Active),
		intent.ID, hex.EncodeToString(proxyDigest)) {
		return nil, gitRefreshEvidenceConflict(
			"Git Deploy edge does not serve its acknowledged replacement runtime",
		)
	}
	terminalGuard, err := service.gitRefreshTerminalCondition(ctx, intent.ID, revision)
	if err != nil {
		return nil, err
	}
	return []keyvalue.Condition{
		terminalGuard,
		{
			Key:         releases.ReleaseProjectionKey(hold.ServiceID),
			ModRevision: serving.ProjectionRevision,
		},
		{Key: releases.ReleaseIntentStagingKey("", intent.ID), ModRevision: serving.IntentRevision},
		{Key: serviceruntimerecord.Key(hold.ServiceID), ModRevision: runtime.Revision},
		{Key: workqueue.ItemKey(item.ID), ModRevision: work.Item.Revision},
	}, nil
}

func (service *Service) gitRefreshTerminalCondition(
	ctx context.Context, releaseID string, revision int64,
) (keyvalue.Condition, error) {
	var empty keyvalue.Condition
	key := releases.ReleaseTerminalKey(releaseID)
	read, err := service.store.GetMany(
		ctx,
		keyvalue.GetManyRequest{Keys: []string{key}, Revision: revision},
	)
	if err != nil {
		return empty, err
	}
	if read == nil || read.ReadRevision != revision || len(read.Values) != 1 ||
		read.Values[0] == nil {
		return empty, gitRefreshEvidenceConflict("Git Deploy has no terminal replacement Release")
	}
	defer keyvalue.ClearValues(read.Values)
	value := read.Values[0]
	terminal, err := releases.DecodeReleaseRecord[release.TerminalSummary](
		value.Value,
		"release-terminal-summary",
	)
	if err != nil || value.Key != key || value.ModRevision <= 0 || value.ModRevision > revision ||
		terminal.ReleaseID != releaseID || terminal.FinalServingReleaseID != releaseID ||
		terminal.Outcome != release.StateCompleted {
		return empty, gitRefreshEvidenceConflict(
			"Git Deploy replacement Release outcome does not prove success",
		)
	}
	return keyvalue.Condition{Key: key, ModRevision: value.ModRevision}, nil
}
