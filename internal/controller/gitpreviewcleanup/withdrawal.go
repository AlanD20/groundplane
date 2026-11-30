package gitpreviewcleanup

import (
	"context"
	"crypto/sha256"
	"fmt"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/gitpreview"
	"github.com/AlanD20/groundplane/internal/controller/gitpreviewpublication"
	"github.com/AlanD20/groundplane/internal/controller/publicingressoperator"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/publicingress"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const withdrawalKind = "git-preview-native-withdrawal"

type withdrawal struct {
	LifecycleKey string                              `json:"lifecycle_key"`
	Generation   uint64                              `json:"generation"`
	Attempt      uint64                              `json:"attempt"`
	Endpoint     Endpoint                            `json:"endpoint"`
	TaskID       string                              `json:"task_id"`
	Accepted     publicingressoperator.AcceptedApply `json:"accepted"`
}

// WithdrawHostname reconciles an edge Task owned by this closed generation.
// Its owner record is committed atomically with the native Task and Host Pending state.
func (edge *Edge) WithdrawHostname(
	ctx context.Context,
	operation gitpreview.CleanupOperation,
) (gitpreview.NativeReceipt, error) {
	if operation.Generation == 0 || operation.IdempotencyKey == "" || len(operation.Conditions) == 0 {
		return gitpreview.NativeReceipt{}, conflict("preview withdrawal requires closed generation authority")
	}
	publication, err := gitpreviewpublication.ReadOwnership(ctx, edge.store, operation.LifecycleKey, 0)
	if err != nil {
		return gitpreview.NativeReceipt{}, err
	}
	route, err := gitpreviewpublication.ReadRouteOwnership(
		ctx,
		edge.store,
		operation.LifecycleKey,
		publication.ReadRevision,
	)
	if err != nil {
		return gitpreview.NativeReceipt{}, err
	}
	proofs := []keyvalue.Condition{
		{Key: gitpreviewpublication.OwnershipKey(operation.LifecycleKey), ModRevision: publication.Revision},
		{Key: gitpreviewpublication.RouteOwnershipKey(operation.LifecycleKey), ModRevision: route.Revision},
	}
	if route.Revision != 0 {
		routeTask, err := edge.readOwnedRouteTask(ctx, operation, route)
		if err != nil {
			return gitpreview.NativeReceipt{}, err
		}
		if routeTask.Task.FinishedAt == nil {
			return gitpreview.NativeReceipt{Status: gitpreview.NativePending}, nil
		}
		proofs = append(
			proofs,
			keyvalue.Condition{Key: workqueue.TaskKey(routeTask.Task.ID), ModRevision: routeTask.Revision},
		)
	}
	if publication.Revision == 0 {
		// Closure can win before the Profile is captured. In this case no
		// native Route or publication has accepted a hostname.
		if operation.Profile == (gitpreview.Profile{}) && route.Revision == 0 &&
			operation.EnvironmentID == "" && operation.RouteID == "" {
			return gitpreview.NativeReceipt{Status: gitpreview.NativeCompleted, Conditions: proofs}, nil
		}
		claim, err := publicingress.ReadHostnameClaim(
			ctx,
			edge.store,
			operation.Profile.Hostname,
			publication.ReadRevision,
		)
		if err != nil {
			return gitpreview.NativeReceipt{}, err
		}
		if claim.HostID != "" {
			return gitpreview.NativeReceipt{}, conflict(
				"preview hostname is claimed without owned publication evidence",
			)
		}
		return gitpreview.NativeReceipt{
			Status:     gitpreview.NativeCompleted,
			Conditions: append(proofs, claim.Guard),
		}, nil
	}
	record := publication.Record
	endpoint := Endpoint{
		HostID:        record.HostID,
		EnvironmentID: record.EnvironmentID,
		RouteID:       record.RouteID,
		Hostname:      record.Hostname,
	}
	if route.Revision == 0 || record.Generation != operation.Generation || route.Record.HostID != record.HostID ||
		route.Record.EnvironmentID != record.EnvironmentID || route.Record.RouteID != record.RouteID ||
		route.Record.Hostname != record.Hostname || route.Record.ServiceID != record.ServiceID {
		return gitpreview.NativeReceipt{}, conflict("preview publication does not match its exact Route ownership")
	}
	task, _, err := edge.queue.ReadTask(ctx, record.PublicationTaskID, publication.ReadRevision)
	if err != nil {
		return gitpreview.NativeReceipt{}, err
	}
	if task.Task.Action != publicingressoperator.TaskAction || task.Task.TargetID != record.HostID ||
		task.Task.Scope != (workexecution.Scope{}) {
		return gitpreview.NativeReceipt{}, conflict("preview publication Task has a different native owner")
	}
	if task.Task.FinishedAt == nil {
		return gitpreview.NativeReceipt{Status: gitpreview.NativePending}, nil
	}
	proofs = append(proofs, keyvalue.Condition{Key: workqueue.TaskKey(task.Task.ID), ModRevision: task.Revision})
	if task.Task.Outcome == workexecution.Succeeded {
		appliedProof, err := gitpreviewpublication.ReadAppliedReceipt(ctx, edge.queue, task, publication)
		if err != nil {
			return gitpreview.NativeReceipt{}, err
		}
		for _, condition := range appliedProof {
			if !slices.Contains(proofs, condition) {
				proofs = append(proofs, condition)
			}
		}
	}
	return edge.withdrawOwnedEndpoint(ctx, operation, endpoint, publication.ReadRevision, proofs)
}

func (edge *Edge) readOwnedRouteTask(ctx context.Context, operation gitpreview.CleanupOperation,
	route keyvalue.Versioned[gitpreviewpublication.RouteOwnership],
) (workqueue.TaskSnapshot, error) {
	record := route.Record
	if record.Generation != operation.Generation || record.Hostname != operation.Profile.Hostname ||
		record.IdempotencyKey != operation.RouteCreateKey ||
		operation.RouteID != "" && record.RouteID != operation.RouteID ||
		operation.EnvironmentID != "" && record.EnvironmentID != operation.EnvironmentID ||
		operation.ServiceID != "" && record.ServiceID != operation.ServiceID {
		return workqueue.TaskSnapshot{}, conflict("preview teardown does not match the accepted Route")
	}
	task, _, err := edge.queue.ReadTask(ctx, record.CreateTaskID, route.ReadRevision)
	if err != nil {
		return workqueue.TaskSnapshot{}, err
	}
	scope := workexecution.Scope{TenantID: operation.Identity.TenantID, ProjectID: operation.Identity.ProjectID,
		EnvironmentID: record.EnvironmentID}
	if task.Task.Action != workexecution.ActionCreate || task.Task.TargetID != record.RouteID ||
		task.Task.Scope != scope {
		return workqueue.TaskSnapshot{}, conflict("preview Route Task has a different native owner")
	}
	return task, nil
}

func (edge *Edge) withdrawOwnedEndpoint(ctx context.Context, operation gitpreview.CleanupOperation,
	endpoint Endpoint, revision int64, proofs []keyvalue.Condition,
) (gitpreview.NativeReceipt, error) {
	var receipt gitpreview.NativeReceipt
	key := withdrawalKey(operation.LifecycleKey)
	journal, err := readWithdrawal(ctx, edge.store, key, revision)
	if err != nil {
		return receipt, err
	}
	journalGuard := keyvalue.Condition{Key: key, ModRevision: journal.Revision}
	if journal.Revision > 0 {
		owned := journal.Record
		if owned.LifecycleKey != operation.LifecycleKey || owned.Generation != operation.Generation ||
			owned.Endpoint != endpoint || owned.Attempt > operation.Attempt {
			return receipt, conflict("preview withdrawal journal has a different generation or attempt")
		}
		evidence, err := edge.ObserveWithdrawal(ctx, endpoint, owned.Accepted, owned.TaskID)
		if err != nil {
			return receipt, err
		}
		if evidence.Status != EffectFailed || owned.Attempt == operation.Attempt {
			return nativeReceipt(evidence, append(proofs, journalGuard)), nil
		}
		proofs = append(proofs, evidence.Conditions...)
	}
	forward := slices.Concat(operation.Conditions, proofs)
	admission := append(slices.Clone(forward), journalGuard)
	nativeKey := fmt.Sprintf(
		"pr-preview.withdraw.%x",
		sha256.Sum256(fmt.Appendf(nil, "%s/%d", operation.IdempotencyKey, operation.Attempt)),
	)
	evidence, _, err := edge.SubmitWithdrawal(ctx, endpoint, nativeKey, publicingressoperator.GuardedApply{
		Admission: admission,
		Forward:   forward,
		Publish: func(publication publicingress.Publication) (workqueue.Change, error) {
			record := withdrawal{
				LifecycleKey: operation.LifecycleKey, Generation: operation.Generation, Attempt: operation.Attempt,
				Endpoint: endpoint, TaskID: publication.TaskID,
				Accepted: publicingressoperator.AcceptedApply{
					HostID: endpoint.HostID, PublicationRevision: publication.Revision, Digest: publication.Digest,
				},
			}
			value, err := recordcodec.Encode(withdrawalKind, record)
			if err != nil {
				return workqueue.Change{}, err
			}
			change := workqueue.Change{
				Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: value}},
			}
			if journal.Revision != 0 {
				retire, err := workqueue.SupersedePreviewTaskRetention(journal.Record.TaskID)
				if err != nil {
					keyvalue.ClearMutationValues(change.Mutations)
					return workqueue.Change{}, err
				}
				change.Mutations = append(change.Mutations, retire)
			}
			return change, nil
		},
	})
	if err != nil {
		return receipt, err
	}
	return nativeReceipt(evidence, append(proofs, journalGuard)), nil
}

func withdrawalKey(lifecycleKey string) string {
	return "/v1/git-previews/native-withdrawals/" + lifecycleKey
}

func readWithdrawal(
	ctx context.Context,
	reader gitpreviewpublication.Reader,
	key string,
	revision int64,
) (keyvalue.Versioned[withdrawal], error) {
	var result keyvalue.Versioned[withdrawal]
	read, err := reader.GetMany(ctx, keyvalue.GetManyRequest{Keys: []string{key}, Revision: revision})
	if err != nil {
		return result, err
	}
	if read == nil || read.ReadRevision != revision || len(read.Values) != 1 {
		return result, conflict("preview withdrawal journal snapshot is incomplete")
	}
	defer keyvalue.ClearValues(read.Values)
	result.ReadRevision = revision
	value := read.Values[0]
	if value == nil {
		return result, nil
	}
	if value.Key != key || value.ModRevision <= 0 || value.ModRevision > revision {
		return result, conflict("preview withdrawal journal revision is invalid")
	}
	result.Record, err = recordcodec.Decode[withdrawal](value.Value, withdrawalKind)
	if err == nil && ids.Validate(ids.KindTask, result.Record.TaskID) != nil {
		return result, conflict("preview withdrawal journal has no native Task")
	}
	result.Revision = value.ModRevision
	return result, err
}

func nativeReceipt(evidence Evidence, proofs []keyvalue.Condition) gitpreview.NativeReceipt {
	switch evidence.Status {
	case EffectCompleted:
		return gitpreview.NativeReceipt{
			Status:     gitpreview.NativeCompleted,
			Conditions: append(proofs, evidence.Conditions...),
		}
	case EffectFailed:
		return gitpreview.NativeReceipt{
			Status:        gitpreview.NativeFailed,
			FailureTaskID: evidence.TaskID,
			Conditions:    append(proofs, evidence.Conditions...),
		}
	default:
		return gitpreview.NativeReceipt{Status: gitpreview.NativePending}
	}
}
